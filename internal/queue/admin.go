package queue

import (
	"context"
	"fmt"
	"strconv"

	"github.com/IBM/sarama"
)

// EnsureTopics 创建还不存在的主题，已存在的主题不做改动。
//
// 已存在的主题不改动，是因为 Kafka 不允许修改分区数来保持同一个 key 的顺序：
// 中途加分区会让同一个任务的事件分散到新旧两个分区里，先后关系就乱了。
// 要调整分区数，应该新建一个主题再迁移数据。
func EnsureTopics(brokers []string, specs map[string]TopicSpec, replicationFactor int16) error {
	if replicationFactor <= 0 {
		replicationFactor = 1
	}
	cfg := sarama.NewConfig()
	cfg.Version = sarama.V2_8_0_0
	admin, err := sarama.NewClusterAdmin(brokers, cfg)
	if err != nil {
		return wrap("连接 Kafka 管理接口", err)
	}
	defer admin.Close()
	existing, err := admin.ListTopics()
	if err != nil {
		return wrap("列出主题", err)
	}
	for topic, spec := range specs {
		if _, ok := existing[topic]; ok {
			continue
		}
		retention := strconv.FormatInt(spec.Retention.Milliseconds(), 10)
		detail := &sarama.TopicDetail{
			NumPartitions:     spec.Partitions,
			ReplicationFactor: replicationFactor,
			ConfigEntries:     map[string]*string{"retention.ms": &retention},
		}
		if err := admin.CreateTopic(topic, detail, false); err != nil {
			return fmt.Errorf("queue: 创建主题 %s: %w", topic, err)
		}
	}
	return nil
}

// Lag 返回一个消费组在一个主题上还有多少条消息没处理，总数和每个分区的数量。
//
// 这个数就是"队列深度"：提交速度超过处理速度时它持续变大，按它决定要不要增加 worker。
func Lag(ctx context.Context, brokers []string, group, topic string) (total int64, perPartition map[int32]int64, err error) {
	cfg := sarama.NewConfig()
	cfg.Version = sarama.V2_8_0_0
	client, err := sarama.NewClient(brokers, cfg)
	if err != nil {
		return 0, nil, wrap("连接 Kafka", err)
	}
	defer client.Close()
	admin, err := sarama.NewClusterAdminFromClient(client)
	if err != nil {
		return 0, nil, wrap("连接 Kafka 管理接口", err)
	}
	defer admin.Close()

	partitions, err := client.Partitions(topic)
	if err != nil {
		return 0, nil, wrap("读取主题的分区", err)
	}
	offsets, err := admin.ListConsumerGroupOffsets(group, map[string][]int32{topic: partitions})
	if err != nil {
		return 0, nil, wrap("读取消费组的位点", err)
	}
	perPartition = map[int32]int64{}
	for _, p := range partitions {
		newest, err := client.GetOffset(topic, p, sarama.OffsetNewest)
		if err != nil {
			return 0, nil, wrap("读取最新位置", err)
		}
		committed := int64(-1)
		if block := offsets.GetBlock(topic, p); block != nil {
			committed = block.Offset
		}
		if committed < 0 {
			// 这个组还没有在这个分区上提交过位点，从最早的消息开始算。
			committed, err = client.GetOffset(topic, p, sarama.OffsetOldest)
			if err != nil {
				return 0, nil, wrap("读取最早位置", err)
			}
		}
		lag := newest - committed
		if lag < 0 {
			lag = 0
		}
		perPartition[p] = lag
		total += lag
	}
	return total, perPartition, nil
}
