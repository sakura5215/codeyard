package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/IBM/sarama"
)

// Producer 是发送端。同一个实例可以被多个协程同时使用。
//
// 发送是同步的：Publish 返回时，这条消息已经被所有副本确认写入；返回错误时这条消息没有被写入。
type Producer struct {
	asp sarama.AsyncProducer
}

// NewProducer 连接 Kafka 并创建发送端。
func NewProducer(brokers []string, clientID string) (*Producer, error) {
	asp, err := sarama.NewAsyncProducer(brokers, newProducerConfig(clientID))
	if err != nil {
		return nil, fmt.Errorf("queue: 创建发送端: %w", err)
	}
	p := &Producer{asp: asp}
	go p.collect()
	return p, nil
}

func newProducerConfig(clientID string) *sarama.Config {
	cfg := sarama.NewConfig()
	cfg.ClientID = clientID
	cfg.Version = sarama.V2_8_0_0
	// 幂等发送：每条消息带序号，broker 会拒绝序号不连续的消息。它要求等到所有副本确认，
	// 并且同一个连接上同一时刻只有一个未完成的请求，这两条正是"同一分区不重复、不乱序"的保证。
	cfg.Producer.Idempotent = true
	cfg.Producer.RequiredAcks = sarama.WaitForAll
	cfg.Net.MaxOpenRequests = 1
	cfg.Producer.Return.Successes = true
	cfg.Producer.Return.Errors = true
	cfg.Producer.Retry.Max = 20
	cfg.Producer.Retry.Backoff = 100 * time.Millisecond
	// 单条消息的上限。工具输出在 harness 里已经截断，正常不会超过它。
	cfg.Producer.MaxMessageBytes = 4 << 20
	cfg.Producer.Compression = sarama.CompressionLZ4
	// 等待确认的时间上限，超过后按失败返回，由调用方决定是否重发。
	cfg.Net.ReadTimeout = 15 * time.Second
	cfg.Net.WriteTimeout = 10 * time.Second
	return cfg
}

// collect 把发送结果交回给正在等待的调用方。成功和失败的通道都关闭后退出。
func (p *Producer) collect() {
	successes, errorsCh := p.asp.Successes(), p.asp.Errors()
	for successes != nil || errorsCh != nil {
		select {
		case m, ok := <-successes:
			if !ok {
				successes = nil
				continue
			}
			notify(m, nil)
		case e, ok := <-errorsCh:
			if !ok {
				errorsCh = nil
				continue
			}
			if e.Msg != nil {
				notify(e.Msg, e.Err)
			}
		}
	}
}

// notify 把结果交给等待者。每个通道只对应一次结果，缓冲区为 1，所以这里不会阻塞。
func notify(m *sarama.ProducerMessage, err error) {
	done, ok := m.Metadata.(chan error)
	if !ok || done == nil {
		return
	}
	done <- err
}

// Publish 发送一条消息到指定主题，等到所有副本确认后才返回。
//
// key 决定消息进哪个分区：同一个 key 的消息永远进同一个分区，并且保持发送顺序。
// 不需要保证顺序的消息传空串，消息会轮流分摊到各个分区。
func (p *Producer) Publish(ctx context.Context, topic, key string, msg any) error {
	value, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("queue: 序列化 %s 消息: %w", topic, err)
	}
	pm := &sarama.ProducerMessage{Topic: topic, Value: sarama.ByteEncoder(value)}
	if key != "" {
		pm.Key = sarama.StringEncoder(key)
	}
	done := make(chan error, 1)
	pm.Metadata = done
	// ctx 取消时放弃等待：消息可能仍然会被写入，调用方按"结果未知"处理。
	select {
	case p.asp.Input() <- pm:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-done:
		if err != nil {
			return fmt.Errorf("queue: 发送到 %s 失败: %w", topic, err)
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close 等待所有还没完成的发送结束，然后断开连接。
func (p *Producer) Close() error {
	if err := p.asp.Close(); err != nil {
		return fmt.Errorf("queue: 关闭发送端: %w", err)
	}
	return nil
}
