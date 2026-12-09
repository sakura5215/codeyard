package queue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/IBM/sarama"
)

// Message 是从 Kafka 读到的一条消息。
type Message struct {
	Topic     string
	Partition int32
	// Offset 是这条消息在分区里的序号。
	Offset int64
	Key    string
	Value  []byte
}

// Handler 处理一条消息。返回 nil 表示处理完成，这条消息的位点可以被提交；返回错误表示没处理完。
type Handler interface {
	Handle(ctx context.Context, m Message) error
}

// HandlerFunc 把函数适配成 Handler。
type HandlerFunc func(ctx context.Context, m Message) error

// Handle 实现 Handler。
func (f HandlerFunc) Handle(ctx context.Context, m Message) error { return f(ctx, m) }

// ConsumeOptions 决定消费者怎么处理消息。
type ConsumeOptions struct {
	// MaxInFlight 是同一时刻最多处理多少条消息。
	//
	// 为 0 时顺序处理：一条处理完、提交了位点，再读下一条。适合用量事件，因为处理很快，
	// 而且严格按顺序、不丢任何一条。
	//
	// 大于 0 时按"通知"方式处理：读到消息立刻交给协程去处理，读取循环不停下来等它。
	// 适合任务消息，因为一个编码任务要跑几十分钟，不能让读取循环卡住。
	// 这时处理出错的消息也会被跳过：任务的真正状态在数据库里，出错的任务由 worker 自己标为失败。
	MaxInFlight int
	// RetryBackoff 是顺序处理失败后、重试之前等待的时间。
	RetryBackoff time.Duration
	// Logger 输出运行日志，为空时使用默认日志。
	Logger *slog.Logger
	// OnAssign 在分到分区时被调用，参数是主题到分区编号的对应关系。测试和观测用。
	OnAssign func(claims map[string][]int32)
}

// Consumer 是一个消费组。
//
// 处理函数收到的上下文是调用 Run 时传入的那个，不是 Kafka 会话的上下文：
// 消费组重新分配分区时 Kafka 会话会结束，但正在处理的任务不应该因此被打断。
type Consumer struct {
	client sarama.Client
	group  sarama.ConsumerGroup
}

// NewConsumer 加入消费组。组内的成员平分主题的分区，每个分区同一时刻只交给组内的一个成员。
//
// 组第一次启动、还没有任何提交记录时，从头开始读，这样不会漏掉启动之前就在队列里的消息。
func NewConsumer(brokers []string, group, clientID string) (*Consumer, error) {
	return newConsumer(brokers, group, clientID, sarama.OffsetOldest)
}

// NewLiveConsumer 加入消费组，但只读启动之后新到的消息。
//
// 用在"实时转发"的场景：接入层把进度事件推给页面。历史上已经有的事件由接入层从数据库里补发，
// 所以新启动的实例不需要把消息队列里积压的旧事件再读一遍。
// 每个实例使用自己的消费组名（见 InstanceGroup），否则同一个组的多个实例会平分分区，
// 每个实例只能收到一部分任务的事件。
func NewLiveConsumer(brokers []string, group, clientID string) (*Consumer, error) {
	return newConsumer(brokers, group, clientID, sarama.OffsetNewest)
}

// InstanceGroup 生成进程私有的消费组名：每个进程独立读全部分区。
func InstanceGroup(prefix string) string {
	host, _ := os.Hostname()
	return fmt.Sprintf("%s-%s-%d", prefix, host, os.Getpid())
}

func newConsumer(brokers []string, group, clientID string, initial int64) (*Consumer, error) {
	cfg := sarama.NewConfig()
	cfg.ClientID = clientID
	cfg.Version = sarama.V2_8_0_0
	cfg.Consumer.Offsets.Initial = initial
	// 位点由处理函数完成后标记，每隔一段时间自动提交被标记的位点。
	cfg.Consumer.Offsets.AutoCommit.Enable = true
	cfg.Consumer.Offsets.AutoCommit.Interval = time.Second
	cfg.Consumer.Offsets.Retention = 30 * 24 * time.Hour
	// 增量重平衡：重新分配时只调整需要变动的分区，其余分区不停止消费。
	cfg.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{sarama.NewBalanceStrategySticky()}
	cfg.Consumer.Group.Heartbeat.Interval = 3 * time.Second
	cfg.Consumer.Group.Session.Timeout = 30 * time.Second
	cfg.Consumer.Group.Rebalance.Timeout = 30 * time.Second
	// 读取循环暂时没有去读消息时，Kafka 客户端最多等这么久再发出提醒。任务处理协程满额时
	// 读取循环会停下来等空位，这是正常的，所以把它调大。
	cfg.Consumer.MaxProcessingTime = time.Minute

	client, err := sarama.NewClient(brokers, cfg)
	if err != nil {
		return nil, wrap("连接 Kafka", err)
	}
	cg, err := sarama.NewConsumerGroupFromClient(group, client)
	if err != nil {
		client.Close()
		return nil, wrap("加入消费组", err)
	}
	return &Consumer{client: client, group: cg}, nil
}

// Run 开始消费，一直运行到 ctx 被取消。
//
// Kafka 重新分配分区时当前会话会正常结束，这里会自动重新加入，调用方不需要处理。
func (c *Consumer) Run(ctx context.Context, topics []string, h Handler, opts ConsumeOptions) error {
	if opts.RetryBackoff <= 0 {
		opts.RetryBackoff = time.Second
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	for {
		if ctx.Err() != nil {
			return nil
		}
		err := c.group.Consume(ctx, topics, &groupHandler{ctx: ctx, handler: h, opts: opts, logger: logger})
		if err == nil {
			// 会话正常结束（发生了重新分配），重新加入。
			continue
		}
		if errors.Is(err, sarama.ErrClosedConsumerGroup) {
			return nil
		}
		if ctx.Err() != nil {
			return nil
		}
		logger.ErrorContext(ctx, "消费会话异常退出，稍后重新加入", "err", err, "topics", topics)
		select {
		case <-time.After(2 * time.Second):
		case <-ctx.Done():
			return nil
		}
	}
}

// Close 离开消费组并断开连接。
func (c *Consumer) Close() error {
	var first error
	if err := c.group.Close(); err != nil {
		first = wrap("离开消费组", err)
	}
	if err := c.client.Close(); err != nil && first == nil {
		first = wrap("断开连接", err)
	}
	return first
}

// groupHandler 把 Kafka 客户端的回调转成 Run 里的处理方式。
type groupHandler struct {
	ctx     context.Context
	handler Handler
	opts    ConsumeOptions
	logger  *slog.Logger
}

// Setup 在分到分区时被调用。
func (h *groupHandler) Setup(session sarama.ConsumerGroupSession) error {
	claims := map[string][]int32{}
	for topic, parts := range session.Claims() {
		claims[topic] = append([]int32(nil), parts...)
	}
	if h.opts.OnAssign != nil {
		h.opts.OnAssign(claims)
	}
	h.logger.InfoContext(h.ctx, "开始消费", "generation", session.GenerationID(), "claims", claims)
	return nil
}

// Cleanup 在失去分区时被调用，这里没有需要清理的东西。
func (h *groupHandler) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

// ConsumeClaim 处理分到的一个分区。返回后这个分区的消费停止。
//
// 它运行在 Kafka 客户端自己的协程里，重新分配分区时必须尽快返回，所以不能在这里等任务做完。
func (h *groupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	if h.opts.MaxInFlight > 0 {
		return h.consumeAsNotifications(session, claim)
	}
	return h.consumeInOrder(session, claim)
}

// consumeInOrder 一条处理完再读下一条。
func (h *groupHandler) consumeInOrder(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		m := toMessage(msg)
		for {
			err := h.handler.Handle(h.ctx, m)
			if err == nil {
				break
			}
			h.logger.ErrorContext(h.ctx, "处理消息失败，稍后重试", "topic", m.Topic, "partition", m.Partition,
				"offset", m.Offset, "err", err)
			// 这条消息不提交位点，后面的消息也不会被处理，直到它处理成功。
			select {
			case <-time.After(h.opts.RetryBackoff):
			case <-session.Context().Done():
				// 发生了重新分配：放弃这条消息，新的归属方会重新读到它。
				return nil
			}
		}
		// 提交的是"下一条要读的位置"。
		session.MarkOffset(msg.Topic, msg.Partition, msg.Offset+1, "")
	}
	return nil
}

// consumeAsNotifications 把消息当通知：读到就交给协程处理，读取循环继续读下一条。
//
// 位点按"连续完成"推进：一个分区里第 5、6、7 条消息同时在做，第 7 条先做完时不能提交第 7 条的位点，
// 否则进程此时崩溃，第 5、6 条会被跳过。要等第 5、6 条也完成，才一次提交到第 8 条。
func (h *groupHandler) consumeAsNotifications(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	tracker := newOffsetTracker(claim.InitialOffset())
	sem := make(chan struct{}, h.opts.MaxInFlight)
	done := make(chan int64, 2*h.opts.MaxInFlight)
	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			tracker.add(msg.Offset)
			// 等空位期间仍然处理完成通知，否则处理协程可能都卡在交付结果上。
			select {
			case sem <- struct{}{}:
			case <-session.Context().Done():
				return nil
			}
			go func() {
				defer func() { <-sem }()
				m := toMessage(msg)
				if err := h.handler.Handle(h.ctx, m); err != nil {
					h.logger.ErrorContext(h.ctx, "处理消息失败", "topic", m.Topic, "partition", m.Partition,
						"offset", m.Offset, "err", err)
				}
				select {
				case done <- msg.Offset:
				case <-session.Context().Done():
				}
			}()
		case offset := <-done:
			if next, advanced := tracker.complete(offset); advanced {
				session.MarkOffset(claim.Topic(), claim.Partition(), next, "")
			}
		case <-session.Context().Done():
			return nil
		}
	}
}

func toMessage(msg *sarama.ConsumerMessage) Message {
	return Message{Topic: msg.Topic, Partition: msg.Partition, Offset: msg.Offset, Key: string(msg.Key), Value: msg.Value}
}

func wrap(what string, err error) error {
	return errors.New("queue: " + what + ": " + err.Error())
}
