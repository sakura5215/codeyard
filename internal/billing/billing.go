// Package billing 是计费进程。
//
// 额度的扣减和账本的写入分在两个地方：
//
//   - 扣减额度：worker 在每次模型请求之后，按实际用量直接从租户账户里扣，最多扣到额度上限。
//     这一步在任务的执行路径上同步完成，租户查到的余额总是最新的。
//   - 写入账本：worker 把每次请求的用量发到消息队列，计费进程消费这些事件，逐笔追加到用量账本。
//     账本是明细，用来出账单、按任务和模型统计用量；它晚于扣减到达，不影响额度。
//
// 计费进程因此只做两件事：入账，以及定期核对账本与账户、账本与任务表是否一致。
package billing

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/sakura5215/codeyard/internal/queue"
	"github.com/sakura5215/codeyard/internal/store"
)

// Config 是计费进程的参数。
type Config struct {
	KafkaBrokers []string
	// ReconcileEvery 是对账的间隔。
	ReconcileEvery time.Duration
	// PriceRefresh 是单价的缓存时间，应与 worker 的缓存时间相同。
	PriceRefresh time.Duration
}

func (c Config) withDefaults() Config {
	if c.ReconcileEvery <= 0 {
		c.ReconcileEvery = 10 * time.Minute
	}
	if c.PriceRefresh <= 0 {
		c.PriceRefresh = time.Minute
	}
	return c
}

// Billing 是计费进程。
type Billing struct {
	cfg    Config
	st     *store.Store
	log    *slog.Logger
	prices *store.PriceCache
	// warned 记下已经提醒过"没有配置单价"的模型，避免每条事件都刷一遍日志。
	warned map[string]bool
	mu     sync.Mutex
}

// New 创建计费进程。
func New(cfg Config, st *store.Store, log *slog.Logger) *Billing {
	if log == nil {
		log = slog.Default()
	}
	return &Billing{cfg: cfg.withDefaults(), st: st, log: log, prices: store.NewPriceCache(cfg.PriceRefresh), warned: map[string]bool{}}
}

// Run 入账并对账，一直运行到 ctx 被取消。
func (b *Billing) Run(ctx context.Context) error {
	consumer, err := queue.NewConsumer(b.cfg.KafkaBrokers, "codeyard-billing", "codeyard-billing")
	if err != nil {
		return err
	}
	defer consumer.Close()

	go b.reconcileLoop(ctx)

	// 顺序消费，一条处理完、位点提交之后再读下一条：账本的每一笔都不能丢。
	return consumer.Run(ctx, []string{queue.TopicUsage}, queue.HandlerFunc(b.record), queue.ConsumeOptions{
		Logger: b.log, RetryBackoff: 2 * time.Second,
	})
}

// record 把一条用量事件写入账本。
//
// 返回错误时这条消息不会被确认，稍后会重新投递。重复投递的事件在账本里撞上唯一索引，
// 不会被写第二遍，所以重新投递是安全的。
func (b *Billing) record(ctx context.Context, m queue.Message) error {
	msg, err := queue.DecodeUsage(m.Value)
	if err != nil {
		// 内容有问题的消息重投多少次都一样，记日志后跳过。
		b.log.ErrorContext(ctx, "用量事件无法解析，已跳过", "partition", m.Partition, "offset", m.Offset, "err", err)
		return nil
	}
	price, found, err := b.prices.Get(ctx, b.st, msg.Model)
	if err != nil {
		return err
	}
	if !found {
		// 没有配置单价：token 数照常入账，积分记为零，并提醒补配单价。
		b.warnMissing(msg.Model)
	}
	entry := store.UsageEntry{
		EventID: msg.EventID, TaskID: msg.TaskID, TenantID: msg.TenantID, Turn: msg.Turn,
		Kind: store.UsageKind(msg.Kind), Agent: msg.Agent, Model: msg.Model, OccurredAt: msg.OccurredAt,
		Usage: store.Usage{
			PromptTokens: msg.PromptTokens, CompletionTokens: msg.CompletionTokens,
			CachedTokens: msg.CachedTokens, ReasoningTokens: msg.ReasoningTokens,
		},
	}
	entry.Credits = price.Cost(entry.Usage)
	inserted, err := b.st.AppendUsage(ctx, []store.UsageEntry{entry})
	if err != nil {
		return err
	}
	if inserted > 0 {
		b.log.InfoContext(ctx, "用量入账", "task", msg.TaskID, "turn", msg.Turn, "kind", msg.Kind,
			"prompt_tokens", msg.PromptTokens, "completion_tokens", msg.CompletionTokens, "credits", entry.Credits)
	}
	return nil
}

// reconcileLoop 定期对账。
func (b *Billing) reconcileLoop(ctx context.Context) {
	ticker := time.NewTicker(b.cfg.ReconcileEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			b.reconcile(ctx)
		}
	}
}

// reconcile 做两项核对。
//
// 一、账本与任务表：worker 在任务结束时把会话日志里的用量汇总写到任务表，账本则由消息队列里的
// 用量事件累加而来。两处的数据来源不同，正常应该一致；不一致说明有用量事件在消息队列里丢失了。
//
// 二、账本与账户：账户的额度由 worker 直接扣减，账本由本进程写入。同一笔用量在两处的积分相同，
// 额度用尽时账户实际扣掉的只会更少，所以账本积分不应少于账户的已用额度；少了同样说明有事件丢失，
// 那几笔用量扣了额度却没有入账。
func (b *Billing) reconcile(ctx context.Context) {
	tasks, err := b.st.ListTasks(ctx, store.TaskFilter{Limit: 200})
	if err != nil {
		b.log.ErrorContext(ctx, "对账时读取任务失败", "err", err)
		return
	}
	mismatched := 0
	for _, task := range tasks {
		if !task.Status.Terminal() {
			continue
		}
		ledger, _, err := b.st.SumUsage(ctx, task.ID)
		if err != nil {
			b.log.ErrorContext(ctx, "对账时汇总账本失败", "task", task.ID, "err", err)
			continue
		}
		if ledger != task.Usage {
			mismatched++
			b.log.WarnContext(ctx, "对账发现账本与任务表的用量不一致", "task", task.ID, "ledger", ledger, "task", task.Usage)
		}
	}
	if mismatched > 0 {
		b.log.WarnContext(ctx, "对账完成，存在用量不一致的任务", "checked", len(tasks), "mismatched", mismatched)
	}
	gaps, err := b.st.ListLedgerBelowAccount(ctx)
	if err != nil {
		b.log.ErrorContext(ctx, "对账时核对账本与账户失败", "err", err)
		return
	}
	for _, g := range gaps {
		b.log.WarnContext(ctx, "对账发现账本积分少于账户已用额度，可能有用量事件丢失", "tenant", g.TenantID,
			"ledger_credits", g.LedgerCredits, "account_used", g.Used)
	}
}

// warnMissing 提醒某个模型还没有配置单价，同一个模型只提醒一次。
func (b *Billing) warnMissing(model string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.warned[model] {
		return
	}
	b.warned[model] = true
	b.log.Warn("模型没有配置单价，用量照常入账但积分记为零；请用管理接口设置单价", "model", model)
}
