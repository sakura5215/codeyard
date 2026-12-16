package worker

import (
	"context"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/sakura5215/codeyard/internal/events"
	"github.com/sakura5215/codeyard/internal/llm"
	"github.com/sakura5215/codeyard/internal/queue"
	"github.com/sakura5215/codeyard/internal/store"
)

// textFlushChars 和 textFlushEvery 决定模型的文字片段攒到多大、攒多久之后发一次。
//
// 模型的文字是一个字一个字到的。每个字都发一条消息、存一行数据库太浪费，
// 所以先把文字攒起来，攒够一段或者隔了一小段时间，再合并成一条事件发出去。
// 工具调用、轮次结束这类事件不攒，到达就发；发送之前先把攒着的文字发掉，保证先后顺序。
const (
	textFlushChars = 512
	textFlushEvery = 400 * time.Millisecond
)

// taskSink 把一个任务运行过程中产生的事件送出去，是 harness 与外界之间唯一的出口。
//
// 每条事件做两件事：存进数据库里的短期缓存（断线后补发用），发到消息队列（实时推送用）。
// 任何一步失败都只记日志，不影响任务运行：进度事件不是任务结果，丢几条不影响正确性。
//
// 事件序号由这里统一编号（接着任务上次的编号往后），主循环内部的编号不对外使用。
// 这样合并文字片段之后，对外的事件序号仍然是连续的。
type taskSink struct {
	w    *Worker
	task store.Task
	log  *slog.Logger
	seq  int
	mu   sync.Mutex
	// pend 是攒着的文字，按来源（主智能体或某个子智能体）各攒一份：它们同时输出，不能混成一条。
	pend map[textKey]*pendingText
	stop chan struct{}
	once sync.Once
}

// pendingText 是攒着还没发的文字。
type pendingText struct {
	turn int
	// agent、name 是这段文字来自哪个子智能体及其名字；主智能体为空。
	agent string
	name  string
	// since 是开始攒的时间，用来决定几份文字谁先发。
	since time.Time
	text  []rune
}

// textKey 区分攒着的文字来自哪个智能体的哪一轮。
type textKey struct {
	agent string
	turn  int
}

func newTaskSink(w *Worker, task store.Task, base int) *taskSink {
	s := &taskSink{w: w, task: task, log: w.log.With("task", task.ID), seq: base, stop: make(chan struct{}), pend: map[textKey]*pendingText{}}
	go s.flushLoop()
	return s
}

func (s *taskSink) flushLoop() {
	ticker := time.NewTicker(textFlushEvery)
	defer ticker.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-ticker.C:
			s.mu.Lock()
			s.flushTextLocked()
			s.mu.Unlock()
		}
	}
}

// Close 把还没发出去的事件发完。任务结束时必须调用。
func (s *taskSink) Close() {
	s.once.Do(func() {
		close(s.stop)
		s.mu.Lock()
		defer s.mu.Unlock()
		s.flushTextLocked()
	})
}

// Emit 实现 events.Sink。
func (s *taskSink) Emit(_ context.Context, ev events.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ev.Type == events.TypeTextDelta {
		var p agentTextDelta
		if err := ev.Decode(&p); err != nil {
			return nil
		}
		key := textKey{agent: p.Agent, turn: p.Turn}
		if s.pend[key] == nil {
			s.flushTextLocked()
			s.pend[key] = &pendingText{turn: p.Turn, agent: p.Agent, name: p.AgentName, since: time.Now()}
		}
		pt := s.pend[key]
		pt.text = append(pt.text, []rune(p.Delta)...)
		if len(pt.text) >= textFlushChars {
			s.flushTextLocked()
		}
		return nil
	}
	s.flushTextLocked()
	s.pushLocked(ev)
	return nil
}

// flushTextLocked 把攒着的文字合并成一条事件发出去。调用方持有锁。
func (s *taskSink) flushTextLocked() {
	if len(s.pend) == 0 {
		return
	}
	// 子智能体和主智能体同时输出时，各自的内容是连续的一段，按来源分开发，不交错。
	pending := s.pend
	s.pend = map[textKey]*pendingText{}
	for _, key := range orderedKeys(pending) {
		pt := pending[key]
		if len(pt.text) == 0 {
			continue
		}
		payload := any(events.TextDeltaPayload{Turn: pt.turn, Delta: string(pt.text)})
		if key.agent != "" {
			// 子智能体的事件和主智能体的同一种事件结构相同，只多出 agent 和 agent_name 两个字段。
			payload = agentTextDelta{TextDeltaPayload: events.TextDeltaPayload{Turn: pt.turn, Delta: string(pt.text)}, Agent: pt.agent, AgentName: pt.name}
		}
		ev, err := events.New(string(s.task.ID), 0, events.TypeTextDelta, time.Now(), payload)
		if err != nil {
			continue
		}
		s.pushLocked(ev)
	}
}

// pushLocked 给事件编号，存进数据库，发到消息队列。
// 调用方持有锁，并且攒着的文字已经发掉，所以这里的事件顺序就是它们真实的先后顺序。
func (s *taskSink) pushLocked(ev events.Event) {
	s.seq++
	ev.Seq = s.seq

	// 任务被取消后原来的上下文已经失效，而结束事件仍然要发出去，所以这里用独立的上下文。
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := s.w.st.AppendEvents(ctx, []store.TaskEvent{{
		TaskID: s.task.ID, Seq: ev.Seq, Type: string(ev.Type), Payload: ev.Payload, At: ev.At,
	}}); err != nil {
		s.log.WarnContext(ctx, "保存进度事件失败", "seq", ev.Seq, "type", ev.Type, "err", err)
	}
	if err := s.w.prod.Publish(ctx, queue.TopicEvents, string(s.task.ID), ev); err != nil {
		s.log.WarnContext(ctx, "发送进度事件失败", "seq", ev.Seq, "type", ev.Type, "err", err)
	}
	// 生成摘要的请求也走模型，它的用量跟着压缩事件一起到达：在这里扣减额度并入账。
	if ev.Type == events.TypeCompacted {
		var p struct {
			events.CompactedPayload
			Agent     string `json:"agent"`
			AgentName string `json:"agent_name"`
		}
		if err := ev.Decode(&p); err == nil && p.Cost != nil {
			s.chargeLocked(queue.UsageCompaction, p.Turn, p.Agent, p.AgentName, store.Usage{
				PromptTokens: p.Cost.PromptTokens, CompletionTokens: p.Cost.CompletionTokens,
				CachedTokens: p.Cost.CachedTokens, ReasoningTokens: p.Cost.ReasoningTokens,
			})
		}
	}
}

// orderedKeys 按各份文字开始攒的先后排列，先攒的先发。
func orderedKeys(pending map[textKey]*pendingText) []textKey {
	keys := make([]textKey, 0, len(pending))
	for k, pt := range pending {
		_ = pt
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return pending[keys[i]].since.Before(pending[keys[j]].since) })
	return keys
}

// agentTextDelta 是子智能体输出的一段文字在事件里的结构：和主智能体的文字片段相同，只多出来源。
type agentTextDelta struct {
	events.TextDeltaPayload
	Agent     string `json:"agent,omitempty"`
	AgentName string `json:"agent_name,omitempty"`
}

// charge 把一次模型请求的实际用量从额度里扣掉，发出扣费事件，再把用量发给计费进程入账。
// 调用时机是这次请求的用量已经写进会话日志之后，原因见 chargeLocked。
// agent 和 name 是发出这次请求的子智能体的标识和名字，主智能体的请求都为空。
func (s *taskSink) charge(kind queue.UsageKind, turn int, agent, name string, u store.Usage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.flushTextLocked()
	s.chargeLocked(kind, turn, agent, name, u)
}

// chargeLocked 扣减额度并入账。调用方持有锁，并且攒着的文字已经发掉。
//
// 扣减必须发生在用量写进会话日志之后：进程如果恰好在"写日志"和"扣减"之间崩溃，
// 恢复后不会重新请求这一轮，这一笔用量就不会被扣到，租户少付一次；反过来先扣再写日志，
// 崩溃后这一轮会被重新请求并再次扣减，租户多付一次。少扣可以接受，多扣不行。
//
// 单价在请求前的额度检查里已经读过一次，这里通常命中缓存，和检查时用的是同一个单价。
func (s *taskSink) chargeLocked(kind queue.UsageKind, turn int, agent, name string, u store.Usage) {
	var credits int64
	price, found, err := s.w.prices.Get(context.Background(), s.w.st, s.task.Model)
	switch {
	case err != nil:
		s.log.Error("读取模型单价失败，这次用量不扣减额度", "kind", kind, "turn", turn, "agent", agent, "err", err)
	case found:
		credits = price.Cost(u)
	}
	if credits > 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		acc, charged, err := s.w.st.Charge(ctx, s.task.TenantID, credits)
		cancel()
		if err != nil {
			s.log.ErrorContext(ctx, "扣减额度失败", "kind", kind, "turn", turn, "agent", agent, "credits", credits, "err", err)
		} else if ev, eerr := events.New(string(s.task.ID), 0, events.TypeCreditsCharged, time.Now(), events.CreditsChargedPayload{
			Turn: turn, Kind: string(kind), Agent: agent, AgentName: name, Credits: credits, Charged: charged, Available: acc.Available,
		}); eerr != nil {
			s.log.Error("构造扣费事件失败", "err", eerr)
		} else {
			s.pushLocked(ev)
			if charged < credits {
				s.log.Warn("额度已用尽，这次请求的花费没有扣完", "kind", kind, "turn", turn, "agent", agent, "credits", credits, "charged", charged)
			}
		}
		// 余额变了（扣成功还是没扣成，账户的已用额度都可能动过）：让缓存副本失效（R3），
		// 下一次额度检查读到的是刚扣完的余额。失效失败由 10 秒的过期时间兜底。
		s.w.rc.ForgetAccount(context.Background(), s.task.TenantID)
	}
	// 用量明细照常入账：账本记录的是按单价算出的花费，和额度实际扣了多少无关。
	s.w.publishUsage(s.task, kind, turn, agent, toLLMUsage(u))
}

func toLLMUsage(u store.Usage) llm.Usage {
	return llm.Usage{
		PromptTokens: int(u.PromptTokens), CompletionTokens: int(u.CompletionTokens),
		CachedTokens: int(u.CachedTokens), ReasoningTokens: int(u.ReasoningTokens),
	}
}
