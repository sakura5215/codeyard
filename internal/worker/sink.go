package worker

import (
	"context"
	"log/slog"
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
	pend *pendingText
	stop chan struct{}
	once sync.Once
}

// pendingText 是攒着还没发的文字。
type pendingText struct {
	turn int
	text []rune
}

func newTaskSink(w *Worker, task store.Task, base int) *taskSink {
	s := &taskSink{w: w, task: task, log: w.log.With("task", task.ID), seq: base, stop: make(chan struct{})}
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
		var p events.TextDeltaPayload
		if err := ev.Decode(&p); err != nil {
			return nil
		}
		if s.pend == nil || s.pend.turn != p.Turn {
			s.flushTextLocked()
			s.pend = &pendingText{turn: p.Turn}
		}
		s.pend.text = append(s.pend.text, []rune(p.Delta)...)
		if len(s.pend.text) >= textFlushChars {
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
	if s.pend == nil || len(s.pend.text) == 0 {
		s.pend = nil
		return
	}
	ev, err := events.New(string(s.task.ID), 0, events.TypeTextDelta, time.Now(), events.TextDeltaPayload{
		Turn: s.pend.turn, Delta: string(s.pend.text),
	})
	s.pend = nil
	if err != nil {
		return
	}
	s.pushLocked(ev)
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
		var p events.CompactedPayload
		if err := ev.Decode(&p); err == nil && p.Cost != nil {
			s.chargeLocked(queue.UsageCompaction, p.Turn, store.Usage{
				PromptTokens: p.Cost.PromptTokens, CompletionTokens: p.Cost.CompletionTokens,
				CachedTokens: p.Cost.CachedTokens, ReasoningTokens: p.Cost.ReasoningTokens,
			})
		}
	}
}

// charge 把一次模型请求的实际用量从额度里扣掉，发出扣费事件，再把用量发给计费进程入账。
// 调用时机是这次请求的用量已经写进会话日志之后，原因见 chargeLocked。
func (s *taskSink) charge(kind queue.UsageKind, turn int, u store.Usage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.flushTextLocked()
	s.chargeLocked(kind, turn, u)
}

// chargeLocked 扣减额度并入账。调用方持有锁，并且攒着的文字已经发掉。
//
// 扣减必须发生在用量写进会话日志之后：进程如果恰好在"写日志"和"扣减"之间崩溃，
// 恢复后不会重新请求这一轮，这一笔用量就不会被扣到，租户少付一次；反过来先扣再写日志，
// 崩溃后这一轮会被重新请求并再次扣减，租户多付一次。少扣可以接受，多扣不行。
//
// 单价在请求前的额度检查里已经读过一次，这里通常命中缓存，和检查时用的是同一个单价。
func (s *taskSink) chargeLocked(kind queue.UsageKind, turn int, u store.Usage) {
	var credits int64
	price, found, err := s.w.prices.Get(context.Background(), s.w.st, s.task.Model)
	switch {
	case err != nil:
		s.log.Error("读取模型单价失败，这次用量不扣减额度", "kind", kind, "turn", turn, "err", err)
	case found:
		credits = price.Cost(u)
	}
	if credits > 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		acc, charged, err := s.w.st.Charge(ctx, s.task.TenantID, credits)
		cancel()
		if err != nil {
			s.log.ErrorContext(ctx, "扣减额度失败", "kind", kind, "turn", turn, "credits", credits, "err", err)
		} else if ev, eerr := events.New(string(s.task.ID), 0, events.TypeCreditsCharged, time.Now(), events.CreditsChargedPayload{
			Turn: turn, Kind: string(kind), Credits: credits, Charged: charged, Available: acc.Available,
		}); eerr != nil {
			s.log.Error("构造扣费事件失败", "err", eerr)
		} else {
			s.pushLocked(ev)
			if charged < credits {
				s.log.Warn("额度已用尽，这次请求的花费没有扣完", "kind", kind, "turn", turn, "credits", credits, "charged", charged)
			}
		}
	}
	// 用量明细照常入账：账本记录的是按单价算出的花费，和额度实际扣了多少无关。
	s.w.publishUsage(s.task, kind, turn, toLLMUsage(u))
}

func toLLMUsage(u store.Usage) llm.Usage {
	return llm.Usage{
		PromptTokens: int(u.PromptTokens), CompletionTokens: int(u.CompletionTokens),
		CachedTokens: int(u.CachedTokens), ReasoningTokens: int(u.ReasoningTokens),
	}
}
