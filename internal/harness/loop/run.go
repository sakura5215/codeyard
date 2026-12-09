package loop

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/sakura5215/codeyard/internal/events"
	"github.com/sakura5215/codeyard/internal/harness/history"
	"github.com/sakura5215/codeyard/internal/harness/sandbox"
	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/harness/tools"
	"github.com/sakura5215/codeyard/internal/llm"
)

// run 是一次调用的运行状态。
type run struct {
	h       *Harness
	taskID  string
	sess    *session.Log
	hist    *history.Manager
	toolset string
	turns   int
	usage   llm.Usage
	// prior 是这次运行开始之前，同一会话里之前的任务已经用掉的用量。会话日志里的累计用量从它接着算。
	prior llm.Usage
	exec  *tools.Executor
	// started 是这次调用开始的时间。
	started time.Time
	// delivered 是已经写进会话日志的中途消息的标识。进程在"写日志"和"向队列确认"之间崩溃时，
	// 恢复后队列会把同一条消息再给一次，靠它认出来，不重复交给模型。
	delivered map[string]bool

	// write 保护"写日志 + 追加到对话"这两步，让并发结束的工具也按同一个顺序写进两处。
	write sync.Mutex

	// mu 保护 seq：只读工具并发执行时，多个协程会同时发事件。
	mu  sync.Mutex
	seq int
}

func (h *Harness) newRun(taskID string, sess *session.Log) *run {
	r := &run{h: h, taskID: taskID, sess: sess, hist: history.New(h.hist), toolset: h.cfg.Toolset, started: time.Now()}
	r.exec = tools.NewExecutor(h.reg, h.opts.Decider, tools.ExecutorOptions{
		MaxOutput: h.cfg.MaxToolOutput,
		Observe:   toolObserver{r: r},
	})
	return r
}

// loop 是主循环。返回的 error 只表示日志读写失败这类无法继续的情况；
// 模型或工具层面的失败通过 RunResult.Status 和 RunResult.Err 表示。
func (r *run) loop(ctx context.Context, ws sandbox.Workspace) (RunResult, error) {
	cfg := r.h.cfg
	deadline := time.Now().Add(cfg.MaxRuntime)
	for {
		if status := r.stopStatus(ctx, deadline); status != "" {
			return r.finish(ctx, status, "", nil), nil
		}
		if r.turns >= cfg.MaxTurns {
			return r.finish(ctx, StatusMaxTurns, "", nil), nil
		}
		r.turns++
		turn := r.turns
		r.emit(ctx, events.TypeTurnStarted, events.TurnStartedPayload{Turn: turn})

		// 把用户在任务进行期间发来的消息交给模型：它们排在上一轮之后、这一轮的模型请求之前，
		// 不打断正在进行的这一轮，模型在下一次请求时就能看到。
		if err := r.deliverInbox(ctx, turn); err != nil {
			return r.finish(ctx, StatusFailed, "", err), nil
		}

		if r.hist.ShouldCompact() {
			if err := r.compact(ctx); err != nil {
				if errors.Is(err, ErrQuotaExhausted) {
					return r.finish(ctx, StatusQuotaExhausted, "", err), nil
				}
				r.h.opts.Logger.WarnContext(ctx, "压缩上下文失败，继续使用未压缩的对话",
					"task", r.taskID, "turn", turn, "err", err)
			}
		}

		// 请求模型之前先确认额度够用：不够就不发这次请求，任务停下。
		est, err := r.estimate(RequestModel)
		if err != nil {
			return r.finish(ctx, StatusFailed, "", err), nil
		}
		if err := r.checkBudget(ctx, est); err != nil {
			return r.finish(ctx, statusForBudget(err), "", err), nil
		}
		reply, err := r.sample(ctx, turn)
		if err != nil {
			return r.finish(ctx, StatusFailed, "", err), nil
		}
		r.usage.Add(reply.usage)
		// 先把模型的回复和这一轮的用量记进日志，再执行工具。
		// 进程在工具执行途中重启时，才能从日志看出哪些调用还没有结果。
		var usagePtr *llm.Usage
		if reply.usage.PromptTokens > 0 || reply.usage.CompletionTokens > 0 {
			u := reply.usage
			usagePtr = &u
		}
		if _, err := r.sess.Append(ctx, session.KindAssistantMessage, session.AssistantMessagePayload{
			Message: reply.message, Turn: turn, Usage: usagePtr, Total: r.sessionUsage(), Took: reply.took, ContextWindow: cfg.ContextWindow,
		}); err != nil {
			return r.finish(ctx, StatusFailed, "", fmt.Errorf("loop: 写入会话日志: %w", err)), nil
		}
		r.hist.Append(reply.message)
		r.hist.ObserveUsage(reply.usage)
		if r.h.opts.OnUsage != nil {
			r.h.opts.OnUsage(ctx, turn, reply.usage)
		}

		// 模型没有要求调用工具，说明它认为任务已经完成。
		if len(reply.message.ToolCalls) == 0 {
			r.emit(ctx, events.TypeTurnCompleted, events.TurnCompletedPayload{Turn: turn})
			return r.finish(ctx, StatusCompleted, reply.text, nil), nil
		}
		if err := r.runTools(ctx, ws, turn, reply.message.ToolCalls); err != nil {
			return r.finish(ctx, StatusFailed, "", err), nil
		}
		r.emit(ctx, events.TypeTurnCompleted, events.TurnCompletedPayload{Turn: turn})
	}
}

// sessionUsage 返回到此刻为止整个会话的累计用量，包括之前的任务用掉的部分。
func (r *run) sessionUsage() llm.Usage {
	total := r.prior
	total.Add(r.usage)
	return total
}

// deliverInbox 把队列里还没交给模型的消息写进会话日志，写完之后向队列确认。
//
// 读不到队列时不影响任务运行：消息留在队列里，下一轮再取。写日志失败时任务以失败结束，
// 这条消息不会被确认，之后的运行会重新读到它。
func (r *run) deliverInbox(ctx context.Context, turn int) error {
	if r.h.opts.Inbox == nil {
		return nil
	}
	msgs, err := r.h.opts.Inbox.Pending(ctx)
	if err != nil {
		r.h.opts.Logger.WarnContext(ctx, "读取会话消息队列失败，这一轮不处理用户的新消息", "task", r.taskID, "turn", turn, "err", err)
		return nil
	}
	if len(msgs) == 0 {
		return nil
	}
	var ids []string
	if r.delivered == nil {
		r.delivered = map[string]bool{}
	}
	for _, m := range msgs {
		if !r.delivered[m.ID] {
			if _, err := r.sess.Append(ctx, session.KindUserMessage, session.UserMessagePayload{Content: m.Content, MessageID: m.ID}); err != nil {
				return fmt.Errorf("loop: 把用户中途发来的消息写入会话日志: %w", err)
			}
			r.delivered[m.ID] = true
			r.hist.Append(llm.Message{Role: llm.RoleUser, Content: m.Content})
			r.emit(ctx, events.TypeMessageDelivered, events.MessageDeliveredPayload{MessageID: m.ID, Turn: turn})
		}
		// 上次运行写过、还没来得及确认的消息也在待取列表里：不再写一遍，只补上确认。
		ids = append(ids, m.ID)
	}
	if err := r.h.opts.Inbox.Delivered(ctx, ids); err != nil {
		// 日志已经写了，消息不会丢；只是确认没记上，下一轮会再读到它并重新确认。
		r.h.opts.Logger.WarnContext(ctx, "确认用户消息失败，下一轮重新确认", "task", r.taskID, "turn", turn, "err", err)
	}
	return nil
}

// checkBudget 在发起一次模型请求之前检查额度。可以继续时返回 nil，否则返回额度检查给出的错误。
func (r *run) checkBudget(ctx context.Context, est Estimate) error {
	if r.h.opts.Budget == nil {
		return nil
	}
	return r.h.opts.Budget.Check(ctx, est)
}

// statusForBudget 把额度检查给出的错误转成任务应停下的方式。
func statusForBudget(err error) Status {
	if errors.Is(err, ErrQuotaExhausted) {
		return StatusQuotaExhausted
	}
	return StatusFailed
}

// estimate 预估一次请求的规模：输入按对话内容、系统提示词和工具定义估算，输出按配置的上限。
func (r *run) estimate(kind RequestKind) (Estimate, error) {
	est := Estimate{Kind: kind, OutputTokens: r.h.cfg.MaxOutputTokens}
	if kind == RequestCompaction {
		older, _, ok := r.hist.Split()
		if !ok {
			return est, nil
		}
		est.PromptTokens = history.EstimateTokens(older) + history.EstimateTokens([]llm.Message{
			{Role: llm.RoleUser, Content: "此前的对话记录"},
			{Role: llm.RoleSystem, Content: "把对话记录写成摘要"},
		})
		return est, nil
	}
	defs, err := r.h.reg.Definitions(r.toolset)
	if err != nil {
		return est, err
	}
	est.PromptTokens = history.EstimateTokens(r.hist.Messages()) +
		history.EstimateTokens([]llm.Message{{Role: llm.RoleSystem, Content: r.systemPrompt()}})
	for _, d := range defs {
		est.PromptTokens += history.EstimateTokens([]llm.Message{{Content: d.Description}, {Content: string(d.Parameters)}})
	}
	return est, nil
}

// fillInterrupted 给一个没有结果的工具调用补上"结果未知"的记录。
func (r *run) fillInterrupted(ctx context.Context, call llm.ToolCall) error {
	const note = "上次运行在执行这个工具时中断，没有留下结果。当前文件状态未知，请先重新查看相关文件再决定下一步。"
	msg := llm.Message{Role: llm.RoleTool, ToolCallID: call.ID, Content: note}
	if _, err := r.sess.Append(ctx, session.KindToolResult, session.ToolResultPayload{
		CallID: call.ID, Name: call.Name, Output: note, Interrupted: true,
	}); err != nil {
		return fmt.Errorf("loop: 写入会话日志: %w", err)
	}
	r.hist.Append(msg)
	return nil
}

// stopStatus 判断这次运行是否该停下，不该停时返回空串。
func (r *run) stopStatus(ctx context.Context, deadline time.Time) Status {
	if ctx.Err() != nil {
		return StatusCancelled
	}
	if r.h.opts.Control != nil {
		cancelled, err := r.h.opts.Control.Cancelled(ctx)
		if err != nil {
			// 查不到取消状态时不停下，下一轮再查。
			r.h.opts.Logger.WarnContext(ctx, "查询取消状态失败", "task", r.taskID, "err", err)
		} else if cancelled {
			return StatusCancelled
		}
	}
	if time.Now().After(deadline) {
		return StatusTimeout
	}
	return ""
}

// reply 是模型在一轮里的回复。
type reply struct {
	message llm.Message
	text    string
	usage   llm.Usage
	took    time.Duration
}

// sample 请求模型并读完整返回流。
func (r *run) sample(ctx context.Context, turn int) (reply, error) {
	defs, err := r.h.reg.Definitions(r.toolset)
	if err != nil {
		return reply{}, fmt.Errorf("loop: 取工具定义: %w", err)
	}
	stream, err := r.h.llm.ChatStream(ctx, &llm.Request{
		Model:       r.h.cfg.Model,
		System:      r.systemPrompt(),
		Messages:    r.hist.Messages(),
		Tools:       defs,
		Temperature: r.h.cfg.Temperature,
	})
	if err != nil {
		return reply{}, fmt.Errorf("loop: 第 %d 轮请求模型: %w", turn, err)
	}
	var rep reply
	started := time.Now()
	for ev := range stream {
		switch ev.Type {
		case llm.StreamText:
			rep.text += ev.Text
			r.emit(ctx, events.TypeTextDelta, events.TextDeltaPayload{Turn: turn, Delta: ev.Text})
		case llm.StreamToolCall:
			if ev.Tool != nil {
				rep.message.ToolCalls = append(rep.message.ToolCalls, *ev.Tool)
			}
		case llm.StreamUsage:
			if ev.Usage != nil {
				rep.usage = *ev.Usage
			}
		case llm.StreamError:
			return reply{}, fmt.Errorf("loop: 第 %d 轮模型返回出错: %w", turn, ev.Err)
		}
	}
	for i := range rep.message.ToolCalls {
		if rep.message.ToolCalls[i].ID == "" {
			rep.message.ToolCalls[i].ID = fmt.Sprintf("call_%d_%d", turn, i+1)
		}
	}
	rep.message.Role = llm.RoleAssistant
	rep.message.Content = rep.text
	rep.took = time.Since(started)
	return rep, nil
}

// runTools 执行模型要求的全部工具调用，每个工具一结束就把它的结果记进日志和对话。
//
// 返回的 error 表示日志写入失败。日志写不进去时这条结果也不交给模型：
// 模型看到的内容必须都已经落盘，否则重启后重放不出同样的对话。
func (r *run) runTools(ctx context.Context, ws sandbox.Workspace, turn int, calls []llm.ToolCall) error {
	var logErr error
	r.exec.ExecuteEach(ctx, calls, r.toolset, ws, func(o tools.Outcome) {
		msg := llm.Message{Role: llm.RoleTool, ToolCallID: o.Call.ID, Content: o.Output}
		payload := session.ToolResultPayload{
			CallID: o.Call.ID, Name: o.Call.Name, Output: o.Output, Err: errText(o.Err),
			Denied: o.Denied, Turn: turn, Took: o.Took,
			Tokens: history.EstimateTokens([]llm.Message{msg}),
		}
		// 并发执行的工具可能同时结束，按同一顺序写日志和对话。
		r.write.Lock()
		defer r.write.Unlock()
		if logErr != nil {
			return
		}
		if _, err := r.sess.Append(ctx, session.KindToolResult, payload); err != nil {
			logErr = fmt.Errorf("loop: 写入会话日志: %w", err)
			return
		}
		r.hist.Append(msg)
	})
	return logErr
}

// compact 把较早的对话换成摘要。模型生成摘要失败时，用一段简短说明代替。
func (r *run) compact(ctx context.Context) error {
	older, recent, ok := r.hist.Split()
	if !ok {
		return fmt.Errorf("loop: 对话过长但找不到合适的压缩切点")
	}
	before := r.hist.Tokens()
	payload := session.CompactionPayload{DroppedMessages: len(older), BeforeTokens: before}
	// 生成摘要同样是一次模型请求：额度不够时不发这次请求。
	est, estErr := r.estimate(RequestCompaction)
	if estErr != nil {
		return estErr
	}
	if err := r.checkBudget(ctx, est); err != nil {
		return err
	}
	summary, usage, err := history.Compact(ctx, r.h.llm, r.h.cfg.Model, older)
	if err != nil {
		summary = history.BriefSummary(older)
	}
	payload.Summary = summary
	kept := append([]llm.Message{{Role: llm.RoleUser, Content: session.CompactionMessage(payload)}}, recent...)
	payload.AfterTokens = history.EstimateTokens(kept)
	payload.Turn = r.turns
	// 生成摘要失败时模型也可能已经返回了一部分用量，照实记下。
	payload.Cost = usage
	if _, logErr := r.sess.Append(ctx, session.KindCompaction, payload); logErr != nil {
		return fmt.Errorf("loop: 写入压缩记录: %w", logErr)
	}
	r.hist.Replace(kept)
	r.usage.Add(usage)
	r.emit(ctx, events.TypeCompacted, events.CompactedPayload{
		Turn:         r.turns,
		BeforeTokens: before,
		AfterTokens:  payload.AfterTokens,
		Cost:         eventsUsage(usage),
	})
	return err
}

// eventsUsage 把用量转成事件里的结构。用量为零时返回 nil，事件里不带这个字段。
func eventsUsage(u llm.Usage) *events.Usage {
	if u.PromptTokens == 0 && u.CompletionTokens == 0 {
		return nil
	}
	return &events.Usage{
		PromptTokens: int64(u.PromptTokens), CompletionTokens: int64(u.CompletionTokens),
		CachedTokens: int64(u.CachedTokens), ReasoningTokens: int64(u.ReasoningTokens),
	}
}

// finish 发出结束事件并组装运行结果。
//
// 结束事件有四种，每次运行只发其中一种：正常结束、中途停下、出错结束、被取消。
// 停下和出错的区别是：停下是平台按规则主动停的，不是哪里坏了（见 Status.Stopped）。
func (r *run) finish(ctx context.Context, status Status, output string, err error) RunResult {
	r.appendEnd(ctx, status, output, err)
	switch {
	case status == StatusCompleted:
		r.emit(ctx, events.TypeRunFinished, events.RunFinishedPayload{Turns: r.turns, Output: output})
	case status.Stopped():
		r.emit(ctx, events.TypeRunStopped, events.RunStoppedPayload{
			Turns: r.turns, ReasonCode: string(status), Reason: status.StopReason(), CanContinue: true,
		})
	case status == StatusCancelled:
		r.emit(ctx, events.TypeRunCancelled, events.RunCancelledPayload{Turns: r.turns, CanContinue: true})
	default:
		r.emit(ctx, events.TypeRunFailed, events.RunFailedPayload{
			Turns: r.turns, Error: endReason(status, err), CanContinue: true,
		})
	}
	return RunResult{Status: status, Output: output, Turns: r.turns, Usage: r.usage, Err: err}
}

// appendEnd 把这次运行的结束记录写进日志。
//
// 结束记录不使用任务的上下文：任务被取消时上下文已经失效，但结束记录仍然要写下来。
func (r *run) appendEnd(ctx context.Context, status Status, output string, err error) {
	endCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	payload := session.RunEndPayload{
		Status: string(status), Turns: r.turns, Usage: r.usage, Took: time.Since(r.started),
	}
	if status == StatusCompleted {
		payload.Output = output
	}
	payload.Err = endReason(status, err)
	if _, werr := r.sess.Append(endCtx, session.KindRunEnd, payload); werr != nil {
		r.h.opts.Logger.ErrorContext(ctx, "写入结束记录失败", "task", r.taskID, "err", werr)
	}
}

func endReason(status Status, err error) string {
	if err != nil {
		// 错误里的"loop: "是包名前缀，对调用方没有意义。
		return strings.TrimPrefix(err.Error(), "loop: ")
	}
	switch status {
	case StatusMaxTurns:
		return "轮数达到上限"
	case StatusTimeout:
		return "运行时间达到上限"
	case StatusQuotaExhausted:
		return "额度用尽，任务停止"
	}
	return string(status)
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// emit 给事件编号后交给事件输出口。输出失败只记日志，不影响任务运行。
func (r *run) emit(ctx context.Context, typ events.Type, payload any) {
	if r.h.sink == nil {
		return
	}
	r.mu.Lock()
	r.seq++
	seq := r.seq
	r.mu.Unlock()
	ev, err := events.New(r.taskID, seq, typ, time.Now(), payload)
	if err != nil {
		r.h.opts.Logger.ErrorContext(ctx, "构造事件失败", "task", r.taskID, "type", typ, "err", err)
		return
	}
	if err := r.h.sink.Emit(ctx, ev); err != nil {
		r.h.opts.Logger.WarnContext(ctx, "输出事件失败", "task", r.taskID, "type", typ, "err", err)
	}
}

// toolFinishedOutputLimit 是事件里保留的工具输出长度上限（字符数）。
const toolFinishedOutputLimit = 2000

// toolObserver 把工具的执行情况发成事件。
type toolObserver struct{ r *run }

func (o toolObserver) OnCalled(call llm.ToolCall) {
	o.r.emit(context.Background(), events.TypeToolCalled, events.ToolCalledPayload{
		Turn: o.r.turns,
		Call: call.ID,
		Name: call.Name,
		Args: call.Args,
	})
}

func (o toolObserver) OnFinished(out tools.Outcome) {
	output, truncated := clipRunes(out.Output, toolFinishedOutputLimit)
	o.r.emit(context.Background(), events.TypeToolFinished, events.ToolFinishedPayload{
		Turn:      o.r.turns,
		CallID:    out.Call.ID,
		Output:    output,
		Truncated: truncated,
		Err:       errText(out.Err),
		Denied:    out.Denied,
		Took:      out.Took,
	})
}

func clipRunes(s string, n int) (string, bool) {
	runes := []rune(s)
	if len(runes) <= n {
		return s, false
	}
	return string(runes[:n]), true
}

// systemPrompt 返回本次请求使用的系统提示词。
func (r *run) systemPrompt() string {
	if r.h.cfg.SystemPrompt != "" {
		return r.h.cfg.SystemPrompt
	}
	names, _ := r.h.reg.Definitions(r.toolset)
	parts := make([]string, 0, len(names))
	for _, d := range names {
		parts = append(parts, d.Name)
	}
	return fmt.Sprintf(defaultSystemPrompt, strings.Join(parts, "、"))
}
