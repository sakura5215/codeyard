package loop

import (
	"context"
	"encoding/json"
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

	// sub 是同一会话里子智能体到目前为止的用量，主智能体和它的子智能体共用同一个计数。
	// 主智能体自己的用量记在 usage 里，两者不相交，加起来才是整个会话的用量。
	sub *usageTotal
	// seqc 给这个任务的事件编号，主智能体和它的子智能体共用，事件序号才不会撞。
	seqc *seqCounter

	// agent 不为空时，这次运行是一个子智能体的运行。
	agent *agent
	// pool 不为空时，这次运行是主智能体的运行，并且允许它派出子智能体。
	pool *agentPool
}

// usageTotal 是一个可以由多个协程同时累加的用量计数。
type usageTotal struct {
	mu sync.Mutex
	u  llm.Usage
}

func (t *usageTotal) add(u llm.Usage) {
	if u.PromptTokens == 0 && u.CompletionTokens == 0 {
		return
	}
	t.mu.Lock()
	t.u.Add(u)
	t.mu.Unlock()
}

func (t *usageTotal) get() llm.Usage {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.u
}

// seqCounter 给一个任务的事件编号，主智能体和它的子智能体共用。只读工具并发执行、多个子智能体同时运行时，多个协程会同时发事件。
type seqCounter struct {
	mu  sync.Mutex
	seq int
}

func (c *seqCounter) next() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	return c.seq
}

func (h *Harness) newRun(taskID string, sess *session.Log) *run {
	// 这个任务允许派出子智能体时，主智能体才能用派出子智能体的工具。
	acc := tools.Solo
	if h.opts.SubAgents {
		acc = tools.Root
	}
	r := &run{h: h, taskID: taskID, sess: sess, hist: history.New(h.hist), toolset: h.cfg.Toolset, started: time.Now(),
		sub: &usageTotal{}, seqc: &seqCounter{}}
	r.exec = tools.NewExecutor(h.reg, h.opts.Decider, tools.ExecutorOptions{
		MaxOutput: h.cfg.MaxToolOutput,
		Access:    acc,
		Observe:   toolObserver{r: r},
	})
	return r
}

// seedSub 在从日志恢复时把子智能体的用量计入累计用量：日志里子智能体的记录记着它们每次请求的用量。
// 这次的用量计数（r.sub）从它接着算。
func (r *run) seedSub(ctx context.Context, entries []session.Entry) {
	if !r.h.opts.SubAgents {
		return
	}
	records, err := session.ReplayAgents(entries)
	if err != nil {
		// 日志读不懂时 Resume 已经报过错；这里只是不计子智能体的用量，不影响任务运行。
		r.h.opts.Logger.WarnContext(ctx, "统计子智能体的用量失败", "task", r.taskID, "err", err)
		return
	}
	for _, rec := range records {
		r.sub.add(rec.State.Usage)
	}
}

// newChild 为主智能体的一个子智能体建立一次运行。它和主智能体写同一份会话日志、共用子智能体用量的计数和
// 事件编号；对话用它自己的（第一次运行时是空的，之后接着上一次的），工具按子智能体的范围判断可用性。
func (r *run) newChild(a *agent) *run {
	h := r.h // 调用方（agentPool.startLocked）持有锁，这里建好之后只有子智能体自己的协程使用它。
	if a.hist == nil {
		a.hist = history.New(h.hist)
	}
	c := &run{h: h, taskID: r.taskID, sess: r.sess, hist: a.hist, toolset: r.toolset, started: time.Now(),
		sub: r.sub, seqc: r.seqc, agent: a}
	c.exec = tools.NewExecutor(h.reg, h.opts.Decider, tools.ExecutorOptions{
		MaxOutput: h.cfg.MaxToolOutput,
		Access:    tools.Child,
		Observe:   toolObserver{r: c},
	})
	return c
}

// begin 是子智能体一次运行的开始：把主智能体交给它的任务写进日志和它自己的对话。
// 之后才允许请求模型（见 session 包：进入模型上下文的内容必须已经写进日志）。
func (r *run) begin(ctx context.Context, task string, followUp bool) error {
	if followUp {
		p := session.AgentInputPayload{Text: task, FollowUp: true}
		if _, err := r.append(ctx, session.KindAgentInput, p); err != nil {
			return fmt.Errorf("loop: 写入会话日志: %w", err)
		}
		r.hist.Append(llm.Message{Role: llm.RoleUser, Content: session.AgentInputMessage(p)})
		return nil
	}
	p := session.AgentStartPayload{ID: r.agent.id, Name: r.agent.name, Task: task}
	if _, err := r.append(ctx, session.KindAgentStart, p); err != nil {
		return fmt.Errorf("loop: 写入会话日志: %w", err)
	}
	r.hist.Append(llm.Message{Role: llm.RoleUser, Content: session.AgentStartMessage(p)})
	return nil
}

// append 写一条记录进会话日志：主智能体的运行写主智能体的记录，子智能体的运行写它自己的记录。
func (r *run) append(ctx context.Context, kind session.Kind, payload any) (session.Entry, error) {
	if r.agent != nil {
		return r.sess.AppendAs(ctx, r.agent.id, kind, payload)
	}
	return r.sess.Append(ctx, kind, payload)
}

// loop 是主循环。返回的 error 只表示日志读写失败这类无法继续的情况；
// 模型或工具层面的失败通过 RunResult.Status 和 RunResult.Err 表示。
func (r *run) loop(ctx context.Context, ws sandbox.Workspace) (RunResult, error) {
	cfg := r.h.cfg
	runtime, maxTurns := cfg.MaxRuntime, cfg.MaxTurns
	if r.agent != nil {
		// 子智能体有自己的轮数和时间上限，并且不能超过主智能体剩下的时间（主智能体结束时它会一并关闭）。
		runtime, maxTurns = cfg.agentRuntime(), cfg.agentMaxTurns()
	} else if r.pool == nil && r.h.opts.SubAgents {
		// 主智能体第一次运行：建立子智能体的管理，并把上次运行中断时留下的结果接上。
		pool, err := newAgentPool(ctx, r, ws)
		if err != nil {
			return RunResult{}, err
		}
		r.pool = pool
		// 四个工具从上下文里找到当前任务的子智能体管理。
		ctx = context.WithValue(ctx, poolKey{}, pool)
	}
	deadline := time.Now().Add(runtime)
	// truncated 是到这一轮为止，模型的回复连续被截断的次数。
	truncated := 0
	for {
		if status := r.stopStatus(ctx, deadline); status != "" {
			return r.finish(ctx, status, "", nil), nil
		}
		if r.turns >= maxTurns {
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
		// 主智能体发给子智能体的补充要求，也在它这一轮请求模型之前交给它。
		if r.agent != nil {
			if err := r.deliverInputs(ctx); err != nil {
				return r.finish(ctx, StatusFailed, "", err), nil
			}
		}
		// 子智能体交来的结果也在这时交给主智能体：排在用户消息之后、这一轮的模型请求之前。
		if r.pool != nil {
			if err := r.deliverReports(ctx, turn); err != nil {
				return r.finish(ctx, StatusFailed, "", err), nil
			}
		}

		if !r.h.cfg.DisableCompaction && r.hist.ShouldCompact() {
			if err := r.compact(ctx, false); err != nil {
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
		if llm.IsContextOverflow(err) {
			// 对话已经放不进模型的上下文窗口：压缩一次，再试这一轮的请求。
			reply, err = r.recoverOverflow(ctx, turn, err)
		}
		if err != nil {
			return r.finish(ctx, statusForBudget(err), "", err), nil
		}
		r.usage.Add(reply.usage)

		// 回复被截断时内容不完整，它要求的工具调用不能执行（参数可能只写了一半）。
		// 连续几次都被截断，说明照这样输出下去不会有完整的结果，任务以失败结束。
		if reply.finish == llm.FinishLength {
			truncated++
			if truncated >= maxTruncatedReplies {
				return r.finish(ctx, StatusFailed, "", fmt.Errorf("loop: 模型的回复连续 %d 次达到输出长度的上限，内容不完整", truncated)), nil
			}
		} else {
			truncated = 0
		}
		// 回复里的工具调用超过每轮上限时，只保留前一段：保留多了，这条回复本身就会把对话撑爆。
		// 被截断的回复另有处理（下面的分支），不在这里改。
		var note string
		var badArgs map[string]bool
		if reply.finish != llm.FinishLength {
			t := r.trimToolCalls(reply.message.ToolCalls)
			reply.message.ToolCalls = t.kept
			note = t.notice()
			badArgs = sanitizeArgs(reply.message.ToolCalls)
		}
		if err := r.recordReply(ctx, turn, reply); err != nil {
			return r.finish(ctx, StatusFailed, "", err), nil
		}
		if reply.finish == llm.FinishLength {
			if err := r.rejectTruncated(ctx, turn, reply); err != nil {
				return r.finish(ctx, StatusFailed, "", err), nil
			}
			r.emit(ctx, events.TypeTurnCompleted, events.TurnCompletedPayload{Turn: turn})
			continue
		}

		// 模型没有要求调用工具，说明它认为任务已经完成。
		if len(reply.message.ToolCalls) == 0 {
			r.emit(ctx, events.TypeTurnCompleted, events.TurnCompletedPayload{Turn: turn})
			return r.finish(ctx, StatusCompleted, reply.text, nil), nil
		}
		if err := r.runTools(ctx, ws, turn, reply.message.ToolCalls, badArgs); err != nil {
			return r.finish(ctx, StatusFailed, "", err), nil
		}
		// 说明放在工具结果之后：带着工具调用的助手消息后面必须紧跟每个调用的结果。
		if note != "" {
			if err := r.appendNotice(ctx, note); err != nil {
				return r.finish(ctx, StatusFailed, "", err), nil
			}
		}
		r.emit(ctx, events.TypeTurnCompleted, events.TurnCompletedPayload{Turn: turn})
	}
}

// trimmedCalls 是一条回复里的工具调用经过筛选之后留下的部分，以及被去掉的调用个数。
type trimmedCalls struct {
	kept    []llm.ToolCall
	dropped int // 超出每轮上限而没有保留的调用个数
}

// notice 返回写给模型的说明：这条回复里的调用有几个执行了，其余的为什么没有执行。
// 没有去掉任何调用时返回空字符串。
func (t trimmedCalls) notice() string {
	if t.dropped == 0 {
		return ""
	}
	return fmt.Sprintf("系统提示：你上一条回复里有 %d 个工具调用，每一轮最多执行 %d 个，所以只有前 %d 个被执行并保留在对话里；"+
		"其余 %d 个没有执行，也没有保留在对话里。请根据已有的结果接着做，把剩下的工作放到后面的轮次里。",
		len(t.kept)+t.dropped, len(t.kept), len(t.kept), t.dropped)
}

// trimToolCalls 把一条回复里的工具调用截到每轮上限以内（见 trimmedCalls）。
//
// 模型（尤其是小模型）偶尔会一口气给出成百上千个调用。全部执行的话结果会占满模型的上下文窗口；
// 只限制执行、把调用本身留在对话里也不够，因为一条带着上百个调用的回复本身就占几千个 token，
// 后面的请求都发不出去。所以超出的调用既不执行，也不留在对话里，模型收到一条说明。
//
// 这里不区分"重复的调用"：同样的调用连发两次可能是有意为之（比如派出两个子智能体各自独立地
// 做同一件事），去重会把它误伤。
func (r *run) trimToolCalls(calls []llm.ToolCall) trimmedCalls {
	limit := r.h.cfg.maxToolCallsPerTurn()
	if len(calls) <= limit {
		return trimmedCalls{kept: calls}
	}
	return trimmedCalls{kept: calls[:limit], dropped: len(calls) - limit}
}

// maxTruncatedReplies 是模型的回复连续被截断多少次之后，任务以失败结束。
//
// 每一次被截断的回复都要模型重新输出一遍，一直截断就没有进展，所以要有个上限。
const maxTruncatedReplies = 3

// recordReply 先把模型的回复和这一轮的用量记进日志和对话，之后才执行工具。
// 进程在工具执行途中重启时，才能从日志看出哪些调用还没有结果。
//
// 回复什么内容都没有（被截断得太早）时不记助手消息：对话里不能出现一条既没有文字、
// 也没有工具调用的助手消息，推理服务会拒绝这样的请求。
func (r *run) recordReply(ctx context.Context, turn int, reply reply) error {
	// 参数不是合法 JSON 的调用在这里统一改成空参数（{}）：残缺的参数记不进日志，
	// 有些推理服务下次收到它时也会拒绝整个请求。被截断的回复由 rejectTruncated 全部跳过；
	// 其余回复里残缺的调用已被 sanitizeArgs 标记，执行时单独说明；这里再扫一遍是兜底。
	sanitizeArgs(reply.message.ToolCalls)
	if reply.text != "" || len(reply.message.ToolCalls) > 0 {
		var usagePtr *llm.Usage
		if reply.usage.PromptTokens > 0 || reply.usage.CompletionTokens > 0 {
			u := reply.usage
			usagePtr = &u
		}
		payload := session.AssistantMessagePayload{
			Message: reply.message, Turn: turn, Usage: usagePtr, Total: r.sessionUsage(), Took: reply.took,
			ContextWindow: r.h.cfg.ContextWindow, Truncated: reply.finish == llm.FinishLength,
		}
		if _, err := r.append(ctx, session.KindAssistantMessage, payload); err != nil {
			return fmt.Errorf("loop: 写入会话日志: %w", err)
		}
		r.hist.Append(reply.message)
	}
	r.hist.ObserveUsage(reply.usage)
	if r.agent != nil {
		// 子智能体的请求：用量记进共用的计数，通知也走单独的回调。
		r.sub.add(reply.usage)
		if r.h.opts.OnAgentUsage != nil {
			h := r.h.opts
			h.OnAgentUsage(ctx, r.agent.id, r.agent.name, turn, reply.usage)
		}
		return nil
	}
	if r.h.opts.OnUsage != nil {
		r.h.opts.OnUsage(ctx, turn, reply.usage)
	}
	return nil
}

// truncatedCallNote 是回复被截断时，写给每个没有执行的工具调用的说明。
const truncatedCallNote = "这次调用没有执行：模型上一条回复达到了输出长度的上限，这里的参数不完整。" +
	"请重新发起这个调用；一次要写的内容太多时拆成几次，每次少写一些。"

// truncatedReplyNote 是回复被截断、并且没有工具调用时，写给模型的话。
const truncatedReplyNote = "系统提示：你上一条回复达到了输出长度的上限，后面的内容没有输出出来。" +
	"请把剩下的内容说完，并尽量精简；一次写不完的内容就分几次写。"

// rejectTruncated 处理一次被截断的回复：它要求的工具调用一个都不执行，每个调用给模型回一条说明，
// 让模型重新发起。回复里没有工具调用时，告诉模型接着把话说完。
// 回复本身已经由 recordReply 记进日志和对话。
func (r *run) rejectTruncated(ctx context.Context, turn int, reply reply) error {
	if len(reply.message.ToolCalls) == 0 {
		return r.appendNotice(ctx, truncatedReplyNote)
	}
	for i := range reply.message.ToolCalls {
		call := reply.message.ToolCalls[i]
		msg := llm.Message{Role: llm.RoleTool, ToolCallID: call.ID, Content: truncatedCallNote}
		r.emit(ctx, events.TypeToolCalled, events.ToolCalledPayload{Turn: turn, Call: call.ID, Name: call.Name, Args: call.Args})
		payload := session.ToolResultPayload{
			CallID: call.ID, Name: call.Name, Output: truncatedCallNote, Err: truncatedCallNote, Skipped: true, Turn: turn,
			Tokens: history.EstimateTokens([]llm.Message{msg}),
		}
		if _, err := r.append(ctx, session.KindToolResult, payload); err != nil {
			return fmt.Errorf("loop: 写入会话日志: %w", err)
		}
		r.hist.Append(msg)
		r.emit(ctx, events.TypeToolFinished, events.ToolFinishedPayload{Turn: turn, CallID: call.ID, Output: truncatedCallNote, Err: truncatedCallNote})
	}
	return nil
}

// badArgsCallNote 是参数残缺的工具调用没有得到执行时，写给模型的说明。
const badArgsCallNote = "这次调用没有执行：参数不是合法的 JSON 对象，可能没有写完。请重新发起这个调用。"

// sanitizeArgs 把参数不是合法 JSON 的工具调用就地改成空参数，并返回这些调用的 ID 集合。
//
// 模型输出的工具参数偶尔不是合法的 JSON：推理服务的解析器可能拼出半成品，小模型也可能自己写坏。
// 残缺的参数记不进会话日志——序列化时就会失败，整个任务跟着失败。所以一律在进入日志之前换成空参数；
// 没有被截断的回复里这样的调用不执行，给模型一条说明让它重新发起（见 rejectBadArgs）。
func sanitizeArgs(calls []llm.ToolCall) map[string]bool {
	var bad map[string]bool
	for i := range calls {
		if !json.Valid(calls[i].Args) {
			if bad == nil {
				bad = make(map[string]bool)
			}
			bad[calls[i].ID] = true
			calls[i].Args = json.RawMessage("{}")
		}
	}
	return bad
}

// rejectBadArgs 记一次没有执行的工具调用：参数残缺。回复本身已经由 recordReply 记进日志，
// 参数在那里也被换成了空对象；这里补上"没有执行"的说明，让模型重新发起。
func (r *run) rejectBadArgs(ctx context.Context, turn int, call llm.ToolCall) error {
	r.emit(ctx, events.TypeToolCalled, events.ToolCalledPayload{Turn: turn, Call: call.ID, Name: call.Name, Args: call.Args})
	msg := llm.Message{Role: llm.RoleTool, ToolCallID: call.ID, Content: badArgsCallNote}
	payload := session.ToolResultPayload{
		CallID: call.ID, Name: call.Name, Output: badArgsCallNote, Err: badArgsCallNote, Skipped: true, Turn: turn,
		Tokens: history.EstimateTokens([]llm.Message{msg}),
	}
	if _, err := r.append(ctx, session.KindToolResult, payload); err != nil {
		return fmt.Errorf("loop: 写入会话日志: %w", err)
	}
	r.hist.Append(msg)
	r.emit(ctx, events.TypeToolFinished, events.ToolFinishedPayload{Turn: turn, CallID: call.ID, Output: badArgsCallNote, Err: badArgsCallNote})
	return nil
}

// appendNotice 写入一条系统说明。系统说明以用户角色的消息进入模型上下文。
func (r *run) appendNotice(ctx context.Context, text string) error {
	if _, err := r.append(ctx, session.KindNotice, session.NoticePayload{Text: text}); err != nil {
		return fmt.Errorf("loop: 写入系统说明: %w", err)
	}
	r.hist.Append(llm.Message{Role: llm.RoleUser, Content: text})
	return nil
}

// sessionUsage 返回到此刻为止整个会话的累计用量：之前的任务、这次的主智能体和子智能体用掉的部分。
func (r *run) sessionUsage() llm.Usage {
	total := r.prior
	total.Add(r.usage)
	total.Add(r.sub.get())
	return total
}

// deliverReports 把子智能体交来的结果写进主智能体的日志和对话。写完日志之后才告诉子智能体的管理"已经交了"：
// 进程在两步之间中断，恢复后这份结果会被再交一次，不会丢。
func (r *run) deliverReports(ctx context.Context, turn int) error {
	reports := r.pool.takeReports()
	for _, rep := range reports {
		if _, err := r.append(ctx, session.KindAgentReport, rep); err != nil {
			return fmt.Errorf("loop: 把子智能体的结果写入会话日志: %w", err)
		}
		r.hist.Append(llm.Message{Role: llm.RoleAssistant, Content: session.AgentReportMessage(rep)})
		r.pool.reported([]session.AgentReportPayload{rep})
		r.emit(ctx, events.TypeAgentReport, events.AgentReportPayload{Turn: turn, Agent: rep.AgentID, AgentName: rep.Name, Status: rep.Status})
	}
	return nil
}

// deliverInputs 把主智能体发来的补充要求交给子智能体：写进它自己的日志和对话。
func (r *run) deliverInputs(ctx context.Context) error {
	inputs := r.agent.pool.takeInputs(r.agent)
	for _, in := range inputs {
		if _, err := r.append(ctx, session.KindAgentInput, in); err != nil {
			return fmt.Errorf("loop: 把主智能体的补充要求写入会话日志: %w", err)
		}
		r.hist.Append(llm.Message{Role: llm.RoleUser, Content: session.AgentInputMessage(in)})
	}
	return nil
}

// deliverInbox 把队列里还没交给模型的消息写进会话日志，写完之后向队列确认。
//
// 读不到队列时不影响任务运行：消息留在队列里，下一轮再取。写日志失败时任务以失败结束，
// 这条消息不会被确认，之后的运行会重新读到它。
func (r *run) deliverInbox(ctx context.Context, turn int) error {
	// 子智能体不接收用户的消息：只有主智能体和用户对话。
	if r.h.opts.Inbox == nil || r.agent != nil {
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
			if _, err := r.append(ctx, session.KindUserMessage, session.UserMessagePayload{Content: m.Content, MessageID: m.ID}); err != nil {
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

// estimateCompaction 估算把 older 这些消息写成摘要的请求规模（输入部分）。
func estimateCompaction(older []llm.Message) int {
	return history.EstimateTokens(older) + history.EstimateTokens([]llm.Message{
		{Role: llm.RoleUser, Content: "此前的对话记录"},
		{Role: llm.RoleSystem, Content: "把对话记录写成摘要"},
	})
}

// estimate 预估一次请求的规模：输入按对话内容、系统提示词和工具定义估算，输出按配置的上限。
func (r *run) estimate(kind RequestKind) (Estimate, error) {
	est := Estimate{Kind: kind, OutputTokens: r.h.cfg.MaxOutputTokens}
	if kind == RequestCompaction {
		older, _, ok := r.hist.Split()
		if !ok {
			return est, nil
		}
		est.PromptTokens = estimateCompaction(older)
		return est, nil
	}
	defs, err := r.h.reg.DefinitionsFor(r.toolset, r.access())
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
	note := "上次运行在执行这个工具时中断，没有留下结果。当前文件状态未知，请先重新查看相关文件再决定下一步。"
	switch call.Name {
	case toolSpawnAgent, toolSendMsg, toolWaitAgent, toolCloseAgent:
		// 上次运行时的子智能体已经不在运行；它们的结果（或者"结果未知"）在恢复之后一并交给主智能体。
		note = "上次运行在处理子智能体时中断，这次调用没有留下结果。之前派出的子智能体现在都不再运行：" +
			"它们已经得出的结果会交给你，没有得出的记为结果未知。还需要它们做的工作，请重新派出。"
	}
	msg := llm.Message{Role: llm.RoleTool, ToolCallID: call.ID, Content: note}
	if _, err := r.append(ctx, session.KindToolResult, session.ToolResultPayload{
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
	// finish 是这次回复的结束原因，取值见 llm.FinishStop 等。
	finish string
}

// sample 请求模型并读完整返回流。
func (r *run) sample(ctx context.Context, turn int) (reply, error) {
	defs, err := r.h.reg.DefinitionsFor(r.toolset, r.access())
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
		case llm.StreamDone:
			rep.finish = ev.Finish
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

// recoverOverflow 处理"对话放不进模型的上下文窗口"：先压缩对话，再把这一轮的请求重试一次。
//
// 按期压缩靠的是对上下文大小的估算，估算偏小、或者配置的窗口比模型实际的大时，
// 推理服务会拒绝请求。这里压缩一次作为补救。只重试一次：压缩之后还放不下，
// 说明放不下的就是最后这几条消息，再压缩也无济于事，返回错误让任务以失败结束。
func (r *run) recoverOverflow(ctx context.Context, turn int, cause error) (reply, error) {
	// 压缩被关闭时（评测对比用），超窗没有补救，直接失败。
	if r.h.cfg.DisableCompaction {
		return reply{}, fmt.Errorf("loop: 第 %d 轮的对话超出了模型的上下文窗口（压缩已关闭）: %w", turn, cause)
	}
	r.h.opts.Logger.WarnContext(ctx, "对话超出了模型的上下文窗口，压缩后重试这一轮的请求",
		"task", r.taskID, "turn", turn, "err", cause)
	if err := r.compact(ctx, true); err != nil {
		if errors.Is(err, ErrQuotaExhausted) {
			return reply{}, err
		}
		return reply{}, fmt.Errorf("loop: 第 %d 轮的对话超出了模型的上下文窗口，而且无法再压缩（%s）: %w", turn, err, cause)
	}
	rep, err := r.sample(ctx, turn)
	if err == nil {
		return rep, nil
	}
	if llm.IsContextOverflow(err) {
		return reply{}, fmt.Errorf("loop: 第 %d 轮的对话超出了模型的上下文窗口，压缩之后仍然放不下，请换用上下文窗口更大的模型或开一个新的会话: %w", turn, err)
	}
	return reply{}, err
}

// runTools 执行模型要求的全部工具调用，每个工具一结束就把它的结果记进日志和对话。
//
// 返回的 error 表示日志写入失败。日志写不进去时这条结果也不交给模型：
// 模型看到的内容必须都已经落盘，否则重启后重放不出同样的对话。
func (r *run) runTools(ctx context.Context, ws sandbox.Workspace, turn int, calls []llm.ToolCall, badArgs map[string]bool) error {
	// 参数残缺的调用不进执行器，每个给模型回一条说明，让它重新发起。
	exec := calls
	if len(badArgs) > 0 {
		exec = make([]llm.ToolCall, 0, len(calls))
		for _, call := range calls {
			if badArgs[call.ID] {
				if err := r.rejectBadArgs(ctx, turn, call); err != nil {
					return err
				}
				continue
			}
			exec = append(exec, call)
		}
	}
	if len(exec) == 0 {
		return nil
	}
	var logErr error
	r.exec.ExecuteEach(ctx, exec, r.toolset, ws, func(o tools.Outcome) {
		msg := llm.Message{Role: llm.RoleTool, ToolCallID: o.Call.ID, Content: o.Output}
		payload := session.ToolResultPayload{
			CallID: o.Call.ID, Name: o.Call.Name, Output: o.Output, Err: errText(o.Err),
			Denied: o.Denied, Turn: turn, Took: o.Took,
			Tokens: history.EstimateTokens([]llm.Message{msg}),
		}
		// 记下这次调用改了什么，用来发现几个智能体改了同一个文件。
		if o.Err == nil {
			switch o.Call.Name {
			case "write_file", "apply_patch":
				r.noteWrite(o.Call)
			case "run_command":
				if r.agent != nil {
					r.agent.pool.noteCommand(r.agent.id)
				}
			}
		}
		// 并发执行的工具可能同时结束，按同一顺序写日志和对话。
		r.write.Lock()
		defer r.write.Unlock()
		if logErr != nil {
			return
		}
		if _, err := r.append(ctx, session.KindToolResult, payload); err != nil {
			logErr = fmt.Errorf("loop: 写入会话日志: %w", err)
			return
		}
		r.hist.Append(msg)
	})
	return logErr
}

// noteWrite 记下主智能体或一个子智能体用文件工具写了哪个文件。命令改了哪些文件无法追踪，不在这里记。
func (r *run) noteWrite(call llm.ToolCall) {
	file := tools.ArgString(call.Args, "path")
	if file == "" {
		return
	}
	switch {
	case r.agent != nil:
		r.agent.pool.noteWrite(r.agent.id, file)
	case r.pool != nil:
		r.pool.noteWrite("", file)
	}
}

// compact 把较早的对话换成摘要。模型生成摘要失败时，用一段简短说明代替。
//
// allowTail 为 true 时（补救性的压缩，见 recoverOverflow），按保留量找不到切点就退一步：
// 只保留最后一组，前面的全部换成摘要。
func (r *run) compact(ctx context.Context, allowTail bool) error {
	older, recent, ok := r.hist.Split()
	if !ok && allowTail {
		older, recent, ok = r.hist.SplitTail()
	}
	if !ok {
		return fmt.Errorf("loop: 对话过长但找不到合适的压缩切点")
	}
	before := r.hist.Tokens()
	payload := session.CompactionPayload{DroppedMessages: len(older), BeforeTokens: before}
	// 生成摘要同样是一次模型请求：额度不够时不发这次请求。
	est := Estimate{Kind: RequestCompaction, PromptTokens: estimateCompaction(older), OutputTokens: r.h.cfg.MaxOutputTokens}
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
	if _, logErr := r.append(ctx, session.KindCompaction, payload); logErr != nil {
		return fmt.Errorf("loop: 写入压缩记录: %w", logErr)
	}
	r.hist.Replace(kept)
	r.usage.Add(usage)
	if r.agent != nil {
		r.sub.add(usage)
	}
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
	if r.agent != nil {
		// 子智能体的一次运行结束：不发任务的结束事件（任务没有结束），把结果交给主智能体。
		r.agent.pool.finishRun(r.agent, status, output, err)
		return RunResult{Status: status, Output: output, Turns: r.turns, Usage: r.usage, Err: err}
	}
	// 主智能体结束：它派出的子智能体全部关闭。
	if r.pool != nil {
		r.pool.shutdown()
	}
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
	return RunResult{Status: status, Output: output, Turns: r.turns, Usage: r.taskUsage(), Err: err}
}

// taskUsage 返回到此刻为止这个任务的全部用量：主智能体的加上子智能体的。
// 恢复运行时，日志里已有的用量在恢复时已经各自算进 usage（主智能体的）和 sub（子智能体的）；
// 子智能体的运行返回自己这一次的用量。
func (r *run) taskUsage() llm.Usage {
	if r.agent != nil {
		return r.usage
	}
	u := r.usage
	u.Add(r.sub.get())
	return u
}

// appendEnd 把这次运行的结束记录写进日志。
//
// 结束记录不使用任务的上下文：任务被取消时上下文已经失效，但结束记录仍然要写下来。
func (r *run) appendEnd(ctx context.Context, status Status, output string, err error) {
	endCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	payload := session.RunEndPayload{
		Status: string(status), Turns: r.turns, Usage: r.taskUsage(), Took: time.Since(r.started),
	}
	if status == StatusCompleted {
		payload.Output = output
	}
	payload.Err = endReason(status, err)
	if _, werr := r.append(endCtx, session.KindRunEnd, payload); werr != nil {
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
	seq := r.seqc.next()
	if r.agent != nil {
		payload = tagAgent(payload, r.agent.id, r.agent.name)
	}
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

// access 返回这次运行可以用哪些工具：子智能体按子智能体的范围；主智能体在这个任务允许时才能派出子智能体。
func (r *run) access() tools.Access {
	if r.agent != nil {
		return tools.Child
	}
	if r.h.opts.SubAgents {
		return tools.Root
	}
	return tools.Solo
}

// systemPrompt 返回本次请求使用的系统提示词。子智能体用它自己的；主智能体在允许派出子智能体时多一段使用说明。
func (r *run) systemPrompt() string {
	if r.h.cfg.SystemPrompt != "" {
		return appendSkillsIndex(r.h.cfg.SystemPrompt, r.h.cfg.Skills)
	}
	names, _ := r.h.reg.DefinitionsFor(r.toolset, r.access())
	parts := make([]string, 0, len(names))
	for _, d := range names {
		parts = append(parts, d.Name)
	}
	if r.agent != nil {
		// 子智能体看不到技能索引：技能面向任务，由主智能体决定用不用。
		return fmt.Sprintf(subAgentSystemPrompt, strings.Join(parts, "、"))
	}
	guide := ""
	if r.h.opts.SubAgents {
		guide = agentGuide
	}
	return appendSkillsIndex(fmt.Sprintf(defaultSystemPrompt, strings.Join(parts, "、"), guide), r.h.cfg.Skills)
}

// skillsIndexHeader 是技能索引段的抬头。索引进系统提示词（渐进披露 Level 0），
// 正文（Level 1）由模型用 skill_read 按需读取——不相关的技能不占上下文。
const skillsIndexHeader = `
## 可复用技能
下面是这个任务可能用得上的技能（名字：一句话说明）。判断某条和当前任务相关时，用 skill_read 工具读它的完整内容（步骤、陷阱、验证方法）再照着做；和任务无关的不要读。

`

// appendSkillsIndex 把技能索引拼在系统提示词后面。没有技能时原样返回。
func appendSkillsIndex(prompt string, skills []tools.Skill) string {
	if len(skills) == 0 {
		return prompt
	}
	var b strings.Builder
	b.WriteString(prompt)
	b.WriteString(skillsIndexHeader)
	for _, sk := range skills {
		fmt.Fprintf(&b, "- %s：%s\n", sk.Name, sk.Description)
	}
	return b.String()
}

// tagAgent 给子智能体产生的事件标上来源：payload 里多出 agent（标识）和 agent_name（名字）两个字段。
// 同一种事件对主智能体和子智能体结构相同，所以不逐个类型改，统一在序列化后的内容里加。
func tagAgent(payload any, id, name string) any {
	raw, err := json.Marshal(payload)
	if err != nil {
		return payload
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return payload
	}
	m["agent"], _ = json.Marshal(id)
	m["agent_name"], _ = json.Marshal(name)
	raw, err = json.Marshal(m)
	if err != nil {
		return payload
	}
	return raw
}
