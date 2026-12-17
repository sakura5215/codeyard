// Package loop 是 harness 的主循环。
//
// 一轮做这些事：检查是否该停下 → 把用户中途发来的消息交给模型 → 检查是否需要压缩上下文 →
// 确认额度够用 → 请求模型 → 执行模型要求的工具调用 → 把结果记进日志。模型不再要求调用工具时，任务结束。
//
// 请求模型有两种失败不用结束任务：回复因为达到输出长度上限被截断时，它要求的工具调用不执行，
// 模型被要求重新发起；对话放不进模型的上下文窗口时，先压缩对话，再把这一轮的请求重试一次。
//
// 用户在任务还在进行时发来的消息不会丢：它们先放在会话的消息队列里（Inbox），每一轮请求模型之前
// 被取出来加进对话。正在进行的这一轮不被打断，模型在下一次请求时看到它们。
// 发到消息队列、worker 从队列里取出消息，这两步不在同一个事务里：进程如果在两步之间崩溃，任务会从断点重新运行，
// 这条消息会被重复读到，靠会话日志里的消息标识认出它已经交给过模型，不会重复加进对话。
//
// 进入主循环有三个入口：Start 从头开始一个新任务；Resume 在任务被打断之后从断点继续；
// Continue 在同一个会话里运行用户接着上一次的结果新提的要求。三个入口写的是同一份会话日志。
//
// 会话日志逐条落盘：模型的回复在执行工具之前写入，每个工具的结果在它一结束就写入，
// 每次运行结束时写一条结束记录。进程在任何时刻崩溃，重启后都从日志里最后一个
// 已知的事实接着做，不需要重做这一轮里已经完成的部分。
//
// 主循环只依赖模型接口、工具注册表、事件输出口和会话日志，不认识 Kafka 和数据库。
package loop

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/sakura5215/codeyard/internal/events"
	"github.com/sakura5215/codeyard/internal/harness/history"
	"github.com/sakura5215/codeyard/internal/harness/policy"
	"github.com/sakura5215/codeyard/internal/harness/sandbox"
	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/harness/tools"
	"github.com/sakura5215/codeyard/internal/llm"
)

// Version 是 harness 的版本号，写进每个任务的会话日志，用来比较不同版本的效果。
const Version = "0.2.0"

// Status 是一次运行的结束方式。
type Status string

const (
	// StatusCompleted 表示模型给出了最终回答。
	StatusCompleted Status = "completed"
	// StatusFailed 表示运行因错误中断。
	StatusFailed Status = "failed"
	// StatusCancelled 表示任务被取消。
	StatusCancelled Status = "cancelled"
	// StatusMaxTurns 表示轮数达到上限。
	StatusMaxTurns Status = "max_turns"
	// StatusTimeout 表示运行时间达到上限。
	StatusTimeout Status = "timeout"
	// StatusQuotaExhausted 表示租户的额度不够发起下一次模型请求，任务停下。
	StatusQuotaExhausted Status = "quota_exhausted"
)

// Stopped 表示这次运行是平台按规则主动停下的，不是哪里出了错：额度不够发起下一次请求、
// 轮数或运行时间到了上限。停下之前的进度都保留着，用户可以接着继续。
func (s Status) Stopped() bool {
	return s == StatusQuotaExhausted || s == StatusMaxTurns || s == StatusTimeout
}

// StopReason 是任务中途停下时写给用户看的一句话说明。只对 Stopped 为真的状态有意义。
func (s Status) StopReason() string {
	switch s {
	case StatusMaxTurns:
		return "轮数达到了上限，任务还没有得出最终结果"
	case StatusTimeout:
		return "运行时间达到了上限，任务被停下"
	case StatusQuotaExhausted:
		return "额度不够发起下一次模型请求，任务停下"
	}
	return string(s)
}

// Config 是主循环的参数。
type Config struct {
	Model string
	// MaxTurns 是一个任务最多的轮数，0 表示 80。
	MaxTurns int
	// MaxRuntime 是一次运行的最长时间，0 表示 60 分钟。
	MaxRuntime time.Duration
	// ContextWindow 是模型的上下文窗口大小，用来推算何时压缩，0 表示 32000。
	ContextWindow int
	// MaxOutputTokens 是预估一次模型请求的花费时假定的最大输出 token 数，0 表示 4096。
	// 它只用于额度检查，不限制模型实际的输出长度。
	MaxOutputTokens int
	// Toolset 是任务可用的工具集，为空时使用 coder。
	Toolset string
	// SystemPrompt 为空时使用默认的系统提示词。
	SystemPrompt string
	// Skills 是注入这次运行的可复用技能（RSI 记忆+技能层，可为空）。
	// 索引（名字+一句话说明）进系统提示词，正文由模型经 skill_read 工具按需读取（渐进披露）。
	Skills []tools.Skill
	Temperature float64
	// MaxToolOutput
	MaxToolOutput int
	// MaxToolCallsPerTurn 是模型一条回复里最多保留并执行多少个工具调用（取前几个），0 表示 16。
	// 超出的调用不执行，也不留在对话里，见 trimToolCalls。
	MaxToolCallsPerTurn int
	// MaxConcurrentAgents 是一个任务里同时运行的子智能体数量上限，0 表示 4。
	MaxConcurrentAgents int
	// MaxAgentTurns 是每个子智能体做一次任务最多的轮数，0 表示 30。
	MaxAgentTurns int
	// AgentRuntime 是每个子智能体做一次任务的最长时间，0 表示 15 分钟。
	AgentRuntime time.Duration
	// DisableCompaction 关闭上下文压缩：按期压缩不再触发，超窗后的补救压缩也不做（超窗即失败）。
	// 评测用（对比压缩开与关的效果），正常运行不要设置。
	DisableCompaction bool
}

func (c Config) withDefaults() Config {
	if c.MaxTurns <= 0 {
		c.MaxTurns = 80
	}
	if c.MaxRuntime <= 0 {
		c.MaxRuntime = time.Hour
	}
	if c.ContextWindow <= 0 {
		c.ContextWindow = 32000
	}
	if c.MaxOutputTokens <= 0 {
		c.MaxOutputTokens = 4096
	}
	if c.Toolset == "" {
		c.Toolset = tools.ToolsetCoder
	}
	return c
}

// maxToolCallsPerTurn 返回模型一条回复里最多保留并执行多少个工具调用。
func (c Config) maxToolCallsPerTurn() int {
	if c.MaxToolCallsPerTurn <= 0 {
		return 16
	}
	return c.MaxToolCallsPerTurn
}

// maxConcurrentAgents 返回同时运行的子智能体数量上限。
func (c Config) maxConcurrentAgents() int {
	if c.MaxConcurrentAgents <= 0 {
		return 4
	}
	return c.MaxConcurrentAgents
}

// maxAgentsTotal 是一个任务里最多一共派出多少个子智能体：同时运行上限的 4 倍。关闭掉的也计入。
func (c Config) maxAgentsTotal() int { return c.maxConcurrentAgents() * 4 }

// agentMaxTurns 返回每个子智能体做一次任务的轮数上限。
func (c Config) agentMaxTurns() int {
	if c.MaxAgentTurns <= 0 {
		return 30
	}
	return c.MaxAgentTurns
}

// agentRuntime 返回每个子智能体做一次任务的时间上限。
func (c Config) agentRuntime() time.Duration {
	if c.AgentRuntime <= 0 {
		return 15 * time.Minute
	}
	return c.AgentRuntime
}

// Control 让外部在每一轮开始前告诉主循环任务是否已被取消。
// worker 用它查任务台账里的取消标记。
type Control interface {
	Cancelled(ctx context.Context) (bool, error)
}

// ControlFunc 把函数适配成 Control。
type ControlFunc func(ctx context.Context) (bool, error)

// Cancelled 实现 Control。
func (f ControlFunc) Cancelled(ctx context.Context) (bool, error) { return f(ctx) }

// RequestKind 说明一次模型请求的用途。
type RequestKind string

const (
	// RequestModel 是主循环里请求模型继续任务。
	RequestModel RequestKind = "model"
	// RequestCompaction 是请求模型把较早的对话写成摘要。
	RequestCompaction RequestKind = "compaction"
)

// Estimate 是一次模型请求开始前对它规模的预估。
type Estimate struct {
	Kind RequestKind
	// PromptTokens 是按对话内容、系统提示词和工具定义估算的输入 token 数。
	PromptTokens int
	// OutputTokens 是假定的最大输出 token 数（Config.MaxOutputTokens）。
	OutputTokens int
}

// ErrQuotaExhausted 表示租户的剩余额度不够发起这次模型请求。
var ErrQuotaExhausted = errors.New("loop: 额度用尽")

// Budget 在每次请求模型之前检查租户的额度够不够这次请求。
//
// 模型的 token 数在请求结束前是未知的，所以主循环只能给出预估；把预估折算成花费、
// 和剩余额度比较，由实现方完成。返回包装了 ErrQuotaExhausted 的错误时，
// 这次请求不再发出，任务以 StatusQuotaExhausted 结束；返回其他错误时任务以失败结束。
type Budget interface {
	Check(ctx context.Context, est Estimate) error
}

// BudgetFunc 把函数适配成 Budget。
type BudgetFunc func(ctx context.Context, est Estimate) error

// Check 实现 Budget。
func (f BudgetFunc) Check(ctx context.Context, est Estimate) error { return f(ctx, est) }

// UserMessage 是用户在任务进行期间发来的一条消息。
type UserMessage struct {
	ID      string
	Content string
}

// Inbox 是会话的消息队列：用户在任务还在进行时发来的消息先放在这里，不丢失。
//
// 主循环在每一轮请求模型之前查看队列，把还没交给模型的消息取出来写进会话日志，
// 写完之后才调用 Delivered 确认。先写日志、后确认的顺序保证了：进程在两步之间崩溃时，
// 消息会被再次读到，主循环从日志里的标识认出它已经写过，不会重复交给模型；
// 反过来先确认再写日志，崩溃后这条消息就丢了。
type Inbox interface {
	// Pending 返回还没有交给模型的消息，按发来的先后排列。
	Pending(ctx context.Context) ([]UserMessage, error)
	// Delivered 确认这些消息已经写进会话日志。
	Delivered(ctx context.Context, ids []string) error
}

// InboxFunc 把两个函数适配成 Inbox。
type InboxFunc struct {
	PendingFn   func(ctx context.Context) ([]UserMessage, error)
	DeliveredFn func(ctx context.Context, ids []string) error
}

// Pending 实现 Inbox。
func (f InboxFunc) Pending(ctx context.Context) ([]UserMessage, error) { return f.PendingFn(ctx) }

// Delivered 实现 Inbox。
func (f InboxFunc) Delivered(ctx context.Context, ids []string) error { return f.DeliveredFn(ctx, ids) }

// Options 是创建主循环时的依赖。
type Options struct {
	// Decider 是审批链，为 nil 时使用默认审批链。
	Decider policy.Decider
	// Control 用于取消任务，为 nil 时只能靠上下文取消。
	Control Control
	// Budget 用于在每次请求模型之前检查额度，为 nil 时不检查。
	Budget Budget
	// Inbox 是会话的消息队列，为 nil 时任务进行期间不接收用户的消息。
	Inbox Inbox
	// OnUsage 在每轮请求结束后收到该轮的 token 用量。
	OnUsage func(ctx context.Context, turn int, usage llm.Usage)
	// OnAgentUsage 和 OnUsage 相同，只是它收到的是子智能体的请求用量；id 和 name 是子智能体的标识和名字。
	// OnUsage 只收主智能体的请求，两者不会对同一次请求重复调用。
	OnAgentUsage func(ctx context.Context, id, name string, turn int, usage llm.Usage)
	// SubAgents 为 true 时主智能体可以派出子智能体（见 agents.go）。
	SubAgents bool
	// WorkspaceReset 为 true 时，Resume 会在对话里追加一条说明：工作区是重新检出的，
	// 上次运行对文件做的修改已经不在了。worker 在恢复任务、但找不到原来的工作区时设置它。
	WorkspaceReset bool
	Logger         *slog.Logger
}

// Harness 运行编码任务。
type Harness struct {
	cfg  Config
	llm  llm.Provider
	reg  *tools.Registry
	sink events.Sink
	opts Options
	hist history.Config
}

// New 创建主循环。
func New(cfg Config, provider llm.Provider, reg *tools.Registry, sink events.Sink, opts Options) *Harness {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Decider == nil {
		opts.Decider = policy.DefaultDecider()
	}
	cfg = cfg.withDefaults()
	return &Harness{
		cfg:  cfg,
		llm:  provider,
		reg:  reg,
		sink: sink,
		opts: opts,
		hist: history.DefaultConfig(cfg.ContextWindow),
	}
}

// RunResult 是一次运行的结果。
type RunResult struct {
	Status Status
	// Output 是模型的最终回答。
	Output string
	// Turns 是本次调用里运行的轮数。
	Turns int
	// Usage 是这次运行的用量：对恢复运行（Resume）来说是这个任务到现在为止的累计用量，
	// 对接着上一次的结果继续（Continue）来说是本次新任务自己的用量，不含同一会话里之前的任务。
	Usage llm.Usage
	// Err 在 StatusFailed 时说明失败原因。
	Err error
	// Resumed 为 true 时表示这次调用没有请求模型：日志显示任务在上次崩溃前已经完成。
	Resumed bool
}

// Start 从头运行一个任务。任务已经开始过时返回错误，此时应使用 Resume。
func (h *Harness) Start(ctx context.Context, taskID string, sess *session.Log, ws sandbox.Workspace, start session.StartPayload) (RunResult, error) {
	if ctx.Err() != nil {
		return RunResult{Status: StatusCancelled}, nil
	}
	entries, err := sess.Entries()
	if err != nil {
		return RunResult{}, err
	}
	if len(entries) > 0 {
		return RunResult{}, fmt.Errorf("loop: 任务 %s 已经开始过，请从断点恢复", taskID)
	}
	r := h.newRun(taskID, sess)
	// 开始记录里记下这次运行的条件：代码版本、上下文窗口、harness 版本。
	// 之后比较 token 效率和任务质量时，靠它们区分不同条件下的结果。
	start.ContextWindow = h.cfg.ContextWindow
	if start.HarnessVersion == "" {
		start.HarnessVersion = Version
	}
	if start.HeadCommit == "" {
		commit, err := ws.HeadCommit(ctx)
		if err != nil {
			h.opts.Logger.WarnContext(ctx, "读取代码版本失败，开始记录里不记它", "task", taskID, "err", err)
		}
		start.HeadCommit = commit
	}
	if start.Toolset != "" {
		r.toolset = start.Toolset
	}
	start.TaskID = taskID
	if _, err := sess.Append(ctx, session.KindStart, start); err != nil {
		return RunResult{}, fmt.Errorf("loop: 写入会话日志: %w", err)
	}
	if _, err := sess.Append(ctx, session.KindUserMessage, session.UserMessagePayload{Content: start.Instruction}); err != nil {
		return RunResult{}, fmt.Errorf("loop: 写入会话日志: %w", err)
	}
	r.hist.Replace([]llm.Message{{Role: llm.RoleUser, Content: start.Instruction}})
	return r.loop(ctx, ws)
}

// Resume 从会话日志恢复任务并继续运行。
//
// 日志显示任务在上次崩溃前已经完成时（有成功的结束记录，或者最后一条消息是模型的最终回答），
// 直接返回那个结果并补上结束记录，不再请求模型。
//
// 上次运行到一半的工具调用没有留下结果。恢复时给它们补上一条"结果未知"的记录，
// 让模型先核实当前状态再继续，而不是以为它们已经成功。
func (h *Harness) Resume(ctx context.Context, taskID string, sess *session.Log, ws sandbox.Workspace) (RunResult, error) {
	if ctx.Err() != nil {
		return RunResult{Status: StatusCancelled}, nil
	}
	entries, err := sess.Entries()
	if err != nil {
		return RunResult{}, err
	}
	if len(entries) == 0 {
		return RunResult{}, fmt.Errorf("loop: 任务 %s 还没有开始，无法恢复", taskID)
	}
	state, err := session.Replay(entries)
	if err != nil {
		return RunResult{}, err
	}
	if state.Start == nil {
		return RunResult{}, fmt.Errorf("loop: 任务 %s 的日志缺少开始记录", taskID)
	}
	r := h.newRun(taskID, sess)
	r.turns = state.Turns
	r.usage = state.Usage
	if state.Start.Toolset != "" {
		r.toolset = state.Start.Toolset
	}
	r.hist.Replace(state.Messages)
	// 上次运行里子智能体用掉的用量接着计入这个会话的累计用量。
	r.seedSub(ctx, entries)
	// 上次运行已经交给过模型的中途消息记在这里：队列里如果还有没确认的，恢复时不再重复交给模型。
	r.delivered = state.MessageIDs
	if state.Completed() {
		// 任务在上次崩溃前已经完成，不再请求模型，只补上结束记录。
		last := state.Messages[len(state.Messages)-1]
		r.appendEnd(ctx, StatusCompleted, last.Content, nil)
		return RunResult{Status: StatusCompleted, Output: last.Content, Turns: r.turns, Usage: r.usage, Resumed: true}, nil
	}
	if err := r.settleTail(ctx, ws, state, false); err != nil {
		return r.finish(ctx, StatusFailed, "", err), nil
	}
	return r.loop(ctx, ws)
}

// Continue 在一个已有的会话里运行一个新的任务：把用户这次提的要求告诉模型，模型接着上一次的结果继续做。
//
// 用户在任务结束之后（做完了，或者因为额度用尽、超时、被取消等原因停下）再提要求时走这里。
// 会话日志里之前的对话全部保留，工作区里的文件也还在，模型看到的是完整的经过，不会从头再来。
//
// 上一次运行不是正常完成时，先告诉模型上一次在哪里停下、为什么停下：
// 从对话记录看，模型上次说完的话或者刚做完的工具之后，确实什么都没有再发生。
func (h *Harness) Continue(ctx context.Context, taskID string, sess *session.Log, ws sandbox.Workspace, start session.StartPayload) (RunResult, error) {
	if ctx.Err() != nil {
		return RunResult{Status: StatusCancelled}, nil
	}
	entries, err := sess.Entries()
	if err != nil {
		return RunResult{}, err
	}
	if len(entries) == 0 {
		return RunResult{}, fmt.Errorf("loop: 会话还没有任何记录，任务 %s 应从头开始", taskID)
	}
	state, err := session.Replay(entries)
	if err != nil {
		return RunResult{}, err
	}
	if state.Start == nil {
		return RunResult{}, fmt.Errorf("loop: 任务 %s 所在会话的日志缺少开始记录", taskID)
	}
	r := h.newRun(taskID, sess)
	// 这次运行自己的用量从零开始计（任务表和账本按任务记账）；会话日志里的累计用量接着之前的算。
	r.prior = state.Usage
	if state.Start.Toolset != "" {
		r.toolset = state.Start.Toolset
	}
	r.hist.Replace(state.Messages)
	r.seedSub(ctx, entries)
	r.delivered = state.MessageIDs

	start.ContextWindow = h.cfg.ContextWindow
	if start.HarnessVersion == "" {
		start.HarnessVersion = Version
	}
	if start.HeadCommit == "" {
		if commit, err := ws.HeadCommit(ctx); err != nil {
			h.opts.Logger.WarnContext(ctx, "读取代码版本失败，开始记录里不记它", "task", taskID, "err", err)
		} else {
			start.HeadCommit = commit
		}
	}
	start.TaskID = taskID
	if _, err := sess.Append(ctx, session.KindStart, start); err != nil {
		return RunResult{}, fmt.Errorf("loop: 写入会话日志: %w", err)
	}
	if err := r.settleTail(ctx, ws, state, true); err != nil {
		return r.finish(ctx, StatusFailed, "", err), nil
	}
	if _, err := sess.Append(ctx, session.KindUserMessage, session.UserMessagePayload{Content: start.Instruction}); err != nil {
		return RunResult{}, fmt.Errorf("loop: 写入会话日志: %w", err)
	}
	r.hist.Append(llm.Message{Role: llm.RoleUser, Content: start.Instruction})
	return r.loop(ctx, ws)
}

// settleTail 处理上一次运行留下的收尾，让模型对"现在是什么状态"有准确的认识：
//   - 上次运行到一半、没有留下结果的工具调用，补上一条"结果未知"的记录；
//   - 工作区是重新检出的（原来的文件不在了），说明之前的修改没有保留；
//   - explainStop 为 true 时（用户接着上一次的结果继续），上一次不是正常完成的话，说明它为什么停下；
//   - 上次运行记下了开始、却没来得及把用户这次的要求交给模型，把要求补上。
func (r *run) settleTail(ctx context.Context, ws sandbox.Workspace, state session.State, explainStop bool) error {
	for _, c := range state.Pending {
		if err := r.fillInterrupted(ctx, c); err != nil {
			return err
		}
	}
	notice := session.NoticePayload{}
	switch {
	case r.h.opts.WorkspaceReset:
		notice.Text = workspaceResetNote
	case explainStop:
		notice.Text = stopNotice(state.Ended)
	}
	if notice.Text != "" {
		if err := r.appendNotice(ctx, notice.Text); err != nil {
			return err
		}
	}
	// 只有带任务标识的开始记录才能确定是这个任务的；旧日志不补，按原来的方式处理。
	if state.Start != nil && state.Start.TaskID == r.taskID && !state.InstructionDelivered && state.Start.Instruction != "" {
		msg := llm.Message{Role: llm.RoleUser, Content: state.Start.Instruction}
		if _, err := r.sess.Append(ctx, session.KindUserMessage, session.UserMessagePayload{Content: msg.Content}); err != nil {
			return fmt.Errorf("写入用户要求: %w", err)
		}
		r.hist.Append(msg)
	}
	return nil
}

// workspaceResetNote 是恢复运行、但工作区被重新检出时告诉模型的话。
const workspaceResetNote = "系统提示：上次运行中断后，工作区被重新检出，之前对文件的修改和命令产生的文件都没有保留。" +
	"上面的对话记录里提到的修改现在并不存在。请先重新查看相关文件的当前内容，再决定哪些工作需要重做。"

// stopNotice 是用户接着上一次的结果继续时，告诉模型上一次为什么停下。上一次正常完成时返回空串。
func stopNotice(end *session.RunEndPayload) string {
	if end == nil || end.Status == string(StatusCompleted) {
		return ""
	}
	reason := end.Err
	if reason == "" {
		reason = map[string]string{
			string(StatusCancelled):      "任务被取消",
			string(StatusMaxTurns):       "轮数达到上限",
			string(StatusTimeout):        "运行时间达到上限",
			string(StatusQuotaExhausted): "额度用尽",
		}[end.Status]
		if reason == "" {
			reason = end.Status
		}
	}
	return "[系统提示：上一次运行在此时停止，原因：" + reason + "。此后没有再执行任何操作。]"
}
