// Package session 是任务会话的事件日志，也是断点恢复的唯一依据。
//
// 任务里除了主智能体，还可能有它派出的子智能体（见 loop 包）。子智能体的记录也写进同一份日志，
// 每条记录用 Agent 字段标明属于哪个子智能体；主智能体的记录 Agent 为空。
// 重放时按这个字段把各自的对话分开。
//
// 日志只追加：任务里的每一步（用户指令、模型回复、工具结果、上下文压缩、运行结束）都按顺序记一条。
// 进程重启后，从日志重放出对话内容，任务从断点继续。
//
// 两条规则：
//   - 进入模型上下文的内容必须已经写进日志。这样重启后重放出来的内容，
//     一定和模型上次看到的一致。
//   - 每条记录产生后立即保存，不等这一轮结束。进程在任何时刻崩溃，
//     已经发生的事都已经在日志里，重启后最多重做正在做的那一步。
//
// 日志由 Store 保存。平台把它存进数据库：接入层有多个副本、执行器有多台，
// 它们都要能读到同一个会话，数据库是它们共用的地方。
//
// 除了恢复任务，日志还记录了每一轮的 token 用量、上下文大小和工具结果的规模，
// 用来事后衡量一个任务的质量和 token 效率（见 Analyze）。
package session

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/sakura5215/codeyard/internal/llm"
)

// Kind 是日志条目的种类。
type Kind string

const (
	// KindStart 记录任务开始时的信息。
	KindStart Kind = "start"
	// KindUserMessage 是用户发来的消息，任务的指令是第一条。
	KindUserMessage Kind = "user_message"
	// KindNotice 是系统写给模型的说明，不是用户说的话。比如上一次运行为什么停下、工作区被重新检出过。
	// 它和用户消息一样进入模型的上下文，但在对话记录里单独标出来，不冒充用户。
	KindNotice Kind = "notice"
	// KindAssistantMessage 是模型的一次回复，可能包含工具调用。
	KindAssistantMessage Kind = "assistant_message"
	// KindToolResult 是一次工具执行的结果。
	KindToolResult Kind = "tool_result"
	// KindCompaction 表示此前的全部对话被一段摘要替换。
	KindCompaction Kind = "compaction"
	// KindRunEnd 是一次运行结束时的记录：任务完成、失败、被取消等。
	// 运行过几次，日志里就有几条这样的记录，只有排在日志末尾的那条有效。
	KindRunEnd Kind = "run_end"

	// KindAgentStart 是一个子智能体被派出时的记录，写在子智能体自己的记录里：它的名字和主智能体交给它的第一个任务。
	KindAgentStart Kind = "agent_start"
	// KindAgentInput 是主智能体发给子智能体的一句话，写在子智能体自己的记录里：给它正在做的任务补充要求，
	// 或者在它做完之后交给它一个新的任务。
	KindAgentInput Kind = "agent_input"
	// KindAgentReport 是子智能体的一次结果交到主智能体手里的记录，写在主智能体的记录里。
	// 主智能体每收到一个结果记一条；进程重启之后靠它认出哪些结果已经交给过主智能体。
	KindAgentReport Kind = "agent_report"
)

// Entry 是日志里的一条记录。
type Entry struct {
	// Seq 从 1 开始递增。
	Seq     uint64          `json:"seq"`
	At      time.Time       `json:"at"`
	Kind    Kind            `json:"kind"`
	Payload json.RawMessage `json:"payload"`
	// Agent 是这条记录所属的子智能体的标识；主智能体的记录为空。
	Agent string `json:"agent,omitempty"`
}

// StartPayload 是一次运行开始时记录的信息。会话里的每个任务开始运行时记一条。
type StartPayload struct {
	// TaskID 是这次运行对应的任务。同一个会话里先后有多个任务时，靠它分辨每个任务从哪一条开始。
	TaskID      string `json:"task_id,omitempty"`
	Instruction string `json:"instruction"`
	Model       string `json:"model"`
	Toolset     string `json:"toolset"`
	RepoURL     string `json:"repo_url,omitempty"`
	BaseBranch  string `json:"base_branch,omitempty"`
	// HeadCommit 是任务开始时工作区的代码版本，用来确定这个任务是基于哪一版代码做的。
	HeadCommit string `json:"head_commit,omitempty"`
	// ContextWindow 是运行时假定的模型上下文窗口大小，超过一半时会压缩对话。
	ContextWindow int `json:"context_window,omitempty"`
	// HarnessVersion 是产生这条日志的 harness 版本。比较不同版本的效果时靠它区分。
	HarnessVersion string `json:"harness_version,omitempty"`
}

// UserMessagePayload 是一条用户消息：任务的指令，或者用户在任务进行期间补充的要求。
type UserMessagePayload struct {
	Content string `json:"content"`
	// MessageID 是中途补充的消息在会话消息队列里的标识。任务的指令没有标识。
	//
	// 主循环先把消息写进日志，再回队列确认。如果进程恰好在这两步之间崩溃，恢复时主循环
	// 会再次读到这条还没确认的消息；靠日志里的标识认出它已经写过，就不会重复交给模型。
	MessageID string `json:"message_id,omitempty"`
}

// NoticePayload 是一条系统说明。
type NoticePayload struct {
	Text string `json:"text"`
}

// AssistantMessagePayload 是模型的一次回复。
type AssistantMessagePayload struct {
	Message llm.Message `json:"message"`
	// Turn 是这次回复属于第几轮。
	Turn int `json:"turn"`
	// Usage 是这次请求的 token 用量。其中 PromptTokens 就是这一次实际发给模型的上下文大小。
	Usage *llm.Usage `json:"usage,omitempty"`
	// Total 是到这一轮为止的累计用量，包括压缩对话时用掉的 token。
	Total llm.Usage `json:"total"`
	// Took 是这次请求从发出到读完回复的耗时。
	Took time.Duration `json:"took"`
	// ContextWindow 是运行时假定的上下文窗口大小。
	ContextWindow int `json:"context_window,omitempty"`
	// Truncated 表示这次回复因为达到输出长度上限而被截断，内容不完整。
	// 此时回复里的工具调用都没有执行，紧跟着的工具结果是"没有执行"的说明。
	Truncated bool `json:"truncated,omitempty"`
}

// ToolResultPayload 是一次工具执行的结果。
type ToolResultPayload struct {
	CallID string `json:"call_id"`
	Name   string `json:"name"`
	Output string `json:"output"`
	// Err 是错误信息，工具正常结束时为空。
	Err string `json:"error,omitempty"`
	// Denied 表示这次调用被审批链拒绝。
	Denied bool `json:"denied,omitempty"`
	// Skipped 表示这次调用没有执行：模型的回复被截断，调用参数不完整。
	Skipped bool `json:"skipped,omitempty"`
	// Interrupted 表示这次调用因为进程重启而没有拿到真实结果。
	Interrupted bool `json:"interrupted,omitempty"`
	// Turn 是这次调用属于第几轮。
	Turn int `json:"turn,omitempty"`
	// Took 是工具实际执行的时间，被拒绝时为 0。
	Took time.Duration `json:"took,omitempty"`
	// Tokens 是这条结果送进模型上下文时估算占用的 token 数。
	Tokens int `json:"tokens,omitempty"`
}

// CompactionPayload 记录一次上下文压缩。
type CompactionPayload struct {
	// Summary 是对此前全部对话的摘要。
	Summary string `json:"summary"`
	// DroppedMessages 是被摘要替换掉的消息数量。
	DroppedMessages int `json:"dropped_messages"`
	BeforeTokens    int `json:"before_tokens"`
	AfterTokens     int `json:"after_tokens"`
	// Turn 是这次压缩发生在第几轮开始之前。
	Turn int `json:"turn,omitempty"`
	// Cost 是生成这段摘要用掉的 token，计算压缩是否划算时要减掉它。
	Cost llm.Usage `json:"cost"`
}

// RunEndPayload 是一次运行结束时记录的信息。
type RunEndPayload struct {
	// Status 是结束方式，取值与主循环的 Status 一致。
	Status string `json:"status"`
	Turns  int    `json:"turns"`
	// Output 是模型的最终回答，只有成功结束时才有。
	Output string `json:"output,omitempty"`
	// Usage 是到这次运行结束为止的累计用量。
	Usage llm.Usage `json:"total_usage"`
	// Err 在失败时说明原因。
	Err string `json:"error,omitempty"`
	// Took 是这次运行从开始到结束的耗时。恢复运行时只算恢复之后的这一段。
	Took time.Duration `json:"took"`
}

// AgentStartPayload 是子智能体被派出时的信息，是它记录里的第一条。
type AgentStartPayload struct {
	// ID 是子智能体的标识，在同一份日志里唯一。
	ID   string `json:"id"`
	Name string `json:"name"`
	// Task 是主智能体交给它的第一个任务。
	Task string `json:"task"`
}

// AgentInputPayload 是主智能体发给子智能体的一句话。
type AgentInputPayload struct {
	Text string `json:"text"`
	// FollowUp 为 true 表示这是在子智能体做完上一个任务之后交给它的新任务；
	// 为 false 表示是给它正在做的任务的补充要求。
	FollowUp bool `json:"follow_up,omitempty"`
}

// AgentReportPayload 是子智能体的一次结果交到主智能体手里时的信息。
type AgentReportPayload struct {
	AgentID string `json:"agent_id"`
	Name    string `json:"name"`
	// Assignment 是这个结果对应第几个交给它的任务，从 1 开始。
	Assignment int `json:"assignment"`
	// Status 是子智能体这一次的结束方式，取值与主循环的 Status 相同，另外还有 interrupted（结果未知）。
	// 它只在交给主智能体的文字里出现 running（等待到时间了、子智能体还在做），不写进日志。
	Status string `json:"status"`
	// Text 是子智能体的最终回答，出错或中途中断时可能为空。
	Text string `json:"text,omitempty"`
	// Err 在出错或停下时说明原因。
	Err string `json:"error,omitempty"`
	// ViaWait 为 true 表示主智能体是在"等待"工具里直接拿到这个结果的（内容在工具结果里），
	// 对话里不再另加一条消息。
	ViaWait bool `json:"via_wait,omitempty"`
	// Overlap 列出这个子智能体改过、同时别的智能体（主智能体或另一个子智能体）也改过的文件。
	Overlap []string `json:"overlap,omitempty"`
	// RanCommands 为 true 表示这个子智能体运行过命令，命令改了哪些文件无法追踪。
	RanCommands bool `json:"ran_commands,omitempty"`
	// Interrupted 为 true 表示结果未知：执行器在子智能体运行时中断，恢复后它已经不在运行。
	Interrupted bool `json:"interrupted,omitempty"`
}

// Store 保存会话日志的记录。一个 Store 对应一个会话。
type Store interface {
	// Append 写入一条记录。返回时这条记录已经可靠地保存，进程崩溃也不会丢失。
	Append(ctx context.Context, e Entry) error
	// Entries 返回这个会话的全部记录，按序号排列。还没有记录时返回空列表。
	Entries(ctx context.Context) ([]Entry, error)
}

// Log 是一个会话的日志。一个会话里可以先后有多个任务（用户接着上一次的结果继续提要求），
// 它们的记录按顺序写进同一份日志。
//
// 记录由 Store 保存（数据库，或者测试用的内存实现）。日志打开时把已有的记录读进内存，
// 之后每写入一条也同时留在内存里，所以读取记录不再访问 Store。
type Log struct {
	mu      sync.Mutex
	store   Store
	entries []Entry
	// next 是最后一条记录的序号，下一条是 next+1。
	next   uint64
	closed bool
}

// Open 打开一个会话的日志，读出已有的记录。还没有记录时是一个空的日志。
func Open(ctx context.Context, store Store) (*Log, error) {
	entries, err := store.Entries(ctx)
	if err != nil {
		return nil, fmt.Errorf("session: 读取会话日志: %w", err)
	}
	var next uint64
	if len(entries) > 0 {
		next = entries[len(entries)-1].Seq
	}
	return &Log{store: store, entries: entries, next: next}, nil
}

// Append 追加一条主智能体的记录。它把记录可靠地保存之后才返回，所以返回时这条记录已经不会因为进程崩溃而丢失。
func (l *Log) Append(ctx context.Context, kind Kind, payload any) (Entry, error) {
	return l.AppendAs(ctx, "", kind, payload)
}

// AppendAs 追加一条属于某个子智能体的记录（agent 是它的标识）。主循环和子智能体可能同时写日志，
// 序号在锁内分配，每条记录的序号仍然严格递增。
func (l *Log) AppendAs(ctx context.Context, agent string, kind Kind, payload any) (Entry, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return Entry{}, fmt.Errorf("session: 序列化 %s 记录: %w", kind, err)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return Entry{}, fmt.Errorf("session: 日志已关闭")
	}
	if err := ctx.Err(); err != nil {
		return Entry{}, err
	}
	e := Entry{Seq: l.next + 1, At: time.Now(), Kind: kind, Payload: raw, Agent: agent}
	if err := l.store.Append(ctx, e); err != nil {
		return Entry{}, fmt.Errorf("session: 写入 %s 记录: %w", kind, err)
	}
	l.entries = append(l.entries, e)
	l.next = e.Seq
	return e, nil
}

// Entries 返回日志里的全部记录。
func (l *Log) Entries() ([]Entry, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]Entry(nil), l.entries...), nil
}

// LastSeq 返回最后一条记录的序号，日志为空时返回 0。
func (l *Log) LastSeq() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.next
}

// Close 关闭日志，之后不能再写入。
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closed = true
	return nil
}
