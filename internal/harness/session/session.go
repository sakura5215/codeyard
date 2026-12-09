// Package session 是任务会话的事件日志，也是断点恢复的唯一依据。
//
// 日志只追加：任务里的每一步（用户指令、模型回复、工具结果、上下文压缩、运行结束）都按顺序记一行。
// 进程重启后，从日志重放出对话内容，任务从断点继续。
//
// 两条规则：
//   - 进入模型上下文的内容必须已经写进日志。这样重启后重放出来的内容，
//     一定和模型上次看到的一致。
//   - 每条记录产生后立即写入并刷到磁盘，不等这一轮结束。进程在任何时刻崩溃，
//     已经发生的事都已经在日志里，重启后最多重做正在做的那一步。
//
// 除了恢复任务，日志还记录了每一轮的 token 用量、上下文大小和工具结果的规模，
// 用来事后衡量一个任务的质量和 token 效率（见 Analyze）。
package session

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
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
)

// Entry 是日志里的一条记录。
type Entry struct {
	// Seq 从 1 开始递增。
	Seq     uint64          `json:"seq"`
	At      time.Time       `json:"at"`
	Kind    Kind            `json:"kind"`
	Payload json.RawMessage `json:"payload"`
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

// Log 是一个会话的日志，存放在一个文件里，每行一条 JSON。
// 一个会话里可以先后有多个任务（用户接着上一次的结果继续提要求），它们都写进同一份日志。
type Log struct {
	mu     sync.Mutex
	path   string
	file   *os.File
	next   uint64
	closed bool
}

// LogName 是日志文件名。
const LogName = "session.jsonl"

// Open 打开一个会话的日志，文件不存在时创建。
//
// 如果文件末尾有写了一半的行（进程在写入途中崩溃留下的），会把这部分去掉，
// 只保留完整的记录。
func Open(rootDir, taskID string) (*Log, error) {
	dir := filepath.Join(rootDir, taskID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("session: 创建目录: %w", err)
	}
	path := filepath.Join(dir, LogName)
	next, err := repair(path)
	if err != nil {
		return nil, err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("session: 打开 %s: %w", path, err)
	}
	return &Log{path: path, file: file, next: next}, nil
}

// repair 扫描已有的日志，返回下一个序号，并去掉末尾不完整的行。
func repair(path string) (uint64, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("session: 读取 %s: %w", path, err)
	}
	var next uint64
	valid := 0
	rest := data
	for len(rest) > 0 {
		nl := bytes.IndexByte(rest, '\n')
		if nl < 0 {
			break
		}
		var e Entry
		if err := json.Unmarshal(rest[:nl], &e); err != nil {
			break
		}
		if e.Seq > next {
			next = e.Seq
		}
		valid += nl + 1
		rest = rest[nl+1:]
	}
	if valid < len(data) {
		if err := os.WriteFile(path, data[:valid], 0o644); err != nil {
			return 0, fmt.Errorf("session: 去掉 %s 末尾不完整的记录: %w", path, err)
		}
	}
	return next, nil
}

// Path 返回日志文件路径。
func (l *Log) Path() string { return l.path }

// Append 追加一条记录。它把记录写入文件并刷到磁盘之后才返回，
// 所以返回时这条记录已经不会因为进程崩溃而丢失。
func (l *Log) Append(ctx context.Context, kind Kind, payload any) (Entry, error) {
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
	e := Entry{Seq: l.next + 1, At: time.Now(), Kind: kind, Payload: raw}
	line, err := json.Marshal(e)
	if err != nil {
		return Entry{}, fmt.Errorf("session: 序列化记录: %w", err)
	}
	offset, err := l.file.Seek(0, os.SEEK_END)
	if err != nil {
		return Entry{}, fmt.Errorf("session: 定位文件末尾: %w", err)
	}
	if _, err := l.file.Write(append(line, '\n')); err != nil {
		// 写了一部分就失败时尽量退回去；即使退不掉，下次打开时也会去掉不完整的行。
		_ = l.file.Truncate(offset)
		return Entry{}, fmt.Errorf("session: 写入记录: %w", err)
	}
	if err := l.file.Sync(); err != nil {
		return Entry{}, fmt.Errorf("session: 把记录刷到磁盘: %w", err)
	}
	l.next++
	return e, nil
}

// Entries 返回日志里的全部记录。
func (l *Log) Entries() ([]Entry, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	data, err := os.ReadFile(l.path)
	if err != nil {
		return nil, fmt.Errorf("session: 读取 %s: %w", l.path, err)
	}
	return parseEntries(data)
}

// parseEntries 把日志文件的内容解析成记录。
//
// 最后一行可能只写了一半：别的进程正在往日志里追加，读的时候恰好读到中间。
// 不完整的最后一行跳过不读，前面完整的记录照常返回。
func parseEntries(data []byte) ([]Entry, error) {
	var entries []Entry
	lines := bytes.Split(data, []byte("\n"))
	for i, line := range lines {
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var e Entry
		if err := json.Unmarshal(line, &e); err != nil {
			if i == len(lines)-1 {
				break
			}
			return nil, fmt.Errorf("session: 日志第 %d 条记录损坏: %w", len(entries)+1, err)
		}
		entries = append(entries, e)
	}
	return entries, nil
}

// LastSeq 返回最后一条记录的序号，日志为空时返回 0。
func (l *Log) LastSeq() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.next
}

// Close 关闭日志文件。
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	return l.file.Close()
}
