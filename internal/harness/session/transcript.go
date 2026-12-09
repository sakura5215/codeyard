package session

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/sakura5215/codeyard/internal/llm"
)

// 本文件把会话日志整理成给人看的对话记录：谁在什么时候说了什么、调用了什么工具、得到了什么结果。
// 调用方在用户接着上一次的结果继续提要求之前，先用它把之前的经过展示出来。

// 角色取值。
const (
	RoleUser      = "user"
	RoleAssistant = "assistant"
	RoleTool      = "tool"
	RoleNotice    = "notice"
	RoleSummary   = "summary"
)

// Message 是对话记录里的一条。
type Message struct {
	// Seq 是它在日志里的记录序号。
	Seq       uint64         `json:"seq"`
	At        time.Time      `json:"at"`
	Role      string         `json:"role"`
	Content   string         `json:"content"`
	ToolCalls []llm.ToolCall `json:"tool_calls,omitempty"`
	// ToolCallID 是工具结果对应的调用编号，Name 是工具名。
	ToolCallID string `json:"tool_call_id,omitempty"`
	Name       string `json:"name,omitempty"`
	// Interrupted 为 true 表示这次调用没有拿到真实结果，只是补上的"结果未知"。
	Interrupted bool `json:"interrupted,omitempty"`
	// Truncated 为 true 表示这条回复因为达到输出长度上限而被截断，内容不完整。
	Truncated bool `json:"truncated,omitempty"`
	// Skipped 为 true 表示这次调用没有执行：模型的回复被截断，调用参数不完整。
	Skipped bool `json:"skipped,omitempty"`
}

// Transcript 把日志记录整理成对话记录。运行结束的记录不在其中：每次运行怎么结束，
// 由任务表里的状态和失败原因说明。
func Transcript(entries []Entry) ([]Message, error) {
	var out []Message
	for _, e := range entries {
		m := Message{Seq: e.Seq, At: e.At}
		switch e.Kind {
		case KindUserMessage:
			var p UserMessagePayload
			if err := decode(e, &p); err != nil {
				return nil, err
			}
			m.Role, m.Content = RoleUser, p.Content
		case KindNotice:
			var p NoticePayload
			if err := decode(e, &p); err != nil {
				return nil, err
			}
			m.Role, m.Content = RoleNotice, p.Text
		case KindAssistantMessage:
			var p AssistantMessagePayload
			if err := decode(e, &p); err != nil {
				return nil, err
			}
			m.Role, m.Content, m.ToolCalls, m.Truncated = RoleAssistant, p.Message.Content, p.Message.ToolCalls, p.Truncated
		case KindToolResult:
			var p ToolResultPayload
			if err := decode(e, &p); err != nil {
				return nil, err
			}
			m.Role, m.Content, m.ToolCallID, m.Name, m.Interrupted, m.Skipped = RoleTool, p.Output, p.CallID, p.Name, p.Interrupted, p.Skipped
		case KindCompaction:
			var p CompactionPayload
			if err := decode(e, &p); err != nil {
				return nil, err
			}
			m.Role, m.Content = RoleSummary, CompactionMessage(p)
		default:
			continue
		}
		out = append(out, m)
	}
	return out, nil
}

// ReadTranscript 读取一个会话的日志并整理成对话记录。日志还没有任何记录时返回空列表。
func ReadTranscript(rootDir, sessionID string) ([]Message, error) {
	path := filepath.Join(rootDir, sessionID, LogName)
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("session: 读取 %s: %w", path, err)
	}
	entries, err := parseEntries(data)
	if err != nil {
		return nil, err
	}
	return Transcript(entries)
}
