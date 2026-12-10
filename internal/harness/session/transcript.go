package session

import (
	"context"
	"fmt"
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
	// RoleAgentTask 是主智能体派给子智能体的任务，RoleAgentReport 是子智能体交回的结果。
	RoleAgentTask   = "agent_task"
	RoleAgentReport = "agent_report"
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
	// Agent 是这条记录所属的子智能体的名字；主智能体的记录为空。
	Agent string `json:"agent,omitempty"`
}

// Transcript 把日志记录整理成对话记录。运行结束的记录不在其中：每次运行怎么结束，
// 由任务表里的状态和失败原因说明。
func Transcript(entries []Entry) ([]Message, error) {
	// 先找出每个子智能体的名字：它自己的记录要标上名字。
	names := map[string]string{}
	for _, e := range entries {
		if e.Kind == KindAgentStart {
			var p AgentStartPayload
			if err := decode(e, &p); err != nil {
				return nil, err
			}
			names[p.ID] = p.Name
		}
	}
	var out []Message
	for _, e := range entries {
		m := Message{Seq: e.Seq, At: e.At, Agent: names[e.Agent]}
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
		case KindAgentStart:
			var p AgentStartPayload
			if err := decode(e, &p); err != nil {
				return nil, err
			}
			m.Role, m.Content = RoleAgentTask, p.Task
		case KindAgentInput:
			var p AgentInputPayload
			if err := decode(e, &p); err != nil {
				return nil, err
			}
			m.Role, m.Content = RoleAgentTask, p.Text
		case KindAgentReport:
			var p AgentReportPayload
			if err := decode(e, &p); err != nil {
				return nil, err
			}
			if p.ViaWait {
				continue
			}
			m.Role, m.Content, m.Interrupted = RoleAgentReport, AgentReportText(p), p.Interrupted
		default:
			continue
		}
		out = append(out, m)
	}
	return out, nil
}

// Entries 是日志里的全部记录。Logs 把它们按会话分开保存；读取一个会话时用它的标识取。
type Logs interface {
	// Log 返回一个会话的日志存储。
	Log(sessionID string) Store
}

// AgentReportText 是对话记录里给子智能体的一次结果显示的文本：结果的正文，或者没完成的原因。
// 主智能体在"等待"里直接拿到的结果不在这里重复显示（它在工具结果里）。
func AgentReportText(p AgentReportPayload) string {
	switch {
	case p.Text != "":
		return p.Text
	case p.Interrupted:
		return "（结果未知：执行器在这个子智能体运行期间中断）"
	case p.Err != "":
		return "（没有完成：" + p.Err + "）"
	}
	return ""
}

// ReadTranscript 读取一个会话的日志并整理成对话记录。日志还没有任何记录时返回空列表。
func ReadTranscript(ctx context.Context, logs Logs, sessionID string) ([]Message, error) {
	entries, err := logs.Log(sessionID).Entries(ctx)
	if err != nil {
		return nil, fmt.Errorf("session: 读取会话 %s 的日志: %w", sessionID, err)
	}
	return Transcript(entries)
}
