package session

import (
	"encoding/json"
	"fmt"

	"github.com/sakura5215/codeyard/internal/llm"
)

// statusCompleted 是成功结束时的状态值，与主循环里的 StatusCompleted 相同。
const statusCompleted = "completed"

// State 是从日志重放出来的任务状态。
type State struct {
	// Start 是任务开始时的信息，日志为空时为 nil。
	Start *StartPayload
	// Messages 是模型下一次请求应该看到的对话内容。
	Messages []llm.Message
	// Pending 是已经发给模型、但还没有执行结果的工具调用，按发出的先后排列。
	// 进程在工具执行途中重启时会出现这种情况。
	Pending []llm.ToolCall
	// Usage 是到目前为止的累计用量。
	Usage llm.Usage
	// Turns 是已经完成的轮数：每一条助手消息算一轮。
	Turns int
	// Ended 是排在日志末尾的那次运行的结束记录；日志末尾还有别的记录时为 nil。
	// 它不为空且状态是成功时，说明任务已经完成，不需要再请求模型。
	Ended *RunEndPayload
	// InstructionDelivered 为 false 表示最近一条开始记录之后还没有用户消息：
	// 上次运行在记下开始之后、还没来得及把这次的要求交给模型就中断了。
	InstructionDelivered bool
	// ContextWindow 是运行时假定的上下文窗口大小，开始记录里没有时为 0。
	ContextWindow int
	// MessageIDs 是已经写进日志的中途消息的标识（UserMessagePayload.MessageID）。
	// 主循环据此跳过已经交给过模型的消息。
	MessageIDs map[string]bool
}

// Replay 把日志记录重放成任务状态。
//
// 重放规则：
//   - 助手消息和工具结果按记录顺序进入对话。
//   - 遇到压缩记录时，此前的全部对话被摘要替换成一条用户消息。
//   - 有工具调用、却没等到对应结果的调用，留在 Pending 里。
//   - 结束记录之后如果还有别的记录，说明任务又被恢复过，上一次的结束不再代表任务的状态。
func Replay(entries []Entry) (State, error) {
	var r State
	var pending []llm.ToolCall
	for _, e := range entries {
		if e.Kind != KindRunEnd {
			r.Ended = nil
		}
		switch e.Kind {
		case KindStart:
			var p StartPayload
			if err := decode(e, &p); err != nil {
				return r, err
			}
			r.Start = &p
			r.ContextWindow = p.ContextWindow
			r.InstructionDelivered = false
		case KindUserMessage:
			var p UserMessagePayload
			if err := decode(e, &p); err != nil {
				return r, err
			}
			r.InstructionDelivered = true
			if p.MessageID != "" {
				if r.MessageIDs == nil {
					r.MessageIDs = map[string]bool{}
				}
				r.MessageIDs[p.MessageID] = true
			}
			r.Messages = append(r.Messages, llm.Message{Role: llm.RoleUser, Content: p.Content})
		case KindNotice:
			var p NoticePayload
			if err := decode(e, &p); err != nil {
				return r, err
			}
			// 系统说明以用户角色的消息进入模型上下文：模型会把它当作出题方的补充说明来读。
			r.Messages = append(r.Messages, llm.Message{Role: llm.RoleUser, Content: p.Text})
		case KindAssistantMessage:
			var p AssistantMessagePayload
			if err := decode(e, &p); err != nil {
				return r, err
			}
			r.Messages = append(r.Messages, p.Message)
			r.Turns++
			if p.Usage != nil {
				r.Usage.Add(*p.Usage)
			}
			pending = append(pending, p.Message.ToolCalls...)
		case KindToolResult:
			var p ToolResultPayload
			if err := decode(e, &p); err != nil {
				return r, err
			}
			pending = withoutCall(pending, p.CallID)
			r.Messages = append(r.Messages, llm.Message{Role: llm.RoleTool, ToolCallID: p.CallID, Content: p.Output})
		case KindCompaction:
			var p CompactionPayload
			if err := decode(e, &p); err != nil {
				return r, err
			}
			// 压缩只会在一轮完整结束之后发生，此时不会有等待结果的调用。
			pending = nil
			r.Messages = []llm.Message{{Role: llm.RoleUser, Content: CompactionMessage(p)}}
			r.Usage.Add(p.Cost)
		case KindRunEnd:
			var p RunEndPayload
			if err := decode(e, &p); err != nil {
				return r, err
			}
			r.Ended = &p
		}
	}
	r.Pending = pending
	return r, nil
}

// StartedFor 判断一个任务是否已经开始运行：日志里有它的开始记录。
//
// 同一个会话里先后有多个任务，它们写同一份日志。worker 领取一个任务时要分清两种情况：
// 这个任务还没开始过（它是用户接着上一次的结果新提的要求），或者它开始过、只是中途被打断
// （worker 失联之后任务被放回队列）。前一种要把新的要求告诉模型，后一种直接从断点继续。
//
// 旧版本的日志里，开始记录不带任务标识。所以会话的第一个任务，只要日志里有开始记录就算已经开始。
func StartedFor(entries []Entry, taskID, sessionID string) (bool, error) {
	legacyStart := false
	for _, e := range entries {
		if e.Kind != KindStart {
			continue
		}
		var p StartPayload
		if err := decode(e, &p); err != nil {
			return false, err
		}
		if p.TaskID == taskID && taskID != "" {
			return true, nil
		}
		if p.TaskID == "" {
			legacyStart = true
		}
	}
	return legacyStart && taskID == sessionID, nil
}

// Completed 判断重放出来的状态是否表示任务已经成功完成：
// 日志末尾有成功的结束记录，或者最后一条消息是模型的最终回答（它没有要求调用工具）。
//
// 后一种情况出现在进程崩溃于"模型给出最终回答"和"写入结束记录"之间。把它也认作完成，
// 恢复时就不会再让模型重新回答一遍。
func (s State) Completed() bool {
	if s.Ended != nil {
		return s.Ended.Status == statusCompleted
	}
	if len(s.Pending) > 0 {
		return false
	}
	last := len(s.Messages) - 1
	return last >= 0 && s.Messages[last].Role == llm.RoleAssistant && len(s.Messages[last].ToolCalls) == 0
}

// CompactionMessage 把一次压缩的摘要包装成一条用户消息，让模型知道这是对之前工作的归纳。
// 重放日志和压缩时的实时对话都用它，保证两边看到的文本一致。
func CompactionMessage(p CompactionPayload) string {
	return fmt.Sprintf("[以下是此前对话的摘要，用来代替原来的 %d 条消息]\n%s", p.DroppedMessages, p.Summary)
}

func withoutCall(calls []llm.ToolCall, id string) []llm.ToolCall {
	out := calls[:0:0]
	for _, c := range calls {
		if c.ID != id {
			out = append(out, c)
		}
	}
	return out
}

func decode(e Entry, v any) error {
	if len(e.Payload) == 0 {
		return nil
	}
	if err := json.Unmarshal(e.Payload, v); err != nil {
		return fmt.Errorf("session: 第 %d 条记录（%s）的内容无法解析: %w", e.Seq, e.Kind, err)
	}
	return nil
}
