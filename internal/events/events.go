// Package events 定义 CodeYard 里流转的进度事件。
//
// 事件由 harness 在运行过程中产生，经 worker 转发到 Kafka，
// 再由接入层（推送进度）、可观测模块（卡死检测）等消费方读取。
// 本包只放类型，不放业务逻辑，生产方和消费方共用同一份定义。
package events

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// Type 是事件的种类。
type Type string

const (
	TypeTurnStarted    Type = "turn_started"    // 一轮开始
	TypeTextDelta      Type = "text_delta"      // 模型输出的一段文本
	TypeToolCalled     Type = "tool_called"     // 模型要求调用某个工具
	TypeToolFinished   Type = "tool_finished"   // 工具执行完毕
	TypeTurnCompleted  Type = "turn_completed"  // 一轮结束
	TypeCompacted      Type = "compacted"       // 上下文被压缩
	TypeCreditsCharged Type = "credits_charged" // 一次模型请求的用量已从额度里扣掉
	TypeRunFinished    Type = "run_finished"    // 任务正常结束：模型给出了最终回答
	TypeRunStopped     Type = "run_stopped"     // 任务中途停下，还没有得出最终结果，可以接着继续
	TypeRunFailed      Type = "run_failed"      // 任务因出错而结束
	TypeRunCancelled   Type = "run_cancelled"   // 任务被取消
	// TypeMessageDelivered 表示用户在任务进行期间发来的消息已经交给了模型。
	TypeMessageDelivered Type = "user_message_delivered"
	// TypeAgentReport 表示一个子智能体的结果交到了主智能体手里。
	TypeAgentReport Type = "agent_report"
	// TypeRunDelivered 表示平台在任务结束后把改动推送成交付分支、创建合并请求的结果。
	// 它出现在结束事件之后：结束事件先发出，交付随后进行。
	TypeRunDelivered Type = "run_delivered"
	// TypeRunDistilled 表示平台在任务结束后提炼技能的结果。
	// 它出现在结束事件之后：独立反思调用产出技能草稿（candidate），经晋升门后才会被复用。
	TypeRunDistilled Type = "run_distilled"
)

// AllTypes 列出全部事件种类，顺序即文档顺序。
var AllTypes = []Type{
	TypeTurnStarted,
	TypeTextDelta,
	TypeToolCalled,
	TypeToolFinished,
	TypeTurnCompleted,
	TypeCompacted,
	TypeCreditsCharged,
	TypeMessageDelivered,
	TypeAgentReport,
	TypeRunFinished,
	TypeRunStopped,
	TypeRunFailed,
	TypeRunCancelled,
	TypeRunDelivered,
	TypeRunDistilled,
}

// EndTypes 列出全部结束事件。每个任务结束时，它的进度里一定有且只有其中一条。
var EndTypes = []Type{TypeRunFinished, TypeRunStopped, TypeRunFailed, TypeRunCancelled}

// Event 是一条进度事件。
//
// 同一个任务的事件 Seq 从 1 开始递增；消费方按 Seq 补齐断线期间丢失的事件。
// Kafka 侧用任务 ID 作分区键，因此同一任务的事件在同一个分区内保持有序。
type Event struct {
	TaskID  string          `json:"task_id"`
	Seq     int             `json:"seq"`
	Type    Type            `json:"type"`
	At      time.Time       `json:"at"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

// New 构造一条事件，payload 会被序列化后存入。
func New(taskID string, seq int, typ Type, at time.Time, payload any) (Event, error) {
	if typ == "" {
		return Event{}, fmt.Errorf("events: 事件类型不能为空")
	}
	ev := Event{TaskID: taskID, Seq: seq, Type: typ, At: at}
	if payload == nil {
		return ev, nil
	}
	// 已经是 JSON 的内容原样使用。json.RawMessage 放在 any 里再序列化会被当成一串字节编码成 base64，所以要在这里接住。
	switch p := payload.(type) {
	case json.RawMessage:
		ev.Payload = append([]byte(nil), p...)
		return ev, nil
	case []byte:
		ev.Payload = append([]byte(nil), p...)
		return ev, nil
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return Event{}, fmt.Errorf("events: 序列化 %s 事件的 payload: %w", typ, err)
	}
	ev.Payload = raw
	return ev, nil
}

// AgentOf 返回一条事件是哪个子智能体产生的。主智能体产生的事件两个返回值都为空。
//
// 子智能体产生的各类事件（一轮开始、文字片段、工具调用、扣费等）在 payload 里多出两个字段：
// agent 是子智能体的标识，agent_name 是它的名字。同一种事件对主智能体和子智能体结构相同，只是多这两个字段。
func (e Event) AgentOf() (id, name string) {
	var a struct {
		Agent     string `json:"agent"`
		AgentName string `json:"agent_name"`
	}
	if err := json.Unmarshal(e.Payload, &a); err != nil {
		return "", ""
	}
	return a.Agent, a.AgentName
}

// Decode 把事件的 payload 解析到 v 指向的结构。
func (e Event) Decode(v any) error {
	if len(e.Payload) == 0 {
		return nil
	}
	if err := json.Unmarshal(e.Payload, v); err != nil {
		return fmt.Errorf("events: 解析 %s 事件的 payload: %w", e.Type, err)
	}
	return nil
}

// String 用于日志输出。
func (e Event) String() string {
	return fmt.Sprintf("%s#%d %s", e.TaskID, e.Seq, e.Type)
}

// 各类事件的 payload 结构。

// TurnStartedPayload 是一轮开始时的信息。
type TurnStartedPayload struct {
	Turn int `json:"turn"`
}

// TextDeltaPayload 是模型输出的一段文本。
type TextDeltaPayload struct {
	Turn  int    `json:"turn"`
	Delta string `json:"delta"`
}

// ToolCalledPayload 是模型要求调用某个工具的信息。
type ToolCalledPayload struct {
	Turn int             `json:"turn"`
	Call string          `json:"call_id"`
	Name string          `json:"name"`
	Args json.RawMessage `json:"args,omitempty"`
}

// ToolFinishedPayload 是工具执行完毕后的信息。
type ToolFinishedPayload struct {
	Turn      int           `json:"turn"`
	CallID    string        `json:"call_id"`
	Output    string        `json:"output"`
	Truncated bool          `json:"truncated"`
	Err       string        `json:"error,omitempty"`
	Denied    bool          `json:"denied,omitempty"`
	Took      time.Duration `json:"took"`
}

// TurnCompletedPayload 是一轮结束时的信息。
type TurnCompletedPayload struct {
	Turn int `json:"turn"`
}

// Usage 是事件里携带的一次请求的 token 用量，字段含义与 llm.Usage 相同。
type Usage struct {
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
	CachedTokens     int64 `json:"cached_tokens"`
	ReasoningTokens  int64 `json:"reasoning_tokens"`
}

// CompactedPayload 是上下文被压缩时的信息。
type CompactedPayload struct {
	Turn         int `json:"turn"`
	BeforeTokens int `json:"before_tokens"`
	AfterTokens  int `json:"after_tokens"`
	// Cost 是生成摘要那次请求的用量。摘要请求也是一次模型调用，同样要计费。
	Cost *Usage `json:"cost,omitempty"`
}

// CreditsChargedPayload 是一次额度扣减。
//
// 每次模型请求（包括生成摘要的请求）结束后按实际用量扣一次，调用方据此能看到额度逐步减少。
type CreditsChargedPayload struct {
	Turn int    `json:"turn"`
	Kind string `json:"kind"` // model（模型请求） / compaction（生成摘要）
	// Agent 是发出这次请求的子智能体的标识，AgentName 是它的名字；主智能体的请求都为空。
	Agent     string `json:"agent,omitempty"`
	AgentName string `json:"agent_name,omitempty"`
	// Credits 是这次请求按单价算出的花费。
	Credits int64 `json:"credits"`
	// Charged 是实际从额度里扣掉的积分。它小于 Credits 说明额度已经用尽：
	// 多出的花费不再扣，任务随后会停下。
	Charged int64 `json:"charged"`
	// Available 是扣减之后的可用额度。
	Available int64 `json:"available"`
}

// RunFinishedPayload 是任务正常结束时的信息。
type RunFinishedPayload struct {
	Turns  int    `json:"turns"`
	Output string `json:"output"`
}

// RunCancelledPayload 是任务被取消时的事件内容。
type RunCancelledPayload struct {
	Turns int `json:"turns"`
	// CanContinue 为 true 表示对话记录和工作区都还在，用户可以接着上一次的结果继续。
	CanContinue bool `json:"can_continue"`
}

// RunDeliveredPayload 是平台交付结果的事件内容。它出现在结束事件之后：
// 任务结束时事件先发出，交付（推送分支、创建合并请求）随后进行、结果再发一条事件。
type RunDeliveredPayload struct {
	// Status：pushed、unchanged、pushed_no_pr、failed，语义同任务结果里的 deliver 字段。
	Status string `json:"status"`
	Branch string `json:"branch,omitempty"`
	Commit string `json:"commit,omitempty"`
	// PRURL 是合并请求页面的地址。
	PRURL string `json:"pr_url,omitempty"`
	// Error 是交付失败时的原因（已经去掉凭据）。
	Error string `json:"error,omitempty"`
}

// RunDistilledPayload 是平台在任务结束后提炼技能的事件内容。它出现在结束事件之后：
// 独立反思调用读任务的执行轨迹，产出一条技能草稿（candidate）入库，经晋升门后才会被后续任务复用。
type RunDistilledPayload struct {
	// Status：distilled（已产出草稿入库）、skipped（没有值得提炼的）、rejected（产出但没过规则门）、failed（反思调用出错）。
	Status string `json:"status"`
	// Skill 是技能名（distilled 时给出）。
	Skill string `json:"skill,omitempty"`
	// Error 是失败原因。
	Error string `json:"error,omitempty"`
}

// RunFailedPayload 是任务因出错而结束时的事件内容。
type RunFailedPayload struct {
	Turns int    `json:"turns"`
	Error string `json:"error"`
	// CanContinue 为 true 表示对话记录和工作区都还在，用户可以接着上一次的结果继续。
	CanContinue bool `json:"can_continue"`
}

// RunStoppedPayload 是任务中途停下时的事件内容。
//
// 停下和出错是两回事：停下是平台按规则主动停的（额度不够发起下一次请求、轮数或运行时间到了上限），
// 不是哪里坏了。停下之前做过的都在：对话记录和工作区都保留着，用户补上额度或提新的要求就能接着做。
type RunStoppedPayload struct {
	Turns int `json:"turns"`
	// ReasonCode 是停下的原因，取值：quota_exhausted（额度不够）、max_turns（轮数达到上限）、timeout（运行时间达到上限）。
	ReasonCode string `json:"reason_code"`
	// Reason 是写给用户看的一句话说明。
	Reason string `json:"reason"`
	// CanContinue 为 true 表示用户可以接着上一次的结果继续。
	CanContinue bool `json:"can_continue"`
}

// MessageDeliveredPayload 是用户中途发来的消息交给模型时的事件内容。
type MessageDeliveredPayload struct {
	// MessageID 是这条消息的标识，与发消息接口返回的标识相同。
	MessageID string `json:"message_id"`
	Turn      int    `json:"turn"`
}

// AgentReportPayload 是子智能体的结果交给主智能体时的事件内容。
//
// 子智能体产生的其他事件（一轮开始、文字片段、工具调用、扣费等）结构上与主智能体的同类事件相同，
// 只是在 payload 里多出 agent 和 agent_name 两个字段，用 Event.AgentOf 取出。
type AgentReportPayload struct {
	Turn int `json:"turn"`
	// Agent 是子智能体的标识，AgentName 是它的名字。
	Agent     string `json:"agent"`
	AgentName string `json:"agent_name"`
	// Status 是这一次的结束方式：completed（已完成）、failed、max_turns、timeout、quota_exhausted、cancelled，
	// 另外还有 interrupted（结果未知：执行器在它运行期间中断）。
	Status string `json:"status"`
}

// Sink 是事件输出口。harness 只依赖这个接口，由外部决定事件去哪里：
// worker 把事件转发到 Kafka，测试里用内存实现直接断言。
type Sink interface {
	Emit(ctx context.Context, ev Event) error
}

// SinkFunc 把函数适配成 Sink。
type SinkFunc func(ctx context.Context, ev Event) error

// Emit 实现 Sink。
func (f SinkFunc) Emit(ctx context.Context, ev Event) error {
	return f(ctx, ev)
}
