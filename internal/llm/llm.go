// Package llm 是 harness 与推理服务之间的唯一接口。
//
// 本包把模型接入拆成四件事：统一接口（本文件）、各家协议适配（openai.go）、
// 重试（retry.go）、用量计量（metering.go）。token 用量只有这一层知道，
// 用量事件从这里采集。
package llm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Role 是消息的角色。
type Role string

const (
	RoleSystem    Role = "system"
	RoleUser      Role = "user"
	RoleAssistant Role = "assistant"
	RoleTool      Role = "tool"
)

// ToolCall 是模型要求调用一次工具。
type ToolCall struct {
	ID   string          `json:"id"`
	Name string          `json:"name"`
	Args json.RawMessage `json:"args"`
}

// Message 是一条对话消息。
//
//   - 模型要求调用工具时，产生一条 RoleAssistant 消息，ToolCalls 非空。
//   - 每个工具执行结果是一条 RoleTool 消息，ToolCallID 对应上述调用。
type Message struct {
	Role       Role       `json:"role"`
	Content    string     `json:"content"`
	ToolCalls  []ToolCall `json:"tool_calls,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
}

// ToolDef 是暴露给模型的一个工具定义。
type ToolDef struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Parameters  json.RawMessage `json:"parameters"`
}

// Usage 是一次请求的 token 用量。
type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	// CachedTokens 是命中提示词缓存的前缀 token 数。
	CachedTokens int `json:"cached_tokens"`
	// ReasoningTokens 是输出里用于推理的部分，已经包含在 CompletionTokens 里。
	// 模型不返回这个数时为 0。
	ReasoningTokens int `json:"reasoning_tokens"`
}

// Add 累加另一次用量。
func (u *Usage) Add(other Usage) {
	u.PromptTokens += other.PromptTokens
	u.CompletionTokens += other.CompletionTokens
	u.CachedTokens += other.CachedTokens
	u.ReasoningTokens += other.ReasoningTokens
}

// Request 是一次模型请求。
type Request struct {
	Model    string
	System   string
	Messages []Message
	Tools    []ToolDef
	// MaxTokens 为 0 时不限制。
	MaxTokens   int
	Temperature float64
}

// StreamEventType 是流式返回中一个片段的种类。
type StreamEventType int

const (
	// StreamText 表示 Text 字段有内容。
	StreamText StreamEventType = iota
	// StreamToolCall 表示 Tool 字段有内容。
	StreamToolCall
	// StreamUsage 表示 Usage 字段有内容，只出现一次且在结束前。
	StreamUsage
	// StreamDone 表示本次请求正常结束。
	StreamDone
	// StreamError 表示 Err 字段有内容，之后流关闭。
	StreamError
)

// StreamEvent 是流式返回中的一个片段。
type StreamEvent struct {
	Type  StreamEventType
	Text  string
	Tool  *ToolCall
	Usage *Usage
	Err   error
	// Finish 是结束原因，只在 StreamDone 事件上给出。取值见 FinishLength 等常量；
	// 推理服务没有给出结束原因时为空。
	Finish string
}

// 结束原因（finish_reason）的取值。推理服务之间不完全一致，判断时只依赖 FinishLength，
// 其他值原样透传，这里列出的是最常见的几种。
const (
	// FinishStop 表示模型自己认为回复已经完整。
	FinishStop = "stop"
	// FinishToolCalls 表示模型要求调用工具，停下来等结果。
	FinishToolCalls = "tool_calls"
	// FinishLength 表示回复因为达到输出长度上限而被截断，内容不完整。
	FinishLength = "length"
	// FinishContentFilter 表示回复被内容过滤截断。
	FinishContentFilter = "content_filter"
)

// Provider 是推理服务的统一接口。
//
// ChatStream 返回的通道在结束时一定会被关闭；调用方必须读完通道。
// 发生在流开始之前的错误（连接失败、服务端拒绝）通过返回值直接给出，
// 方便重试装饰器判断是否重发；流中途的错误通过 StreamError 事件给出。
type Provider interface {
	Name() string
	ChatStream(ctx context.Context, req *Request) (<-chan StreamEvent, error)
}

// HTTPError 是推理服务返回了非成功状态码。
type HTTPError struct {
	StatusCode int
	Body       string
	// RetryAfter 是服务端要求等待的时间，响应头里没有时为 0。
	RetryAfter time.Duration
}

func (e *HTTPError) Error() string {
	body := e.Body
	if len(body) > 500 {
		body = body[:500]
	}
	return fmt.Sprintf("llm: 推理服务返回 %d: %s", e.StatusCode, body)
}

// ErrContextCanceled 表示请求被调用方取消。
var ErrContextCanceled = errors.New("llm: 请求被取消")

// ErrContextOverflow 表示发给模型的内容超过了它的上下文窗口，推理服务拒绝处理。
//
// 正常情况下主循环按期压缩对话，不会走到这一步。它出现在估算偏小、或配置的窗口比模型实际的大时，
// 主循环据此先压缩对话再重试一次。
var ErrContextOverflow = errors.New("llm: 对话超出了模型的上下文窗口")

// IsContextOverflow 判断一次失败的请求是否是因为对话超出了模型的上下文窗口。
func IsContextOverflow(err error) bool { return errors.Is(err, ErrContextOverflow) }

// overflowMarkers 是各家推理服务在输入超过上下文窗口时，错误信息里常见的写法。
// 不同服务的错误码不统一，只能按错误文字判断。
var overflowMarkers = []string{
	"context_length_exceeded",
	"context length",
	"context window",
	"context is too long",
	"longest-context",
	"prompt is too long",
	"too many tokens",
	"input is too long",
}

// overflowError 把一次失败包装成"对话超出上下文窗口"的错误。失败信息里没有相关字样时返回 nil。
func overflowError(err error, detail string) error {
	if err == nil || !looksLikeOverflow(err.Error()+" "+detail) {
		return nil
	}
	return fmt.Errorf("%w: %w", ErrContextOverflow, err)
}

func looksLikeOverflow(text string) bool {
	text = strings.ToLower(text)
	for _, m := range overflowMarkers {
		if strings.Contains(text, m) {
			return true
		}
	}
	return false
}

// IsRetryable 判断一次失败的请求是否值得重发。
//
// 网络错误、限流和服务端错误可以重发；客户端错误（鉴权失败、请求格式错误）重发也不会成功。
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	var httpErr *HTTPError
	if errors.As(err, &httpErr) {
		return httpErr.StatusCode == 429 || httpErr.StatusCode >= 500
	}
	return !errors.Is(err, ErrContextCanceled) && !errors.Is(err, context.Canceled)
}
