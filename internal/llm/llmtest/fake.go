// Package llmtest 提供测试用的假模型。
//
// 假模型按脚本依次返回每一轮的结果，不访问任何推理服务，
// 让主循环和工具执行的测试可以脱离模型运行。
package llmtest

import (
	"context"
	"encoding/json"
	"sync"

	"github.com/sakura5215/codeyard/internal/llm"
)

// Turn 是假模型在一轮里的表现。
//
// ToolCalls 非空表示模型要求调用工具，随后还会有下一轮；
// 否则 Text 就是模型的最终回答，对话到此结束。
type Turn struct {
	Text      string
	ToolCalls []llm.ToolCall
	// Finish 是这一轮的结束原因，为空时按 StopReason 推断：有工具调用是 tool_calls，否则是 stop。
	// 设成 llm.FinishLength 可以模拟回复被截断。
	Finish string
	Err    error
}

// Fake 是按脚本返回结果的假模型。
type Fake struct {
	name   string
	script []Turn

	mu       sync.Mutex
	requests []*llm.Request
}

// New 创建一个假模型。脚本用完后，最后一轮会一直重复。
func New(script ...Turn) *Fake {
	return &Fake{name: "fake", script: script}
}

// Name 实现 llm.Provider。
func (f *Fake) Name() string { return f.name }

// Calls 返回假模型收到的请求次数。
func (f *Fake) Calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.requests)
}

// Requests 返回假模型收到过的全部请求的副本。
func (f *Fake) Requests() []*llm.Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*llm.Request, len(f.requests))
	for i, r := range f.requests {
		out[i] = r
	}
	return out
}

// ChatStream 实现 llm.Provider。
func (f *Fake) ChatStream(ctx context.Context, req *llm.Request) (<-chan llm.StreamEvent, error) {
	f.mu.Lock()
	f.requests = append(f.requests, req)
	index := len(f.requests) - 1
	if index >= len(f.script) {
		index = len(f.script) - 1
	}
	var turn Turn
	if index >= 0 {
		turn = f.script[index]
	}
	f.mu.Unlock()

	if turn.Err != nil {
		return nil, turn.Err
	}

	ch := make(chan llm.StreamEvent, 8)
	go func() {
		defer close(ch)
		for _, call := range turn.ToolCalls {
			ch <- llm.StreamEvent{Type: llm.StreamToolCall, Tool: &llm.ToolCall{ID: call.ID, Name: call.Name, Args: call.Args}}
		}
		if turn.Text != "" {
			ch <- llm.StreamEvent{Type: llm.StreamText, Text: turn.Text}
		}
		prompt := 0
		for _, m := range req.Messages {
			prompt += len(m.Content)
		}
		ch <- llm.StreamEvent{Type: llm.StreamUsage, Usage: &llm.Usage{
			PromptTokens:     prompt,
			CompletionTokens: len(turn.Text),
		}}
		ch <- llm.StreamEvent{Type: llm.StreamDone, Finish: f.finish(turn)}
	}()
	return ch, nil
}

func (f *Fake) finish(turn Turn) string {
	if turn.Finish != "" {
		return turn.Finish
	}
	if len(turn.ToolCalls) > 0 {
		return llm.FinishToolCalls
	}
	return llm.FinishStop
}

// Call 构造一个工具调用，args 是任意可序列化的值。
func Call(id, name string, args any) llm.ToolCall {
	raw, err := json.Marshal(args)
	if err != nil {
		raw = json.RawMessage("{}")
	}
	return llm.ToolCall{ID: id, Name: name, Args: raw}
}
