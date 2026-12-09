package llm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// serveSSE 起一个按顺序写出片段的服务，并记录收到的请求体。
func serveSSE(t *testing.T, chunks []string, headers http.Header, status int) (*httptest.Server, *wireRequest) {
	t.Helper()
	var got wireRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("解析请求体: %v", err)
		}
		for k, v := range headers {
			for _, one := range v {
				w.Header().Add(k, one)
			}
		}
		w.WriteHeader(status)
		if status/100 != 2 {
			fmt.Fprint(w, `{"error":{"message":"boom"}}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(http.Flusher)
		for _, c := range chunks {
			fmt.Fprint(w, c)
			flusher.Flush()
		}
	}))
	t.Cleanup(server.Close)
	return server, &got
}

func drain(t *testing.T, ch <-chan StreamEvent) []StreamEvent {
	t.Helper()
	var out []StreamEvent
	for ev := range ch {
		out = append(out, ev)
	}
	return out
}

func TestOpenAIStreamTextToolCallAndUsage(t *testing.T) {
	server, got := serveSSE(t, []string{
		"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hel\"}}]}\n\n",
		"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"lo\"}}]}\n\n",
		"data: " + `{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","function":{"name":"read_","arguments":"{"}}]}}]}` + "\n\n",
		"data: " + `{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"name":"file","arguments":"\"path\":\"a.go\"}"}}]}}]}` + "\n\n",
		"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
		"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":5,\"prompt_tokens_details\":{\"cached_tokens\":4},\"completion_tokens_details\":{\"reasoning_tokens\":3}}}\n\n",
		"data: [DONE]\n\n",
	}, nil, 200)

	p := NewOpenAICompatible("vllm", server.URL+"/v1", "sk-test", HTTPOptions{})
	req := &Request{
		Model:       "qwen",
		System:      "sys",
		Temperature: 0.1,
		Messages: []Message{
			{Role: RoleUser, Content: "hi"},
			{Role: RoleAssistant, ToolCalls: []ToolCall{{ID: "c0", Name: "list", Args: json.RawMessage(`{"x":1}`)}}},
			{Role: RoleTool, ToolCallID: "c0", Content: "ok"},
		},
		Tools: []ToolDef{{Name: "read_file", Description: "d", Parameters: json.RawMessage(`{"type":"object"}`)}},
	}
	ch, err := p.ChatStream(context.Background(), req)
	if err != nil {
		t.Fatalf("ChatStream: %v", err)
	}
	gotEvents := drain(t, ch)

	if len(gotEvents) != 5 {
		t.Fatalf("期望 5 个片段，实际 %d: %+v", len(gotEvents), gotEvents)
	}
	if gotEvents[0].Type != StreamText || gotEvents[0].Text != "hel" || gotEvents[1].Text != "lo" {
		t.Errorf("文本片段不对: %+v", gotEvents[:2])
	}
	call := gotEvents[2]
	if call.Type != StreamToolCall || call.Tool.Name != "read_file" || call.Tool.ID != "call_1" || string(call.Tool.Args) != `{"path":"a.go"}` {
		t.Errorf("工具调用拼接不对: %+v", call.Tool)
	}
	if gotEvents[3].Type != StreamUsage || gotEvents[3].Usage.PromptTokens != 12 || gotEvents[3].Usage.CachedTokens != 4 || gotEvents[3].Usage.ReasoningTokens != 3 {
		t.Errorf("用量不对: %+v", gotEvents[3].Usage)
	}
	if gotEvents[4].Type != StreamDone {
		t.Errorf("最后一个片段应是结束: %+v", gotEvents[4])
	}

	if got.Model != "qwen" || !got.Stream || got.StreamOptions == nil || !got.StreamOptions.IncludeUsage {
		t.Errorf("请求体基础字段不对: %+v", got)
	}
	if len(got.Messages) != 4 || got.Messages[0].Role != "system" || got.Messages[2].ToolCalls[0].Function.Name != "list" ||
		got.Messages[3].ToolCallID != "c0" || got.Messages[3].Role != "tool" {
		t.Errorf("消息转换不对: %+v", got.Messages)
	}
	if len(got.Tools) != 1 || got.Tools[0].Function.Name != "read_file" {
		t.Errorf("工具定义转换不对: %+v", got.Tools)
	}
}

func TestOpenAIServerRejects(t *testing.T) {
	server, _ := serveSSE(t, nil, nil, 401)
	p := NewOpenAICompatible("vllm", server.URL, "", HTTPOptions{})
	_, err := p.ChatStream(context.Background(), &Request{Model: "qwen"})
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != 401 {
		t.Fatalf("期望 401 的 HTTPError，实际 %v", err)
	}
	if IsRetryable(err) {
		t.Errorf("401 不应该重发")
	}
}

func TestOpenAIDoneCarriesFinishReason(t *testing.T) {
	server, _ := serveSSE(t, []string{
		"data: " + `{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","function":{"name":"write_file","arguments":"{\"path\":\"a.go\",\"conte` + `"` + "}}]}}]}\n\n",
		"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"length\"}]}\n\n",
		"data: [DONE]\n\n",
	}, nil, 200)
	p := NewOpenAICompatible("vllm", server.URL, "", HTTPOptions{})
	ch, err := p.ChatStream(context.Background(), &Request{Model: "qwen", Messages: []Message{{Role: RoleUser, Content: "hi"}}})
	if err != nil {
		t.Fatalf("ChatStream: %v", err)
	}
	got := drain(t, ch)
	if len(got) != 2 || got[1].Type != StreamDone || got[1].Finish != FinishLength {
		t.Fatalf("结束事件应带出结束原因 length: %+v", got)
	}
	if got[0].Type != StreamToolCall || json.Valid(got[0].Tool.Args) || !strings.Contains(string(got[0].Tool.Args), "conte") {
		t.Errorf("被截断的参数应原样交给调用方判断（它不是合法的 JSON）: %+v", got[0].Tool)
	}
}

func TestContextOverflowIsRecognized(t *testing.T) {
	vllm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `{"error":{"message":"This model's maximum context length is 32768 tokens. However, you requested 40000 tokens.","type":"BadRequestError","code":400}}`)
	}))
	t.Cleanup(vllm.Close)
	p := NewOpenAICompatible("vllm", vllm.URL, "", HTTPOptions{})
	_, err := p.ChatStream(context.Background(), &Request{Model: "qwen", Messages: []Message{{Role: RoleUser, Content: "hi"}}})
	if !IsContextOverflow(err) {
		t.Fatalf("应识别为对话超出上下文窗口: %v", err)
	}
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != 400 {
		t.Errorf("应同时保留原始的错误状态: %v", err)
	}
	if IsRetryable(err) {
		t.Errorf("对话超窗不是临时故障，原样重发没有用")
	}
}

func TestContextOverflowInStream(t *testing.T) {
	server, _ := serveSSE(t, []string{
		"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"he\"}}]}\n\n",
		"data: {\"error\":{\"message\":\"prompt is too long: 210000 tokens\",\"type\":\"invalid_request_error\",\"code\":\"context_length_exceeded\"}}\n\n",
	}, nil, 200)
	p := NewOpenAICompatible("openai", server.URL, "", HTTPOptions{})
	ch, err := p.ChatStream(context.Background(), &Request{Model: "gpt", Messages: []Message{{Role: RoleUser, Content: "hi"}}})
	if err != nil {
		t.Fatalf("ChatStream: %v", err)
	}
	got := drain(t, ch)
	if len(got) != 2 || got[1].Type != StreamError || !IsContextOverflow(got[1].Err) {
		t.Fatalf("流中途的超窗错误应被识别: %+v", got)
	}
}

func TestOtherClientErrorsAreNotOverflow(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `{"error":{"message":"Invalid request: tools[0].function.parameters is invalid"}}`)
	}))
	t.Cleanup(server.Close)
	p := NewOpenAICompatible("vllm", server.URL, "", HTTPOptions{})
	_, err := p.ChatStream(context.Background(), &Request{Model: "qwen", Messages: []Message{{Role: RoleUser, Content: "hi"}}})
	if err == nil || IsContextOverflow(err) {
		t.Fatalf("普通的请求错误不应被当成对话超窗: %v", err)
	}
}

func TestParseRetryAfter(t *testing.T) {
	if d := parseRetryAfter("7"); d != 7*time.Second {
		t.Errorf("秒数解析错误: %v", d)
	}
	if d := parseRetryAfter(""); d != 0 {
		t.Errorf("空值应为 0: %v", d)
	}
}
