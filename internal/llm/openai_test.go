package llm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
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

func TestParseRetryAfter(t *testing.T) {
	if d := parseRetryAfter("7"); d != 7*time.Second {
		t.Errorf("秒数解析错误: %v", d)
	}
	if d := parseRetryAfter(""); d != 0 {
		t.Errorf("空值应为 0: %v", d)
	}
}
