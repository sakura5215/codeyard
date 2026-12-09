package llm

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestRetryRetriesServerErrorsThenSucceeds(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls < 3 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Write([]byte("data: [DONE]\n\n"))
		w.(http.Flusher).Flush()
		return
	}))
	defer server.Close()

	base := NewOpenAICompatible("vllm", server.URL, "", HTTPOptions{})
	p := WithRetry(base, RetryOptions{MaxAttempts: 5, BaseDelay: time.Nanosecond})
	ch, err := p.ChatStream(context.Background(), &Request{Model: "qwen"})
	if err != nil {
		t.Fatalf("ChatStream: %v", err)
	}
	if events := drain(t, ch); len(events) != 1 || events[0].Type != StreamDone {
		t.Errorf("期望一个结束片段，实际 %+v", events)
	}
	if calls != 3 {
		t.Errorf("期望请求 3 次，实际 %d 次", calls)
	}
}

func TestRetryGivesUpOnClientError(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()

	base := NewOpenAICompatible("vllm", server.URL, "", HTTPOptions{})
	p := WithRetry(base, RetryOptions{MaxAttempts: 5})
	_, err := p.ChatStream(context.Background(), &Request{Model: "qwen"})
	if err == nil {
		t.Fatal("期望返回错误")
	}
	if calls != 1 {
		t.Errorf("客户端错误不应重发，实际请求 %d 次", calls)
	}
}

func TestRetryGivesUpAfterMaxAttempts(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()

	base := NewOpenAICompatible("vllm", server.URL, "", HTTPOptions{})
	p := WithRetry(base, RetryOptions{MaxAttempts: 2, BaseDelay: time.Nanosecond})
	_, err := p.ChatStream(context.Background(), &Request{Model: "qwen"})
	if err == nil {
		t.Fatal("期望返回错误")
	}
	if calls != 2 {
		t.Errorf("期望请求 2 次，实际 %d 次", calls)
	}
}

type failProvider struct{ err error }

func (f failProvider) Name() string { return "fail" }
func (f failProvider) ChatStream(context.Context, *Request) (<-chan StreamEvent, error) {
	return nil, f.err
}

func TestRetryRespectsCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	p := WithRetry(failProvider{err: errors.New("network down")}, RetryOptions{BaseDelay: time.Hour})
	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()
	if _, err := p.ChatStream(ctx, &Request{Model: "qwen"}); !errors.Is(err, ErrContextCanceled) {
		t.Errorf("取消后应返回 ErrContextCanceled，实际 %v", err)
	}
}
