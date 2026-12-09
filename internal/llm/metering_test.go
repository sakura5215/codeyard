package llm

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

type ctxKey string

var errBoom = errors.New("boom")

// scripted 是测试内用的最小假模型：第一轮返回文本和用量，之后返回 errBoom。
type scripted struct{ err error }

func (s scripted) Name() string { return "scripted" }

func (s scripted) ChatStream(_ context.Context, req *Request) (<-chan StreamEvent, error) {
	if s.err != nil {
		return nil, s.err
	}
	ch := make(chan StreamEvent, 3)
	go func() {
		defer close(ch)
		ch <- StreamEvent{Type: StreamText, Text: "done"}
		prompt := 0
		for _, m := range req.Messages {
			prompt += len(m.Content)
		}
		ch <- StreamEvent{Type: StreamUsage, Usage: &Usage{PromptTokens: prompt, CompletionTokens: 4}}
		ch <- StreamEvent{Type: StreamDone}
	}()
	return ch, nil
}

func TestMeteringReportsUsage(t *testing.T) {
	var got []Usage
	p := WithMetering(scripted{}, func(ctx context.Context, req *Request, u Usage) {
		if ctx.Value(ctxKey("task")) != "t1" {
			t.Errorf("回调应拿到调用时的上下文")
		}
		if req.Model != "qwen" {
			t.Errorf("回调应拿到原始请求")
		}
		got = append(got, u)
	})
	ctx := context.WithValue(context.Background(), ctxKey("task"), "t1")
	ch, err := p.ChatStream(ctx, &Request{Model: "qwen", Messages: []Message{{Role: RoleUser, Content: "abcd"}}})
	if err != nil {
		t.Fatalf("ChatStream: %v", err)
	}
	events := drain(t, ch)
	if len(got) != 1 || got[0].PromptTokens != 4 {
		t.Errorf("期望回调一次且用量正确，实际 %+v", got)
	}
	if len(events) != 3 {
		t.Errorf("计量装饰器不应吞掉片段，实际 %d 个", len(events))
	}
}

func TestMeteringWithoutCallbackPassesThrough(t *testing.T) {
	p := WithMetering(scripted{}, nil)
	events := drain(t, mustStream(t, p))
	if len(events) != 3 {
		t.Errorf("期望 3 个片段，实际 %d 个", len(events))
	}
}

func TestMeteringPropagatesStartError(t *testing.T) {
	p := WithMetering(scripted{err: errBoom}, func(context.Context, *Request, Usage) {})
	if _, err := p.ChatStream(context.Background(), &Request{Model: "qwen"}); !errors.Is(err, errBoom) {
		t.Errorf("应原样返回开始的错误，实际 %v", err)
	}
}

func TestProviderWireRoundTrip(t *testing.T) {
	raw, err := json.Marshal(Message{Role: RoleTool, ToolCallID: "c1", Content: "x"})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if string(raw) != `{"role":"tool","content":"x","tool_call_id":"c1"}` {
		t.Errorf("消息序列化不对: %s", raw)
	}
}

func mustStream(t *testing.T, p Provider) <-chan StreamEvent {
	t.Helper()
	ch, err := p.ChatStream(context.Background(), &Request{Model: "qwen"})
	if err != nil {
		t.Fatalf("ChatStream: %v", err)
	}
	return ch
}
