package events

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

func TestNewAndDecode(t *testing.T) {
	at := time.Date(2026, 12, 8, 1, 0, 0, 0, time.UTC)
	ev, err := New("task-1", 3, TypeToolFinished, at, ToolFinishedPayload{Turn: 2, CallID: "c1", Output: "ok"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var got ToolFinishedPayload
	if err := ev.Decode(&got); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if got.Turn != 2 || got.CallID != "c1" || got.Output != "ok" {
		t.Errorf("payload 往返后不一致: %+v", got)
	}
	if ev.String() != "task-1#3 tool_finished" {
		t.Errorf("String 输出不对: %s", ev.String())
	}

	raw, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var back Event
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if back.Type != TypeToolFinished || !back.At.Equal(at) {
		t.Errorf("事件序列化往返后不一致: %+v", back)
	}
}

func TestNewRejectsEmptyType(t *testing.T) {
	if _, err := New("task-1", 1, "", time.Now(), nil); err == nil {
		t.Fatal("空类型应报错")
	}
}

func TestDecodeWithoutPayload(t *testing.T) {
	ev := Event{Type: TypeRunFinished}
	var p RunFinishedPayload
	if err := ev.Decode(&p); err != nil {
		t.Errorf("没有 payload 时应直接返回，实际 %v", err)
	}
	bad := Event{Type: TypeRunFinished, Payload: json.RawMessage(`{"broken`)}
	if err := bad.Decode(&p); err == nil {
		t.Errorf("payload 无法解析时应报错")
	}
}

func TestSinkFunc(t *testing.T) {
	var seen []Type
	sink := SinkFunc(func(_ context.Context, ev Event) error {
		seen = append(seen, ev.Type)
		return nil
	})
	var sinkIface Sink = sink
	_ = sinkIface.Emit(context.Background(), Event{Type: TypeTurnStarted})
	if len(seen) != 1 || seen[0] != TypeTurnStarted {
		t.Errorf("SinkFunc 未转调函数: %+v", seen)
	}
}

func TestNewKeepsRawPayload(t *testing.T) {
	// 已经是 JSON 的内容原样放进事件，不能被当成一串字节再编码一次。
	raw := json.RawMessage(`{"turn":1,"agent":"a1"}`)
	ev, err := New("t", 1, TypeTurnStarted, time.Now(), any(raw))
	if err != nil {
		t.Fatal(err)
	}
	if string(ev.Payload) != string(raw) {
		t.Errorf("得到 %s，期望 %s", ev.Payload, raw)
	}
	var p TurnStartedPayload
	if err := ev.Decode(&p); err != nil || p.Turn != 1 {
		t.Errorf("解析出来的内容不对: %+v %v", p, err)
	}
}
