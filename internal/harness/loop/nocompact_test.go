package loop

import (
	"strings"
	"testing"

	"github.com/sakura5215/codeyard/internal/events"
	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/llm"
	"github.com/sakura5215/codeyard/internal/llm/llmtest"
)

// bigReply 是一轮"带着很长文字的回复"，用来把对话撑过按期压缩的阈值。
func bigReply(id, text string) llmtest.Turn {
	return llmtest.Turn{Text: text, ToolCalls: []llm.ToolCall{llmtest.Call(id, "list_dir", nil)}}
}

// 关闭压缩时（评测对比用），按期压缩不再触发：对话一直变大，也不发出摘要请求。
func TestDisabledCompactionSkipsProactiveCompaction(t *testing.T) {
	big := strings.Repeat("这一段话很长。", 60) // 每轮约 400 token，两轮就超过 smallWindow 的一半
	fake := llmtest.New(
		bigReply("c1", big),
		bigReply("c2", big),
		bigReply("c3", big),
		llmtest.Turn{Text: "完成"},
	)
	sink := &memSink{}
	res, sess, _ := startRun(t, fake, Config{Model: "fake", ContextWindow: smallWindow, DisableCompaction: true}, Options{}, sink)

	if res.Status != StatusCompleted || res.Output != "完成" {
		t.Fatalf("关闭压缩不影响正常运行: %+v", res)
	}
	if fake.Calls() != 4 {
		t.Errorf("不应发出摘要请求，模型被请求 %d 次，应为 4 次", fake.Calls())
	}
	if n := countEvent(t, sink, events.TypeCompacted); n != 0 {
		t.Errorf("不应发生压缩，实际 %d 次", n)
	}
	entries, _ := sess.Entries()
	rep, err := session.Analyze(entries)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Compactions != 0 {
		t.Errorf("统计报告里不应有压缩: %+v", rep)
	}
	if rep.ContextPeak <= smallWindow/2 {
		t.Errorf("对话应一直变大（峰值 %d 应超过阈值 %d），而不是被压缩", rep.ContextPeak, smallWindow/2)
	}
}

// 关闭压缩时，对话超出模型的上下文窗口没有补救：任务以失败结束，并说明压缩已关闭。
func TestDisabledCompactionFailsOnOverflow(t *testing.T) {
	fake := llmtest.New(
		listTurn("c1"), listTurn("c2"), listTurn("c3"), listTurn("c4"),
		llmtest.Turn{Err: overflow},
		llmtest.Turn{Text: "此前的摘要"},
		llmtest.Turn{Text: "完成"},
	)
	sink := &memSink{}
	res, _, _ := startRun(t, fake, Config{Model: "fake", ContextWindow: smallWindow, DisableCompaction: true}, Options{}, sink)

	if res.Status != StatusFailed || res.Err == nil || !strings.Contains(res.Err.Error(), "压缩已关闭") {
		t.Fatalf("关闭压缩时超窗应以失败结束并说明原因: %+v", res)
	}
	if fake.Calls() != 5 {
		t.Errorf("不应压缩也不应重试，模型被请求 %d 次，应为 5 次", fake.Calls())
	}
	if n := countEvent(t, sink, events.TypeCompacted); n != 0 {
		t.Errorf("不应发生压缩，实际 %d 次", n)
	}
}
