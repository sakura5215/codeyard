package loop

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/sakura5215/codeyard/internal/events"
	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/llm"
	"github.com/sakura5215/codeyard/internal/llm/llmtest"
)

// overflow 是推理服务拒绝请求时给出的错误：对话放不进模型的上下文窗口。
var overflow = fmt.Errorf("%w: 推理服务返回 400: This model's maximum context length is 400 tokens", llm.ErrContextOverflow)

// smallWindow 让对话在几个工具调用之后就达到按期压缩的阈值，方便制造出可以被压缩的长对话。
const smallWindow = 400

func listTurn(id string) llmtest.Turn {
	return llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call(id, "list_dir", nil)}}
}

func countEvent(t *testing.T, sink *memSink, typ events.Type) int {
	t.Helper()
	n := 0
	for _, got := range sink.types() {
		if got == typ {
			n++
		}
	}
	return n
}

// 对话放不进模型的上下文窗口时：压缩一次，再把这一轮的请求重试一次，任务照常完成。
func TestContextOverflowIsRecoveredByCompaction(t *testing.T) {
	fake := llmtest.New(
		listTurn("c1"), listTurn("c2"), listTurn("c3"), listTurn("c4"),
		llmtest.Turn{Err: overflow},
		llmtest.Turn{Text: "此前的摘要"},
		llmtest.Turn{Text: "完成"},
	)
	sink := &memSink{}
	res, sess, _ := startRun(t, fake, Config{Model: "fake", ContextWindow: smallWindow}, Options{}, sink)

	if res.Status != StatusCompleted || res.Output != "完成" {
		t.Fatalf("压缩后重试应成功: %+v", res)
	}
	if res.Turns != 5 {
		t.Errorf("重试发生在同一轮之内，不应多算轮数（4 轮工具调用加 1 轮最终回答）: %+v", res)
	}
	// 模型一共被请求 7 次：四次正常、一次被拒绝、一次生成摘要、一次重试成功。
	if fake.Calls() != 7 {
		t.Fatalf("模型应被请求 7 次，实际 %d", fake.Calls())
	}
	// 重试的那次请求里，较早的对话已经被摘要替换。
	last := fake.Requests()[6].Messages
	if len(last) == 0 || !strings.Contains(last[0].Content, "此前的摘要") {
		t.Errorf("重试时应发送压缩之后的对话: %+v", last)
	}
	if n := countEvent(t, sink, events.TypeCompacted); n != 1 {
		t.Errorf("应发出一次压缩事件，实际 %d 次", n)
	}
	if n := countEvent(t, sink, events.TypeTurnStarted); n != 5 {
		t.Errorf("重试不应另起一轮，应有 5 次轮开始事件，实际 %d 次", n)
	}
	entries, _ := sess.Entries()
	rep, err := session.Analyze(entries)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Compactions != 1 || rep.Turns != 5 {
		t.Errorf("统计报告里应有 1 次压缩、5 轮: %+v", rep)
	}
}

// 压缩之后仍然放不下（放不下的就是最近这几条消息）：任务以失败结束，并说明原因。只重试一次。
func TestContextOverflowAfterCompactionFailsTheRun(t *testing.T) {
	fake := llmtest.New(
		listTurn("c1"), listTurn("c2"), listTurn("c3"), listTurn("c4"),
		llmtest.Turn{Err: overflow},
		llmtest.Turn{Text: "此前的摘要"},
		llmtest.Turn{Err: overflow},
	)
	res, _, _ := startRun(t, fake, Config{Model: "fake", ContextWindow: smallWindow}, Options{}, &memSink{})
	if res.Status != StatusFailed || res.Err == nil || !strings.Contains(res.Err.Error(), "压缩之后仍然放不下") {
		t.Fatalf("压缩后仍放不下应以失败结束并说明原因: %+v", res)
	}
	if fake.Calls() != 7 {
		t.Errorf("应只重试一次，模型被请求 7 次，实际 %d", fake.Calls())
	}
}

// 对话太短、没有可以压缩的部分时，不做无谓的压缩请求，直接以失败结束并说明原因。
func TestContextOverflowWithoutCompactionPointFailsTheRun(t *testing.T) {
	fake := llmtest.New(
		llmtest.Turn{Err: overflow},
	)
	res, _, _ := startRun(t, fake, Config{Model: "fake", ContextWindow: smallWindow}, Options{}, &memSink{})
	if res.Status != StatusFailed || res.Err == nil || !strings.Contains(res.Err.Error(), "无法再压缩") {
		t.Fatalf("无法压缩时应以失败结束并说明原因: %+v", res)
	}
	if fake.Calls() != 1 {
		t.Errorf("不应发出压缩请求，模型被请求 %d 次", fake.Calls())
	}
}

// 补救性的压缩也是一次模型请求：额度不够时不发这次请求，任务以额度用尽停下。
func TestRecoveryCompactionRespectsBudget(t *testing.T) {
	fake := llmtest.New(
		listTurn("c1"), listTurn("c2"), listTurn("c3"), listTurn("c4"),
		llmtest.Turn{Err: overflow},
	)
	opts := Options{}
	opts.Budget = BudgetFunc(func(_ context.Context, est Estimate) error {
		if est.Kind == RequestCompaction {
			return fmt.Errorf("loop: 额度不够生成摘要: %w", ErrQuotaExhausted)
		}
		return nil
	})
	sink := &memSink{}
	res, _, _ := startRun(t, fake, Config{Model: "fake", ContextWindow: smallWindow}, opts, sink)
	if res.Status != StatusQuotaExhausted || !errors.Is(res.Err, ErrQuotaExhausted) {
		t.Fatalf("额度不够时应以额度用尽停下: %+v", res)
	}
	if fake.Calls() != 5 || countEvent(t, sink, events.TypeRunStopped) != 1 {
		t.Errorf("不应发出压缩请求，也不应重试: 请求 %d 次", fake.Calls())
	}
}

// 其他的请求错误（不是放不下）照旧让任务以失败结束，不触发压缩。
func TestOtherRequestErrorsDoNotTriggerCompaction(t *testing.T) {
	fake := llmtest.New(
		listTurn("c1"), listTurn("c2"), listTurn("c3"), listTurn("c4"),
		llmtest.Turn{Err: errors.New("推理服务返回 401: 密钥无效")},
		llmtest.Turn{Text: "此前的摘要"},
	)
	sink := &memSink{}
	// 窗口给足：这条测试只关心"不是放不下的错误"，对话本身不应大到触发按期压缩。
	res, _, _ := startRun(t, fake, Config{Model: "fake", ContextWindow: 200000}, Options{}, sink)
	if res.Status != StatusFailed || !strings.Contains(res.Err.Error(), "密钥无效") {
		t.Fatalf("普通错误应以失败结束: %+v", res)
	}
	if fake.Calls() != 5 || countEvent(t, sink, events.TypeCompacted) != 0 {
		t.Errorf("不应压缩也不应重试: 请求 %d 次", fake.Calls())
	}
}

// 对话还很短就放不下（配置的窗口比模型实际的大得多）：按保留量找不到切点时，
// 把最后一组之前的全部换成摘要，只保留最后一组。
func TestContextOverflowOnShortConversationKeepsOnlyTheLastGroup(t *testing.T) {
	fake := llmtest.New(
		listTurn("c1"), listTurn("c2"),
		llmtest.Turn{Err: overflow},
		llmtest.Turn{Text: "此前的摘要"},
		llmtest.Turn{Text: "完成"},
	)
	res, _, _ := startRun(t, fake, Config{Model: "fake"}, Options{}, &memSink{})
	if res.Status != StatusCompleted || res.Output != "完成" {
		t.Fatalf("对话很短时也应能压缩后重试: %+v", res)
	}
	if fake.Calls() != 5 {
		t.Fatalf("模型应被请求 5 次，实际 %d", fake.Calls())
	}
	last := fake.Requests()[4].Messages
	if len(last) != 3 || !strings.Contains(last[0].Content, "此前的摘要") || len(last[1].ToolCalls) != 1 || last[2].Role != llm.RoleTool {
		t.Errorf("重试时应只带摘要和最后一组: %+v", last)
	}
}
