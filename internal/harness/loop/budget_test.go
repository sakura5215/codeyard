package loop

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/sakura5215/codeyard/internal/events"
	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/llm"
	"github.com/sakura5215/codeyard/internal/llm/llmtest"
)

// 额度检查发生在每次请求模型之前：检查不通过时这次请求不发出，任务停下。
// 三种情况：额度不够（任务以"额度用尽"停下，发的是"中途停下"事件）、检查本身出错（任务以失败结束，发的是"出错结束"事件）、
// 额度够（正常请求）。
func TestBudgetCheckRunsBeforeEachRequest(t *testing.T) {
	ctx := context.Background()
	script := []llmtest.Turn{
		{ToolCalls: []llm.ToolCall{llmtest.Call("c1", "list_dir", nil)}},
		{ToolCalls: []llm.ToolCall{llmtest.Call("c2", "list_dir", nil)}},
		{Text: "完成"},
	}
	cases := []struct {
		name     string
		allow    int           // 前多少次检查放行
		err      error         // 不放行时返回的错误
		status   Status        // 期望的结束方式
		requests int           // 期望的模型请求次数
		types    []events.Type // 第三个请求之前应有的事件序列
	}{
		{name: "第一次就不够", allow: 0, err: ErrQuotaExhausted, status: StatusQuotaExhausted, requests: 0,
			types: []events.Type{events.TypeTurnStarted, events.TypeRunStopped}},
		{name: "第二轮之前不够", allow: 1, err: ErrQuotaExhausted, status: StatusQuotaExhausted, requests: 1,
			types: []events.Type{events.TypeTurnStarted, events.TypeToolCalled, events.TypeToolFinished, events.TypeTurnCompleted, events.TypeTurnStarted, events.TypeRunStopped}},
		{name: "检查本身出错", allow: 1, err: errors.New("数据库不可用"), status: StatusFailed, requests: 1,
			types: []events.Type{events.TypeTurnStarted, events.TypeToolCalled, events.TypeToolFinished, events.TypeTurnCompleted, events.TypeTurnStarted, events.TypeRunFailed}},
		{name: "一直够用", allow: 3, status: StatusCompleted, requests: 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := llmtest.New(script...)
			sink := &memSink{}
			checked := 0
			opts := Options{Logger: slog.New(slog.DiscardHandler)}
			opts.Budget = BudgetFunc(func(_ context.Context, est Estimate) error {
				checked++
				// 检查拿到的是这次请求的预估规模：输入和输出都大于零。
				if est.Kind != RequestModel || est.PromptTokens <= 0 || est.OutputTokens <= 0 {
					t.Errorf("额度检查应拿到这次请求的预估规模: %+v", est)
				}
				if checked <= tc.allow {
					return nil
				}
				return tc.err
			})
			h := New(Config{Model: "fake"}, fake, testRegistry(t), sink, opts)
			sess, err := session.Open(t.TempDir(), "task")
			if err != nil {
				t.Fatal(err)
			}
			defer sess.Close()
			res, err := h.Start(ctx, "task", sess, testWorkspace(t), startPayload)
			if err != nil {
				t.Fatal(err)
			}
			if res.Status != tc.status {
				t.Errorf("结束方式应为 %s，实际 %s（%v）", tc.status, res.Status, res.Err)
			}
			if n := fake.Calls(); n != tc.requests {
				t.Errorf("模型应被请求 %d 次，实际 %d 次", tc.requests, n)
			}
			if checked != tc.requests+1 && tc.err != nil {
				t.Errorf("额度应被检查 %d 次，实际 %d 次", tc.requests+1, checked)
			}
			if tc.types != nil && !equalTypes(sink.types(), tc.types) {
				t.Errorf("事件序列不对:\n期望 %v\n实际 %v", tc.types, sink.types())
			}
		})
	}
}

// 压缩上下文也要请求模型生成摘要，同样先检查额度：额度不够时任务停下，
// 不会发出摘要请求，也不会带着超长的上下文继续请求模型。
func TestCompactionIsBudgeted(t *testing.T) {
	ctx := context.Background()
	// 窗口 400：第三轮的输入带上大文件的内容之后超过 200 个 token，第四轮开始之前触发压缩。
	fake := llmtest.New(
		llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("c1", "write_file", map[string]string{"path": "big.txt", "content": strings.Repeat("a", 1500)})}},
		llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("c2", "read_file", map[string]string{"path": "big.txt"})}},
		llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("c3", "list_dir", nil)}},
		llmtest.Turn{Text: "SUMMARY"},
	)
	sink := &memSink{}
	var kinds []RequestKind
	opts := Options{Logger: slog.New(slog.DiscardHandler)}
	opts.Budget = BudgetFunc(func(_ context.Context, est Estimate) error {
		kinds = append(kinds, est.Kind)
		if est.Kind == RequestCompaction {
			// 摘要请求的输入是待压缩的那段对话，规模已经算出来了。
			if est.PromptTokens <= 0 {
				t.Errorf("摘要请求的预估规模应有输入 token: %+v", est)
			}
			return fmt.Errorf("%w", ErrQuotaExhausted)
		}
		return nil
	})
	h := New(Config{Model: "fake", ContextWindow: 400}, fake, testRegistry(t), sink, opts)
	sess, err := session.Open(t.TempDir(), "task")
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	res, err := h.Start(ctx, "task", sess, testWorkspace(t), startPayload)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != StatusQuotaExhausted {
		t.Errorf("额度不够生成摘要时任务应以额度用尽结束，实际 %s（%v）", res.Status, res.Err)
	}
	if n := fake.Calls(); n != 3 {
		t.Errorf("前三轮正常请求，摘要请求不应发出：模型应被请求 3 次，实际 %d 次", n)
	}
	if len(kinds) != 4 || kinds[0] != RequestModel || kinds[1] != RequestModel || kinds[2] != RequestModel || kinds[3] != RequestCompaction {
		t.Errorf("检查顺序不对: %v", kinds)
	}
	for _, ty := range sink.types() {
		if ty == events.TypeCompacted {
			t.Error("额度不够时不应产生压缩事件")
		}
	}
}
