package loop

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/sakura5215/codeyard/internal/events"
	"github.com/sakura5215/codeyard/internal/harness/sandbox"
	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/harness/tools"
	"github.com/sakura5215/codeyard/internal/llm"
	"github.com/sakura5215/codeyard/internal/llm/llmtest"
)

// memSink 把事件按顺序存进内存。
type memSink struct {
	mu     sync.Mutex
	events []events.Event
}

func (s *memSink) Emit(_ context.Context, ev events.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, ev)
	return nil
}

func (s *memSink) types() []events.Type {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]events.Type, len(s.events))
	for i, e := range s.events {
		out[i] = e.Type
	}
	return out
}

// failSink 让某个种类的事件输出失败。
type failSink struct{ fail events.Type }

func (s *failSink) Emit(_ context.Context, ev events.Event) error {
	if ev.Type == s.fail {
		return errors.New("kafka down")
	}
	return nil
}

func testRegistry(t *testing.T) *tools.Registry {
	t.Helper()
	reg := tools.NewRegistry()
	if err := tools.RegisterBuiltin(reg); err != nil {
		t.Fatal(err)
	}
	return reg
}

func testWorkspace(t *testing.T) sandbox.Workspace {
	t.Helper()
	ws, err := sandbox.NewLocalBackend(t.TempDir()).Prepare(context.Background(), "t", sandbox.WorkspaceSpec{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ws.Close(context.Background()) })
	return ws
}

func newHarness(t *testing.T, provider llm.Provider, cfg Config, sink events.Sink) *Harness {
	t.Helper()
	return New(cfg, provider, testRegistry(t), sink, Options{Logger: slog.New(slog.DiscardHandler)})
}

var startPayload = session.StartPayload{Instruction: "在 notes.txt 里写一行 hello，然后读出来确认", Model: "fake"}

func TestStartRunsToolLoopToEnd(t *testing.T) {
	ctx := context.Background()
	fake := llmtest.New(
		llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("c1", "write_file", map[string]string{"path": "notes.txt", "content": "hello"})}},
		llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("c2", "read_file", map[string]string{"path": "notes.txt"})}},
		llmtest.Turn{Text: "已写入并确认。"},
	)
	sink := &memSink{}
	h := newHarness(t, fake, Config{Model: "fake"}, sink)
	sess, err := session.Open(t.TempDir(), "task-1")
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	ws := testWorkspace(t)

	res, err := h.Start(ctx, "task-1", sess, ws, startPayload)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if res.Status != StatusCompleted || res.Output != "已写入并确认。" || res.Turns != 3 {
		t.Errorf("运行结果不对: %+v", res)
	}
	if res.Usage.PromptTokens <= 0 {
		t.Errorf("应累计用量: %+v", res.Usage)
	}

	// 模型第二次请求时应看到第一次的工具调用和结果。
	reqs := fake.Requests()
	if len(reqs) != 3 {
		t.Fatalf("模型应被请求 3 次，实际 %d", len(reqs))
	}
	second := reqs[1].Messages
	if len(second) != 3 || second[1].ToolCalls[0].Name != "write_file" || second[2].Role != llm.RoleTool || !strings.Contains(second[2].Content, "已写入") {
		t.Errorf("第二次请求的消息不对: %+v", second)
	}
	if len(reqs[0].Tools) != 5 || reqs[0].System == "" || reqs[0].Messages[0].Content != startPayload.Instruction {
		t.Errorf("第一次请求应带系统提示词、5 个工具和任务指令: %+v", reqs[0])
	}

	want := []events.Type{
		events.TypeTurnStarted, events.TypeToolCalled, events.TypeToolFinished, events.TypeTurnCompleted,
		events.TypeTurnStarted, events.TypeToolCalled, events.TypeToolFinished, events.TypeTurnCompleted,
		events.TypeTurnStarted, events.TypeTextDelta, events.TypeTurnCompleted, events.TypeRunFinished,
	}
	if got := sink.types(); !equalTypes(got, want) {
		t.Errorf("事件顺序不对:\n得到 %v\n期望 %v", got, want)
	}
	for i, e := range sink.events {
		if e.Seq != i+1 || e.TaskID != "task-1" {
			t.Fatalf("事件序号应从 1 连续递增，第 %d 个是 %+v", i, e)
		}
	}
	data, _ := ws.ReadFile(ctx, "notes.txt")
	if string(data) != "hello" {
		t.Errorf("工具应实际写入文件: %q", data)
	}

	entries, _ := sess.Entries()
	kinds := make([]session.Kind, len(entries))
	for i, e := range entries {
		kinds[i] = e.Kind
	}
	wantKinds := []session.Kind{
		session.KindStart, session.KindUserMessage,
		session.KindAssistantMessage, session.KindToolResult,
		session.KindAssistantMessage, session.KindToolResult,
		session.KindAssistantMessage, session.KindRunEnd,
	}
	if len(kinds) != len(wantKinds) {
		t.Fatalf("日志应有 %d 条记录，实际 %d: %v", len(wantKinds), len(kinds), kinds)
	}
	for i := range kinds {
		if kinds[i] != wantKinds[i] {
			t.Fatalf("记录顺序不对:\n得到 %v\n期望 %v", kinds, wantKinds)
		}
	}

	// 每条记录带着它所属的轮数和用量。
	var first session.AssistantMessagePayload
	if err := json.Unmarshal(entries[2].Payload, &first); err != nil {
		t.Fatal(err)
	}
	if first.Turn != 1 || first.Usage == nil || first.Usage.PromptTokens <= 0 {
		t.Errorf("助手消息应记下轮数、用量和耗时: %+v", first)
	}
	var tool session.ToolResultPayload
	if err := json.Unmarshal(entries[3].Payload, &tool); err != nil {
		t.Fatal(err)
	}
	if tool.Turn != 1 || tool.Name != "write_file" || tool.Tokens <= 0 || tool.Took <= 0 {
		t.Errorf("工具结果应记下轮数、规模和耗时: %+v", tool)
	}
	var end session.RunEndPayload
	if err := json.Unmarshal(entries[len(entries)-1].Payload, &end); err != nil {
		t.Fatal(err)
	}
	if end.Status != string(StatusCompleted) || end.Output != "已写入并确认。" || end.Turns != 3 || end.Usage.PromptTokens != res.Usage.PromptTokens {
		t.Errorf("结束记录不对: %+v", end)
	}
	var start session.StartPayload
	if err := json.Unmarshal(entries[0].Payload, &start); err != nil {
		t.Fatal(err)
	}
	if start.HarnessVersion != Version || start.ContextWindow <= 0 {
		t.Errorf("开始记录应记下 harness 版本和上下文窗口: %+v", start)
	}

	// 统计报告能从日志里算出每一轮的上下文大小和工具占用。
	rep, err := session.Analyze(entries)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Turns != 3 || len(rep.Context) != 3 || rep.Context[0] <= 0 || rep.ToolCalls["write_file"] != 1 || rep.ToolTokens["read_file"] <= 0 {
		t.Errorf("统计报告不对: %+v", rep)
	}

	// 已经开始过的任务不能再次 Start。
	if _, err := h.Start(ctx, "task-1", sess, ws, startPayload); err == nil {
		t.Errorf("重复 Start 应报错")
	}
}

func TestDeniedToolIsReportedToModel(t *testing.T) {
	ctx := context.Background()
	fake := llmtest.New(
		llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("c1", "run_command", map[string]string{"command": "rm -rf /"})}},
		llmtest.Turn{Text: "明白了，我换一种做法。"},
	)
	sink := &memSink{}
	h := newHarness(t, fake, Config{Model: "fake"}, sink)
	sess, _ := session.Open(t.TempDir(), "task-2")
	defer sess.Close()

	res, err := h.Start(ctx, "task-2", sess, testWorkspace(t), startPayload)
	if err != nil || res.Status != StatusCompleted {
		t.Fatalf("被拒绝不应终止任务: %+v %v", res, err)
	}
	second := fake.Requests()[1].Messages
	if !strings.Contains(second[2].Content, "操作被拒绝") {
		t.Errorf("模型应看到拒绝原因: %q", second[2].Content)
	}
	var found bool
	for _, ev := range sink.events {
		if ev.Type != events.TypeToolFinished {
			continue
		}
		found = true
		var p events.ToolFinishedPayload
		if err := ev.Decode(&p); err != nil || !p.Denied || p.Err == "" || p.CallID != "c1" {
			t.Errorf("工具结束事件应标明被拒绝: %+v %v", p, err)
		}
	}
	if !found {
		t.Errorf("应发出工具结束事件: %v", sink.types())
	}
	entries, _ := sess.Entries()
	var tr session.ToolResultPayload
	if err := json.Unmarshal(entries[3].Payload, &tr); err != nil {
		t.Fatal(err)
	}
	if !tr.Denied || tr.Err == "" {
		t.Errorf("日志里的工具结果应标明被拒绝: %+v", tr)
	}
}

func TestResumeFillsInterruptedCalls(t *testing.T) {
	ctx := context.Background()
	sess, err := session.Open(t.TempDir(), "task-3")
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	// 模拟上次运行：模型要求写文件，进程在写入前就退出了。
	for _, p := range []struct {
		kind    session.Kind
		payload any
	}{
		{session.KindStart, startPayload},
		{session.KindUserMessage, session.UserMessagePayload{Content: startPayload.Instruction}},
		{session.KindAssistantMessage, session.AssistantMessagePayload{Message: llm.Message{
			Role: llm.RoleAssistant, ToolCalls: []llm.ToolCall{{ID: "c1", Name: "write_file", Args: []byte(`{"path":"a.txt","content":"x"}`)}},
		}}},
	} {
		if _, err := sess.Append(ctx, p.kind, p.payload); err != nil {
			t.Fatal(err)
		}
	}
	fake := llmtest.New(llmtest.Turn{Text: "已核实，继续。"})
	sink := &memSink{}
	h := newHarness(t, fake, Config{Model: "fake"}, sink)

	res, err := h.Resume(ctx, "task-3", sess, testWorkspace(t))
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if res.Status != StatusCompleted || res.Turns != 2 {
		t.Errorf("恢复结果不对: %+v", res)
	}
	first := fake.Requests()[0].Messages
	if len(first) != 3 || !strings.Contains(first[2].Content, "中断") || first[2].ToolCallID != "c1" {
		t.Errorf("模型应看到中断说明: %+v", first)
	}
	entries, _ := sess.Entries()
	// 恢复时补上的工具结果排在模型的新回复之前，最后是这次运行的结束记录。
	if len(entries) != 6 || entries[5].Kind != session.KindRunEnd {
		t.Fatalf("恢复后的日志不对: %v", kinds(entries))
	}
	var tr session.ToolResultPayload
	if entries[3].Kind != session.KindToolResult {
		t.Fatalf("恢复时应先补一条工具结果: %+v", entries[3])
	}
	if err := json.Unmarshal(entries[3].Payload, &tr); err != nil {
		t.Fatal(err)
	}
	if !tr.Interrupted {
		t.Errorf("中断说明应带标记: %+v", tr)
	}
}

func TestFailuresAndStops(t *testing.T) {
	ctx := context.Background()

	t.Run("模型出错", func(t *testing.T) {
		fake := llmtest.New(llmtest.Turn{Err: errors.New("model down")})
		sink := &memSink{}
		h := newHarness(t, fake, Config{Model: "fake"}, sink)
		sess, _ := session.Open(t.TempDir(), "f1")
		defer sess.Close()
		res, err := h.Start(ctx, "f1", sess, testWorkspace(t), startPayload)
		if err != nil || res.Status != StatusFailed || res.Err == nil {
			t.Fatalf("应返回失败: %+v %v", res, err)
		}
		if last := sink.types(); last[len(last)-1] != events.TypeRunFailed {
			t.Errorf("最后应发出运行失败事件: %v", last)
		}
	})

	t.Run("达到最大轮数", func(t *testing.T) {
		fake := llmtest.New(llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("c", "list_dir", nil)}})
		sink := &memSink{}
		h := newHarness(t, fake, Config{Model: "fake", MaxTurns: 2}, sink)
		sess, _ := session.Open(t.TempDir(), "f2")
		defer sess.Close()
		res, _ := h.Start(ctx, "f2", sess, testWorkspace(t), startPayload)
		if res.Status != StatusMaxTurns || res.Turns != 2 {
			t.Errorf("应因轮数上限停下: %+v", res)
		}
	})

	t.Run("外部取消", func(t *testing.T) {
		calls := 0
		control := ControlFunc(func(context.Context) (bool, error) {
			calls++
			return calls >= 2, nil
		})
		fake := llmtest.New(llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("c", "list_dir", nil)}})
		sink := &memSink{}
		h := New(Config{Model: "fake"}, fake, testRegistry(t), sink, Options{Control: control, Logger: slog.New(slog.DiscardHandler)})
		sess, _ := session.Open(t.TempDir(), "f3")
		defer sess.Close()
		res, _ := h.Start(ctx, "f3", sess, testWorkspace(t), startPayload)
		if res.Status != StatusCancelled || res.Turns != 1 {
			t.Errorf("应在外部取消后停下: %+v", res)
		}
		if last := sink.types(); last[len(last)-1] != events.TypeRunCancelled {
			t.Errorf("最后应发出取消事件: %v", last)
		}
	})

	t.Run("上下文取消", func(t *testing.T) {
		cancelCtx, cancel := context.WithCancel(context.Background())
		cancel()
		h := newHarness(t, llmtest.New(llmtest.Turn{Text: "x"}), Config{Model: "fake"}, &memSink{})
		sess, _ := session.Open(t.TempDir(), "f4")
		defer sess.Close()
		res, _ := h.Start(cancelCtx, "f4", sess, testWorkspace(t), startPayload)
		if res.Status != StatusCancelled {
			t.Errorf("上下文取消后应停下: %+v", res)
		}
	})

	t.Run("事件输出失败不影响任务", func(t *testing.T) {
		fake := llmtest.New(llmtest.Turn{Text: "done"})
		h := newHarness(t, fake, Config{Model: "fake"}, &failSink{fail: events.TypeRunFinished})
		sess, _ := session.Open(t.TempDir(), "f5")
		defer sess.Close()
		res, err := h.Start(ctx, "f5", sess, testWorkspace(t), startPayload)
		if err != nil || res.Status != StatusCompleted {
			t.Errorf("事件输出失败不应让任务失败: %+v %v", res, err)
		}
	})
}

func TestCompactionWhenContextIsFull(t *testing.T) {
	ctx := context.Background()
	// 窗口 400：超过 200 个 token 触发压缩；摘要请求本身也走这个假模型，占第 4 个脚本位置。
	fake := llmtest.New(
		llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("c1", "write_file", map[string]string{"path": "big.txt", "content": strings.Repeat("a", 1500)})}},
		llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("c2", "read_file", map[string]string{"path": "big.txt"})}},
		llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("c3", "list_dir", nil)}},
		llmtest.Turn{Text: "SUMMARY"},
		llmtest.Turn{Text: "done"},
	)
	sink := &memSink{}
	h := newHarness(t, fake, Config{Model: "fake", ContextWindow: 400}, sink)
	sess, _ := session.Open(t.TempDir(), "c1")
	defer sess.Close()

	res, err := h.Start(ctx, "c1", sess, testWorkspace(t), startPayload)
	if err != nil || res.Status != StatusCompleted {
		t.Fatalf("运行应完成: %+v %v", res, err)
	}
	types := sink.types()
	found := false
	for _, ty := range types {
		if ty == events.TypeCompacted {
			found = true
		}
	}
	if !found {
		t.Fatalf("应触发压缩，事件: %v", types)
	}
	// 压缩事件带上生成摘要那次请求的用量，计费据此入账。
	for _, ev := range sink.events {
		if ev.Type != events.TypeCompacted {
			continue
		}
		var p events.CompactedPayload
		if err := ev.Decode(&p); err != nil {
			t.Fatal(err)
		}
		if p.Cost == nil || p.Cost.PromptTokens == 0 || p.Cost.CompletionTokens != int64(len("SUMMARY")) {
			t.Errorf("压缩事件应带摘要请求的用量: %+v", p.Cost)
		}
	}
	// 压缩之后的请求应以摘要开头。
	reqs := fake.Requests()
	last := reqs[len(reqs)-1].Messages
	if !strings.Contains(last[0].Content, "SUMMARY") || len(last) < 3 {
		t.Errorf("压缩后的对话应以摘要开头并保留最近的消息: %+v", last)
	}
	entries, _ := sess.Entries()
	state, err := session.Replay(entries)
	if err != nil || !strings.Contains(state.Messages[0].Content, "SUMMARY") {
		t.Errorf("重放日志应得到同样的对话: %+v %v", state.Messages, err)
	}
}

// TestResumeOnCompletedTaskSkipsModel 覆盖两种情况：进程崩溃在模型给出最终回答之后、
// 写结束记录之前；以及结束记录已经写好。
func TestResumeOnCompletedTaskSkipsModel(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		lastRun bool
	}{
		{"有结束记录", true},
		{"没有结束记录", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sess, err := session.Open(t.TempDir(), "done")
			if err != nil {
				t.Fatal(err)
			}
			defer sess.Close()
			sess.Append(ctx, session.KindStart, startPayload)
			sess.Append(ctx, session.KindUserMessage, session.UserMessagePayload{Content: startPayload.Instruction})
			sess.Append(ctx, session.KindAssistantMessage, session.AssistantMessagePayload{
				Message: llm.Message{Role: llm.RoleAssistant, Content: "任务完成。"},
				Usage:   &llm.Usage{PromptTokens: 100, CompletionTokens: 5},
			})
			if tc.lastRun {
				sess.Append(ctx, session.KindRunEnd, session.RunEndPayload{Status: string(StatusCompleted), Output: "任务完成。"})
			}
			fake := llmtest.New(llmtest.Turn{Text: "又回答了一遍"})
			h := newHarness(t, fake, Config{Model: "fake"}, &memSink{})

			res, err := h.Resume(ctx, "done", sess, testWorkspace(t))
			if err != nil {
				t.Fatalf("Resume: %v", err)
			}
			if !res.Resumed || res.Status != StatusCompleted || res.Output != "任务完成。" || res.Turns != 1 || res.Usage.PromptTokens != 100 {
				t.Errorf("应直接返回已有结果: %+v", res)
			}
			if n := len(fake.Requests()); n != 0 {
				t.Errorf("任务已完成时不应再请求模型，实际请求了 %d 次", n)
			}
			entries, _ := sess.Entries()
			// 没有结束记录时补写一条，所以两种情况下末尾都是结束记录。
			if last := entries[len(entries)-1]; last.Kind != session.KindRunEnd || (!tc.lastRun && len(entries) != 4) || (tc.lastRun && len(entries) != 5) {
				t.Errorf("恢复后末尾应有结束记录: %v", kinds(entries))
			}
		})
	}
}

func TestResumeStopsWhenLogCannotBeWritten(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	sess, _ := session.Open(root, "broken")
	sess.Append(ctx, session.KindStart, startPayload)
	sess.Append(ctx, session.KindUserMessage, session.UserMessagePayload{Content: startPayload.Instruction})
	sess.Append(ctx, session.KindAssistantMessage, session.AssistantMessagePayload{Message: llm.Message{
		Role: llm.RoleAssistant, ToolCalls: []llm.ToolCall{{ID: "c1", Name: "list_dir", Args: []byte(`{}`)}},
	}})
	sess.Close() // 模拟磁盘故障：日志写不进去。

	fake := llmtest.New(llmtest.Turn{Text: "继续"})
	h := newHarness(t, fake, Config{Model: "fake"}, &memSink{})
	res, err := h.Resume(ctx, "broken", sess, testWorkspace(t))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != StatusFailed || res.Err == nil {
		t.Errorf("日志写不进去时任务应失败: %+v", res)
	}
	if n := len(fake.Requests()); n != 0 {
		t.Errorf("日志写不进去时不应把结果交给模型，实际请求了 %d 次", n)
	}
}

func kinds(entries []session.Entry) []session.Kind {
	out := make([]session.Kind, len(entries))
	for i, e := range entries {
		out[i] = e.Kind
	}
	return out
}

func equalTypes(a, b []events.Type) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
