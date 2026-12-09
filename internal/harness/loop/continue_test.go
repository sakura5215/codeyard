package loop

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/sakura5215/codeyard/internal/harness/sandbox"
	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/llm"
	"github.com/sakura5215/codeyard/internal/llm/llmtest"
)

// 本文件验证"用户接着上一次的结果继续提要求"：之前的对话和文件都要接上，模型不能从头再来。

// runQuotaOut 跑一个因额度用尽而停下的任务：模型要求写文件，工具执行完之后第二次请求发不出去。
// 它把任务的对话写进 root 下的会话日志，并在工作区里留下写好的文件。
func runQuotaOut(t *testing.T, ctx context.Context, root string, ws sandbox.Workspace) {
	t.Helper()
	fake := llmtest.New(
		llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("c1", "write_file", map[string]string{"path": "notes.txt", "content": "hello"})}},
		llmtest.Turn{Text: "已写入并确认。"},
	)
	checked := 0
	h := New(Config{Model: "fake"}, fake, testRegistry(t), &memSink{}, Options{
		Logger: slog.New(slog.DiscardHandler),
		Budget: BudgetFunc(func(_ context.Context, _ Estimate) error {
			checked++
			if checked <= 1 {
				return nil
			}
			return ErrQuotaExhausted
		}),
	})
	sess, err := session.Open(root, "session-1")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sess.Close() })
	res, err := h.Start(ctx, "task-1", sess, ws, startPayload)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != StatusQuotaExhausted {
		t.Fatalf("第一个任务应因额度用尽停下，实际 %s（%v）", res.Status, res.Err)
	}
}

// 任务因额度用尽停下之后，用户充值回来说"继续"：模型看到的对话接着上一次的，
// 上一次写的文件还在，并且它知道上一次是为什么停下的。
func TestContinuePicksUpWhereTheLastRunStopped(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	backend := sandbox.NewLocalBackend(t.TempDir())
	ws, err := backend.Prepare(ctx, "session-1", sandbox.WorkspaceSpec{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ws.Close(ctx) })
	runQuotaOut(t, ctx, root, ws)

	// 上一次结束时工作区只是"结束运行"，文件保留着；下一个任务拿到的是同一个工作区。
	if err := ws.Release(ctx); err != nil {
		t.Fatal(err)
	}
	ws2, err := backend.Prepare(ctx, "session-1", sandbox.WorkspaceSpec{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ws2.Close(ctx) })
	if !ws2.Reused() {
		t.Fatal("下一个任务应沿用同一个工作区")
	}
	if data, err := ws2.ReadFile(ctx, "notes.txt"); err != nil || string(data) != "hello" {
		t.Fatalf("上一次写的文件应还在: %v %q", err, data)
	}

	sess, err := session.Open(root, "session-1")
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	fake := llmtest.New(
		llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("c2", "read_file", map[string]string{"path": "notes.txt"})}},
		llmtest.Turn{Text: "文件内容是 hello。"},
	)
	h := New(Config{Model: "fake"}, fake, testRegistry(t), &memSink{}, Options{Logger: slog.New(slog.DiscardHandler)})
	res, err := h.Continue(ctx, "task-2", sess, ws2, session.StartPayload{Instruction: "继续上一个回答的后续吧", Model: "fake"})
	if err != nil {
		t.Fatalf("Continue: %v", err)
	}
	if res.Status != StatusCompleted || res.Output != "文件内容是 hello。" || res.Turns != 2 {
		t.Errorf("继续运行的结果不对: %+v", res)
	}

	// 模型第一次请求看到的是：原始指令 → 上次的回复和工具结果 → 停止原因 → 用户这次的要求。
	msgs := fake.Requests()[0].Messages
	if len(msgs) != 5 {
		t.Fatalf("继续时模型应看到 5 条消息，实际 %d 条: %+v", len(msgs), msgs)
	}
	if msgs[0].Content != startPayload.Instruction || msgs[1].ToolCalls[0].Name != "write_file" || msgs[2].Role != llm.RoleTool {
		t.Errorf("之前的对话应原样保留: %+v", msgs)
	}
	if !strings.Contains(msgs[3].Content, "额度用尽") || msgs[3].Role != llm.RoleUser {
		t.Errorf("应有上一次停止原因的说明，实际 %+v", msgs[3])
	}
	if msgs[4].Content != "继续上一个回答的后续吧" {
		t.Errorf("用户这次的要求应是最后一条消息，实际 %+v", msgs[4])
	}

	// 会话日志：两个任务各有一条开始记录，都带自己的任务标识。
	entries, _ := sess.Entries()
	first, second := false, false
	for _, e := range entries {
		if e.Kind != session.KindStart {
			continue
		}
		var p session.StartPayload
		_ = json.Unmarshal(e.Payload, &p)
		first = first || p.TaskID == "task-1"
		second = second || p.TaskID == "task-2"
	}
	if !first || !second {
		t.Error("两个任务的开始记录都应带任务标识")
	}
	if started, err := session.StartedFor(entries, "task-2", "session-1"); err != nil || !started {
		t.Errorf("应能看出 task-2 已经开始: %v %v", started, err)
	}
	if started, err := session.StartedFor(entries, "task-3", "session-1"); err != nil || started {
		t.Errorf("task-3 还没有开始: %v %v", started, err)
	}
	// 这次运行的用量只算这次自己的两轮；会话日志里的累计用量接着之前的算。
	if res.Usage.PromptTokens <= 0 {
		t.Errorf("本次运行应有自己的用量: %+v", res.Usage)
	}
	var lastTotal llm.Usage
	for i := len(entries) - 1; i >= 0; i-- {
		if entries[i].Kind != session.KindAssistantMessage {
			continue
		}
		var p session.AssistantMessagePayload
		_ = json.Unmarshal(entries[i].Payload, &p)
		lastTotal = p.Total
		break
	}
	if lastTotal.PromptTokens <= res.Usage.PromptTokens {
		t.Errorf("日志里的累计用量应包含之前的任务: 累计 %d，本次 %d", lastTotal.PromptTokens, res.Usage.PromptTokens)
	}
}

// 上一次是正常完成的，之后用户再提新要求：不说停止原因，直接接着做。
func TestContinueAfterCompletedRunAddsNoStopNotice(t *testing.T) {
	ctx := context.Background()
	sess := interruptedLog(t, "session-2")
	defer sess.Close()
	fake := llmtest.New(llmtest.Turn{Text: "完成"})
	h := New(Config{Model: "fake"}, fake, testRegistry(t), nil, Options{Logger: slog.New(slog.DiscardHandler)})
	if _, err := h.Resume(ctx, "task-1", sess, testWorkspace(t)); err != nil {
		t.Fatal(err)
	}

	fake2 := llmtest.New(llmtest.Turn{Text: "改好了。"})
	h2 := New(Config{Model: "fake"}, fake2, testRegistry(t), nil, Options{Logger: slog.New(slog.DiscardHandler)})
	if _, err := h2.Continue(ctx, "task-2", sess, testWorkspace(t), session.StartPayload{Instruction: "把文件改短一些", Model: "fake"}); err != nil {
		t.Fatal(err)
	}
	msgs := fake2.Requests()[0].Messages
	if len(msgs) != 5 || msgs[4].Content != "把文件改短一些" {
		t.Fatalf("模型应看到之前的对话和这次的要求，实际 %+v", msgs)
	}
	for _, m := range msgs[3:4] {
		if strings.Contains(m.Content, "系统提示") {
			t.Errorf("上一次正常完成时不应有停止原因的说明: %+v", m)
		}
	}
}

// 会话还没有任何记录时不能"继续"，应当从头开始。
func TestContinueRequiresExistingSession(t *testing.T) {
	ctx := context.Background()
	sess, err := session.Open(t.TempDir(), "session-3")
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	h := New(Config{Model: "fake"}, llmtest.New(), testRegistry(t), nil, Options{Logger: slog.New(slog.DiscardHandler)})
	if _, err := h.Continue(ctx, "task-1", sess, testWorkspace(t), session.StartPayload{Instruction: "继续", Model: "fake"}); err == nil {
		t.Error("空会话上继续应报错")
	}
}
