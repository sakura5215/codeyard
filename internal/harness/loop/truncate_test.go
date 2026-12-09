package loop

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/sakura5215/codeyard/internal/events"
	"github.com/sakura5215/codeyard/internal/harness/sandbox"
	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/llm"
	"github.com/sakura5215/codeyard/internal/llm/llmtest"
)

// truncatedArgs 是一段被截断的工具参数：不是合法的 JSON。
var truncatedArgs = json.RawMessage(`{"path":"notes.txt","conte`)

// startRun 用给定的模型和参数从头运行一个任务，返回运行结果、会话日志和工作区。
func startRun(t *testing.T, provider llm.Provider, cfg Config, opts Options, sink *memSink) (RunResult, *session.Log, sandbox.Workspace) {
	t.Helper()
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	h := New(cfg, provider, testRegistry(t), sink, opts)
	sess, err := session.Open(t.TempDir(), "task-1")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sess.Close() })
	ws := testWorkspace(t)
	res, err := h.Start(context.Background(), "task-1", sess, ws, startPayload)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	return res, sess, ws
}

func readNotes(t *testing.T, ws sandbox.Workspace) string {
	t.Helper()
	data, err := ws.ReadFile(context.Background(), "notes.txt")
	if err != nil {
		return ""
	}
	return string(data)
}

// 模型的回复被截断时，它要求的工具调用一个都不执行：每个调用回一条说明，模型重新发起。
func TestTruncatedReplyDoesNotRunToolCalls(t *testing.T) {
	fake := llmtest.New(
		llmtest.Turn{Finish: llm.FinishLength, ToolCalls: []llm.ToolCall{
			llmtest.Call("c1", "write_file", map[string]string{"path": "notes.txt", "content": "hello"}),
			{ID: "c2", Name: "write_file", Args: truncatedArgs},
		}},
		llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("c3", "write_file", map[string]string{"path": "notes.txt", "content": "hello"})}},
		llmtest.Turn{Text: "已写入并确认。"},
	)
	sink := &memSink{}
	res, sess, ws := startRun(t, fake, Config{Model: "fake"}, Options{}, sink)

	if res.Status != StatusCompleted || res.Output != "已写入并确认。" || res.Turns != 3 {
		t.Fatalf("模型重新发起之后任务应正常完成: %+v", res)
	}
	// 第一轮被截断的那两次调用都没有碰文件：文件是第二轮写出来的。
	if got := readNotes(t, ws); got != "hello" {
		t.Errorf("文件内容不对: %q", got)
	}
	if fake.Calls() != 3 {
		t.Errorf("模型应被请求 3 次，实际 %d", fake.Calls())
	}

	// 第二次请求时，模型看到的是：被截断的回复（残缺的参数记成了空参数）和两条"没有执行"的说明。
	reqs := fake.Requests()
	second := reqs[1].Messages
	if len(second) != 4 {
		t.Fatalf("第二次请求应有 4 条消息，实际 %d: %+v", len(second), second)
	}
	if second[1].Role != llm.RoleAssistant || len(second[1].ToolCalls) != 2 || string(second[1].ToolCalls[1].Args) != "{}" {
		t.Errorf("被截断的回复里残缺的参数应记成空参数: %+v", second[1])
	}
	for i := 2; i <= 3; i++ {
		call := second[1].ToolCalls[i-2]
		if second[i].Role != llm.RoleTool || second[i].ToolCallID != call.ID || !strings.Contains(second[i].Content, "没有执行") {
			t.Errorf("每个没有执行的调用都应有对应的说明: %+v", second[i])
		}
	}
	// 之后每次请求都能正常发出：对话里的内容都是推理服务能接受的。
	for _, req := range reqs {
		for _, m := range req.Messages {
			for _, c := range m.ToolCalls {
				if !json.Valid(c.Args) {
					t.Errorf("对话里不应有残缺的工具参数: %s", c.Args)
				}
			}
		}
	}

	// 进度里能看到这两个调用没有执行，以及原因。
	var skipped int
	for _, e := range sink.events {
		if e.Type != events.TypeToolFinished {
			continue
		}
		var p events.ToolFinishedPayload
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			t.Fatal(err)
		}
		if p.CallID == "c1" || p.CallID == "c2" {
			if p.Err == "" {
				t.Errorf("进度里应说明这次调用没有执行: %+v", p)
			}
			skipped++
		}
	}
	if skipped != 2 {
		t.Errorf("应有 2 个工具结果显示为没有执行，实际 %d", skipped)
	}

	// 日志记下了这次回复被截断，以及哪些调用没有执行；统计里能数出来。
	entries, _ := sess.Entries()
	var assistant session.AssistantMessagePayload
	if err := json.Unmarshal(entries[2].Payload, &assistant); err != nil {
		t.Fatal(err)
	}
	if !assistant.Truncated || assistant.Turn != 1 {
		t.Errorf("第一轮的回复应记为被截断: %+v", assistant)
	}
	for _, idx := range []int{3, 4} {
		var tool session.ToolResultPayload
		if err := json.Unmarshal(entries[idx].Payload, &tool); err != nil {
			t.Fatal(err)
		}
		if !tool.Skipped || tool.Err == "" {
			t.Errorf("第 %d 条记录应是没有执行的工具结果: %+v", idx, tool)
		}
	}
	rep, err := session.Analyze(entries)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Turns != 3 || rep.TruncatedReplies != 1 || rep.ToolCalls["write_file"] != 3 {
		t.Errorf("统计报告不对: %+v", rep)
	}

	// 从日志恢复出来的对话和运行时一致：残缺的参数同样记成了空参数，没有等着结果的调用。
	state, err := session.Replay(entries)
	if err != nil {
		t.Fatal(err)
	}
	if string(state.Messages[1].ToolCalls[1].Args) != "{}" || len(state.Pending) != 0 {
		t.Errorf("重放结果不对: %+v", state.Messages[1])
	}
}

// 回复被截断、没有工具调用时，不能当成任务完成：告诉模型接着说完。
func TestTruncatedFinalReplyIsNotCompletion(t *testing.T) {
	fake := llmtest.New(
		llmtest.Turn{Text: "前半段", Finish: llm.FinishLength},
		llmtest.Turn{Text: "后半段"},
	)
	res, _, _ := startRun(t, fake, Config{Model: "fake"}, Options{}, &memSink{})
	if res.Status != StatusCompleted || res.Output != "后半段" || res.Turns != 2 {
		t.Fatalf("模型应接着把话说完: %+v", res)
	}
	second := fake.Requests()[1].Messages
	if len(second) != 3 || second[1].Content != "前半段" || second[2].Role != llm.RoleUser || !strings.Contains(second[2].Content, "输出长度") {
		t.Errorf("第二次请求应带上被截断的回复和一条说明: %+v", second)
	}
}

// 回复一开始就被截断，什么内容都没有：对话里不记助手消息，只记一条说明。
func TestTruncatedEmptyReplyLeavesNoEmptyAssistantMessage(t *testing.T) {
	fake := llmtest.New(
		llmtest.Turn{Finish: llm.FinishLength},
		llmtest.Turn{Text: "完成"},
	)
	res, sess, _ := startRun(t, fake, Config{Model: "fake"}, Options{}, &memSink{})
	if res.Status != StatusCompleted || res.Output != "完成" {
		t.Fatalf("运行结果不对: %+v", res)
	}
	second := fake.Requests()[1].Messages
	if len(second) != 2 || second[1].Role != llm.RoleUser || !strings.Contains(second[1].Content, "输出长度") {
		t.Errorf("第二次请求只应有任务指令和一条说明: %+v", second)
	}
	entries, _ := sess.Entries()
	if len(entries) < 3 || entries[2].Kind != session.KindNotice {
		t.Errorf("什么都没有的回复之后应只记一条说明: %+v", entries)
	}
}

// 连续几次都被截断，说明这样下去没有进展：任务以失败结束，并说明原因。
func TestRepeatedlyTruncatedRepliesFailTheRun(t *testing.T) {
	fake := llmtest.New(
		llmtest.Turn{Finish: llm.FinishLength, ToolCalls: []llm.ToolCall{{ID: "c1", Name: "write_file", Args: truncatedArgs}}},
	)
	sink := &memSink{}
	res, _, ws := startRun(t, fake, Config{Model: "fake"}, Options{}, sink)
	if res.Status != StatusFailed || res.Err == nil || !strings.Contains(res.Err.Error(), "连续 3 次") {
		t.Fatalf("连续被截断应以失败结束并说明原因: %+v", res)
	}
	if fake.Calls() != maxTruncatedReplies {
		t.Errorf("模型应被请求 %d 次，实际 %d", maxTruncatedReplies, fake.Calls())
	}
	if got := readNotes(t, ws); got != "" {
		t.Errorf("被截断的调用不应执行: %q", got)
	}
	if last := sink.types()[len(sink.types())-1]; last != events.TypeRunFailed {
		t.Errorf("应以出错结束事件收尾，实际 %s", last)
	}
}

// 中间出现过一次完整的回复，被截断的次数就重新计数：两次被截断、一次完整、再两次被截断，不算连续。
func TestTruncationCounterResetsAfterFullReply(t *testing.T) {
	cut := func(id string) llmtest.Turn {
		return llmtest.Turn{Finish: llm.FinishLength, ToolCalls: []llm.ToolCall{{ID: id, Name: "list_dir", Args: truncatedArgs}}}
	}
	fake := llmtest.New(
		cut("c1"), cut("c2"),
		llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("c3", "list_dir", nil)}},
		cut("c4"), cut("c5"),
		llmtest.Turn{Text: "完成"},
	)
	res, _, _ := startRun(t, fake, Config{Model: "fake"}, Options{}, &memSink{})
	if res.Status != StatusCompleted || res.Output != "完成" || res.Turns != 6 {
		t.Errorf("中间有一次完整的回复时不应累计: %+v", res)
	}
}
