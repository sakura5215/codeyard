package loop

import (
	"encoding/json"
	"testing"

	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/llm"
	"github.com/sakura5215/codeyard/internal/llm/llmtest"
)

// 模型的回复没有被截断，但推理服务的解析器拼出的工具参数不是合法的 JSON 时：
// 回复照常记进日志（参数换成空对象），这样的调用不执行，模型收到说明后重新发起。
func TestBadArgsToolCallNotExecutedButReplyRecorded(t *testing.T) {
	fake := llmtest.New(
		llmtest.Turn{ToolCalls: []llm.ToolCall{
			llmtest.Call("c1", "write_file", map[string]string{"path": "notes.txt", "content": "hello"}),
			{ID: "c2", Name: "write_file", Args: truncatedArgs},
		}},
		llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("c3", "write_file", map[string]string{"path": "notes.txt", "content": "hello"})}},
		llmtest.Turn{Text: "已写入并确认。"},
	)
	sink := &memSink{}
	res, sess, ws := startRun(t, fake, Config{Model: "fake"}, Options{}, sink)

	if res.Status != StatusCompleted || res.Output != "已写入并确认。" || res.Turns != 3 {
		t.Fatalf("残缺参数的调用被说明并重发后，任务应正常完成: %+v", res)
	}
	// c1 是合法的，第一轮就执行了。
	if got := readNotes(t, ws); got != "hello" {
		t.Errorf("合法调用应已写入文件: %q", got)
	}

	// 第二次请求时模型看到的：第一条回复里残缺的参数记成了空对象，c2 的结果是一条"没有执行"的说明。
	reqs := fake.Requests()
	second := reqs[1].Messages
	var assistant llm.Message
	toolResults := 0
	for _, m := range second {
		if m.Role == llm.RoleAssistant {
			assistant = m
		}
		if m.Role == llm.RoleTool && m.ToolCallID == "c2" {
			toolResults++
			if m.Content != badArgsCallNote {
				t.Errorf("c2 的说明不对: %q", m.Content)
			}
		}
	}
	if toolResults != 1 {
		t.Fatalf("c2 应有一条没有执行的说明，实际 %d 条", toolResults)
	}
	if len(assistant.ToolCalls) != 2 {
		t.Fatalf("回复里应保留两个调用: %+v", assistant.ToolCalls)
	}
	if string(assistant.ToolCalls[1].Args) != "{}" {
		t.Errorf("残缺的参数应记成空对象，实际 %q", assistant.ToolCalls[1].Args)
	}

	// 日志必须完整可序列化：这是崩溃恢复的依据。
	entries, err := sess.Entries()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := session.Analyze(entries); err != nil {
		t.Fatalf("日志应可分析: %v", err)
	}
}

// 一条回复里所有调用都残缺时：全都不执行，各回一条说明，任务照常进行。
func TestBadArgsAllCallsSkippedKeepsRunning(t *testing.T) {
	fake := llmtest.New(
		llmtest.Turn{ToolCalls: []llm.ToolCall{
			{ID: "c1", Name: "write_file", Args: json.RawMessage(`{"path":"notes.txt","co`)},
		}},
		llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("c2", "write_file", map[string]string{"path": "notes.txt", "content": "hello"})}},
		llmtest.Turn{Text: "完成。"},
	)
	sink := &memSink{}
	res, _, ws := startRun(t, fake, Config{Model: "fake"}, Options{}, sink)

	if res.Status != StatusCompleted || res.Turns != 3 {
		t.Fatalf("全部调用残缺时也不应失败: %+v", res)
	}
	if got := readNotes(t, ws); got != "hello" {
		t.Errorf("文件应由第二次的合法调用写入: %q", got)
	}
	if fake.Calls() != 3 {
		t.Errorf("模型应被请求 3 次，实际 %d", fake.Calls())
	}
}
