package loop

import (
	"fmt"
	"strings"
	"testing"

	"github.com/sakura5215/codeyard/internal/events"
	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/llm"
	"github.com/sakura5215/codeyard/internal/llm/llmtest"
)

// assistantWithCalls 返回对话里第一条带着工具调用的助手消息。
func assistantWithCalls(t *testing.T, msgs []llm.Message) llm.Message {
	t.Helper()
	for _, m := range msgs {
		if m.Role == llm.RoleAssistant && len(m.ToolCalls) > 0 {
			return m
		}
	}
	t.Fatalf("对话里没有带着工具调用的助手消息: %+v", msgs)
	return llm.Message{}
}

// ranCalls 数出进度里真正开始执行的工具调用个数。
func ranCalls(sink *memSink) int {
	ran := 0
	for _, ev := range sink.events {
		if ev.Type == events.TypeToolCalled {
			ran++
		}
	}
	return ran
}

// 模型一条回复里给出大量工具调用，其中很多完全相同（小模型偶尔这样）：只有前 16 个被执行并
// 留在对话里，其余的不执行，模型收到一条说明。任务照常进行。
func TestExcessToolCallsAreDropped(t *testing.T) {
	var calls []llm.ToolCall
	// 5 个各不相同的写文件。
	for i := 0; i < 5; i++ {
		calls = append(calls, llmtest.Call(fmt.Sprintf("w%d", i), "write_file", map[string]string{"path": fmt.Sprintf("f%d.txt", i), "content": "x"}))
	}
	// 40 个完全相同的列目录。
	for i := 0; i < 40; i++ {
		calls = append(calls, llmtest.Call(fmt.Sprintf("d%d", i), "list_dir", map[string]string{}))
	}
	// 再来 15 个不同的写文件。上限是 16 个：5 个写文件和前 11 个列目录留下，其余 44 个超出上限。
	for i := 5; i < 20; i++ {
		calls = append(calls, llmtest.Call(fmt.Sprintf("x%d", i), "write_file", map[string]string{"path": fmt.Sprintf("f%d.txt", i), "content": "x"}))
	}
	fake := llmtest.New(
		llmtest.Turn{Text: "一次做完。", ToolCalls: calls},
		llmtest.Turn{Text: "完成。"},
	)
	sink := &memSink{}
	res, sess, ws := startRun(t, fake, Config{Model: "fake"}, Options{}, sink)
	if res.Status != StatusCompleted || res.Output != "完成。" || res.Turns != 2 {
		t.Fatalf("任务应正常完成: %+v", res)
	}

	// 执行了 16 个：f0 到 f4 这 5 个文件，加上 11 次列目录。
	entries, _ := ws.ListDir(t.Context(), ".")
	files := 0
	for _, e := range entries {
		if strings.HasPrefix(e.Name, "f") && strings.HasSuffix(e.Name, ".txt") {
			files++
		}
	}
	if files != 5 {
		t.Errorf("应写入 5 个文件，实际 %d 个", files)
	}
	if ran := ranCalls(sink); ran != 16 {
		t.Errorf("应执行 16 个调用，实际 %d 个", ran)
	}

	// 第二次请求里：助手消息只带保留的 16 个调用，每个调用有一个结果，最后是一条说明。
	second := fake.Requests()[1].Messages
	assistant := assistantWithCalls(t, second)
	if len(assistant.ToolCalls) != 16 || assistant.ToolCalls[0].ID != "w0" || assistant.ToolCalls[15].ID != "d10" {
		t.Errorf("助手消息应只带前 16 个调用: %+v", assistant.ToolCalls)
	}
	tools, notices := 0, 0
	for _, m := range second {
		switch m.Role {
		case llm.RoleTool:
			tools++
		case llm.RoleUser:
			if strings.Contains(m.Content, "系统提示") {
				notices++
				for _, want := range []string{"60 个工具调用", "只有前 16 个被执行", "其余 44 个没有执行"} {
					if !strings.Contains(m.Content, want) {
						t.Errorf("说明里应有 %q: %s", want, m.Content)
					}
				}
			}
		}
	}
	if tools != 16 || notices != 1 {
		t.Errorf("应有 16 个工具结果和 1 条说明，实际 %d 和 %d", tools, notices)
	}

	// 会话日志里记的也是截短之后的那条回复：重放出来的对话与运行时一致。
	logs, _ := sess.Entries()
	state, err := session.Replay(logs)
	if err != nil {
		t.Fatal(err)
	}
	replayed := assistantWithCalls(t, state.Messages)
	if len(replayed.ToolCalls) != 16 {
		t.Errorf("重放出的助手消息也应只带 16 个调用: %d", len(replayed.ToolCalls))
	}
}

// 没有超出上限时不写说明，调用全部保留，完全相同的调用也照常执行（同样的调用连发两次可能是有意为之）。
func TestNormalToolCallsAreKept(t *testing.T) {
	fake := llmtest.New(
		llmtest.Turn{ToolCalls: []llm.ToolCall{
			llmtest.Call("a", "list_dir", map[string]string{}),
			llmtest.Call("b", "write_file", map[string]string{"path": "notes.txt", "content": "hello"}),
			llmtest.Call("c", "list_dir", map[string]string{}),
		}},
		llmtest.Turn{Text: "完成。"},
	)
	sink := &memSink{}
	res, _, _ := startRun(t, fake, Config{Model: "fake"}, Options{}, sink)
	if res.Status != StatusCompleted {
		t.Fatalf("任务应完成: %+v", res)
	}
	second := fake.Requests()[1].Messages
	if got := len(assistantWithCalls(t, second).ToolCalls); got != 3 {
		t.Errorf("3 个调用都应保留，实际 %d 个", got)
	}
	if ran := ranCalls(sink); ran != 3 {
		t.Errorf("3 个调用都应执行，实际 %d 个", ran)
	}
	for _, m := range second {
		if m.Role == llm.RoleUser && strings.Contains(m.Content, "系统提示") {
			t.Errorf("不应有说明: %s", m.Content)
		}
	}
}

// 上限可以调整。
func TestToolCallLimitIsConfigurable(t *testing.T) {
	var calls []llm.ToolCall
	for i := 0; i < 4; i++ {
		calls = append(calls, llmtest.Call(fmt.Sprintf("c%d", i), "list_dir", map[string]string{}))
	}
	fake := llmtest.New(
		llmtest.Turn{ToolCalls: calls},
		llmtest.Turn{Text: "完成。"},
	)
	res, _, _ := startRun(t, fake, Config{Model: "fake", MaxToolCallsPerTurn: 2}, Options{}, &memSink{})
	if res.Status != StatusCompleted || res.Turns != 2 {
		t.Fatalf("任务应完成: %+v", res)
	}
	second := fake.Requests()[1].Messages
	if got := len(assistantWithCalls(t, second).ToolCalls); got != 2 {
		t.Errorf("只应保留 2 个调用，实际 %d 个", got)
	}
	if tools := countRole(second, llm.RoleTool); tools != 2 {
		t.Errorf("应有 2 个工具结果，实际 %d 个", tools)
	}
	found := false
	for _, m := range second {
		if m.Role == llm.RoleUser && strings.Contains(m.Content, "只有前 2 个被执行") {
			found = true
		}
	}
	if !found {
		t.Errorf("说明应写明上限: %+v", second)
	}
}

func countRole(msgs []llm.Message, role llm.Role) int {
	n := 0
	for _, m := range msgs {
		if m.Role == role {
			n++
		}
	}
	return n
}
