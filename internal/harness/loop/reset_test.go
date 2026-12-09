package loop

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/llm"
	"github.com/sakura5215/codeyard/internal/llm/llmtest"
)

// interruptedLog 模拟一份"上次运行中断"的日志：模型要求写文件，工具执行完之后进程退出。
func interruptedLog(t *testing.T, taskID string) *session.Log {
	t.Helper()
	sess, err := session.Open(t.TempDir(), taskID)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []struct {
		kind    session.Kind
		payload any
	}{
		{session.KindStart, startPayload},
		{session.KindUserMessage, session.UserMessagePayload{Content: startPayload.Instruction}},
		{session.KindAssistantMessage, session.AssistantMessagePayload{Message: llm.Message{
			Role: llm.RoleAssistant, ToolCalls: []llm.ToolCall{{ID: "c1", Name: "write_file", Args: []byte(`{"path":"a.txt","content":"x"}`)}},
		}}},
		{session.KindToolResult, session.ToolResultPayload{CallID: "c1", Name: "write_file", Output: "ok"}},
	} {
		if _, err := sess.Append(context.Background(), p.kind, p.payload); err != nil {
			t.Fatal(err)
		}
	}
	return sess
}

// 任务中断后，worker 找不到原来的工作区，只能重新检出一份。
// 这时模型必须知道之前的修改已经不在了，否则它会以为文件还是改过的样子。
func TestResumeWithResetWorkspaceTellsModel(t *testing.T) {
	ctx := context.Background()
	sess := interruptedLog(t, "task")
	defer sess.Close()
	fake := llmtest.New(llmtest.Turn{Text: "好的，我重新查看并重做。"})
	h := New(Config{Model: "fake"}, fake, testRegistry(t), nil, Options{WorkspaceReset: true, Logger: slog.New(slog.DiscardHandler)})

	res, err := h.Resume(ctx, "task", sess, testWorkspace(t))
	if err != nil || res.Status != StatusCompleted {
		t.Fatalf("恢复运行应完成: %+v %v", res, err)
	}
	reqs := fake.Requests()
	if len(reqs) != 1 {
		t.Fatalf("恢复后应请求模型一次，实际 %d 次", len(reqs))
	}
	msgs := reqs[0].Messages
	if len(msgs) != 4 || msgs[3].Content != workspaceResetNote {
		t.Errorf("模型看到的最后一条消息应是工作区被重置的说明，实际 %+v", msgs)
	}
	// 这条说明也写进了日志：再恢复一次时模型仍然知道。
	entries, _ := sess.Entries()
	found := false
	for _, e := range entries {
		if e.Kind != session.KindNotice {
			continue
		}
		var p session.NoticePayload
		_ = json.Unmarshal(e.Payload, &p)
		if p.Text == workspaceResetNote {
			found = true
		}
	}
	if !found {
		t.Error("工作区被重置的说明应写进会话日志")
	}
	// 说明是系统写的，不是用户说的：它不能以用户消息的身份出现在对话记录里。
	if msgs, err := session.Transcript(entries); err != nil {
		t.Fatal(err)
	} else if n := len(msgs); n < 2 || msgs[n-2].Role != session.RoleNotice {
		t.Errorf("对话记录里模型最终回答之前应是系统说明，实际 %+v", msgs)
	}
}

// 工作区还在时，恢复运行不追加任何说明。
func TestResumeWithoutResetAddsNoNote(t *testing.T) {
	ctx := context.Background()
	sess := interruptedLog(t, "task")
	defer sess.Close()
	fake := llmtest.New(llmtest.Turn{Text: "完成"})
	h := New(Config{Model: "fake"}, fake, testRegistry(t), nil, Options{Logger: slog.New(slog.DiscardHandler)})
	if _, err := h.Resume(ctx, "task", sess, testWorkspace(t)); err != nil {
		t.Fatal(err)
	}
	msgs := fake.Requests()[0].Messages
	if len(msgs) != 3 {
		t.Errorf("不应追加任何消息，实际 %d 条", len(msgs))
	}
	for _, m := range msgs {
		if m.Content == workspaceResetNote {
			t.Error("工作区没有重置时不应追加说明")
		}
	}
}
