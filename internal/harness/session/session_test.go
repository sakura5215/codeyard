package session

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/sakura5215/codeyard/internal/llm"
)

func TestAppendAndReplay(t *testing.T) {
	ctx := context.Background()
	log := NewMemLog("task-1")
	if _, err := log.Append(ctx, KindStart, StartPayload{Instruction: "fix the bug", Model: "qwen"}); err != nil {
		t.Fatal(err)
	}
	log.Append(ctx, KindUserMessage, UserMessagePayload{Content: "fix the bug"})
	log.Append(ctx, KindAssistantMessage, AssistantMessagePayload{
		Message: llm.Message{Role: llm.RoleAssistant, ToolCalls: []llm.ToolCall{{ID: "c1", Name: "read_file"}}},
		Usage:   &llm.Usage{PromptTokens: 10, CompletionTokens: 2},
	})
	log.Append(ctx, KindToolResult, ToolResultPayload{CallID: "c1", Name: "read_file", Output: "content"})
	log.Append(ctx, KindAssistantMessage, AssistantMessagePayload{
		Message: llm.Message{Role: llm.RoleAssistant, Content: "done"},
		Usage:   &llm.Usage{PromptTokens: 20, CompletionTokens: 1},
	})
	if log.LastSeq() != 5 {
		t.Errorf("LastSeq 应为 5，实际 %d", log.LastSeq())
	}
	entries, err := log.Entries()
	if err != nil {
		t.Fatal(err)
	}
	r, err := Replay(entries)
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if r.Start == nil || r.Start.Instruction != "fix the bug" {
		t.Errorf("Start 重放不对: %+v", r.Start)
	}
	if len(r.Messages) != 4 || r.Messages[2].Role != llm.RoleTool || r.Messages[2].ToolCallID != "c1" {
		t.Errorf("消息重放不对: %+v", r.Messages)
	}
	if r.Turns != 2 || r.Usage.PromptTokens != 30 || r.Usage.CompletionTokens != 3 {
		t.Errorf("轮数或用量重放不对: %+v", r)
	}
	if len(r.Pending) != 0 {
		t.Errorf("不应有等待结果的调用: %+v", r.Pending)
	}
	log.Close()
}

func TestReplayReportsPendingAndCompaction(t *testing.T) {
	entries := []Entry{
		{Seq: 1, Kind: KindUserMessage, Payload: jsonRaw(`{"content":"hi"}`)},
		{Seq: 2, Kind: KindAssistantMessage, Payload: jsonRaw(`{"message":{"role":"assistant","tool_calls":[{"id":"a","name":"x"},{"id":"b","name":"y"}]}}`)},
		{Seq: 3, Kind: KindToolResult, Payload: jsonRaw(`{"call_id":"a","output":"ok"}`)},
		{Seq: 4, Kind: KindCompaction, Payload: jsonRaw(`{"summary":"did things","dropped_messages":3}`)},
		{Seq: 5, Kind: KindAssistantMessage, Payload: jsonRaw(`{"message":{"role":"assistant","content":"ok"}}`)},
	}
	r, err := Replay(entries)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Messages) != 2 || !strings.Contains(r.Messages[0].Content, "did things") || r.Messages[1].Content != "ok" {
		t.Errorf("压缩后应只剩摘要和其后的消息: %+v", r.Messages)
	}
	if len(r.Pending) != 0 {
		t.Errorf("压缩之后不应保留等待结果的调用: %+v", r.Pending)
	}

	// 对话记录里要能看出哪条回复被截断、哪次调用因此没有执行。
	marked := []Entry{
		{Seq: 1, Kind: KindAssistantMessage, Payload: jsonRaw(`{"message":{"role":"assistant","tool_calls":[{"id":"a","name":"write_file"}]},"truncated":true}`)},
		{Seq: 2, Kind: KindToolResult, Payload: jsonRaw(`{"call_id":"a","name":"write_file","output":"not run","skipped":true}`)},
	}
	msgs, err := Transcript(marked)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 2 || !msgs[0].Truncated || msgs[0].Role != RoleAssistant || !msgs[1].Skipped || msgs[1].Role != RoleTool {
		t.Errorf("对话记录应标出被截断的回复和没有执行的调用: %+v", msgs)
	}

	r, err = Replay(entries[:3])
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Pending) != 1 || r.Pending[0].ID != "b" {
		t.Errorf("没有结果的调用应留在 Pending 里: %+v", r.Pending)
	}
}

func TestOpenReadsWhatWasAppended(t *testing.T) {
	ctx := context.Background()
	store := NewMemStore().Log("task-2")
	log, err := Open(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := log.Append(ctx, KindUserMessage, UserMessagePayload{Content: "one"}); err != nil {
		t.Fatal(err)
	}
	log.Close()

	// 重新打开：已有的记录读出来，序号接着往下排。
	log, err = Open(ctx, store)
	if err != nil {
		t.Fatalf("重新打开: %v", err)
	}
	defer log.Close()
	entries, err := log.Entries()
	if err != nil || len(entries) != 1 {
		t.Fatalf("应读到已有的一条记录，实际 %d 条: %v", len(entries), err)
	}
	e, err := log.Append(ctx, KindUserMessage, UserMessagePayload{Content: "two"})
	if err != nil || e.Seq != 2 {
		t.Errorf("序号应接着往下排: %+v %v", e, err)
	}
	entries, _ = log.Entries()
	if len(entries) != 2 || entries[1].Seq != 2 {
		t.Errorf("写入的记录应留在日志里: %+v", entries)
	}
}

// 关闭之后不能再写：任务结束时主循环靠它发现日志已经不可用。
func TestClosedLogRejectsAppend(t *testing.T) {
	log := NewMemLog("task-3")
	log.Close()
	if _, err := log.Append(context.Background(), KindUserMessage, UserMessagePayload{Content: "x"}); err == nil {
		t.Errorf("日志关闭后写入应报错")
	}
}

func TestReplayRejectsBadPayload(t *testing.T) {
	_, err := Replay([]Entry{{Seq: 1, Kind: KindToolResult, Payload: jsonRaw(`{"call_id":3}`)}})
	if err == nil {
		t.Errorf("内容无法解析时应报错")
	}
}

func TestAnalyzeReportsContextAndSavings(t *testing.T) {
	entries := []Entry{
		{Seq: 1, At: time.Unix(0, 0), Kind: KindStart, Payload: jsonRaw(`{"instruction":"x","context_window":8000}`)},
		{Seq: 2, At: time.Unix(10, 0), Kind: KindAssistantMessage, Payload: jsonRaw(`{"message":{"role":"assistant","tool_calls":[{"id":"a","name":"read_file"}]},"turn":1,"usage":{"prompt_tokens":1000,"completion_tokens":50,"cached_tokens":400}}`)},
		{Seq: 3, At: time.Unix(20, 0), Kind: KindToolResult, Payload: jsonRaw(`{"call_id":"a","name":"read_file","output":"...","turn":1,"tokens":700}`)},
		{Seq: 4, At: time.Unix(30, 0), Kind: KindAssistantMessage, Payload: jsonRaw(`{"message":{"role":"assistant","tool_calls":[{"id":"b","name":"run_command"}]},"turn":2,"usage":{"prompt_tokens":3000,"completion_tokens":20}}`)},
		{Seq: 5, At: time.Unix(40, 0), Kind: KindToolResult, Payload: jsonRaw(`{"call_id":"b","name":"run_command","output":"...","turn":2,"tokens":500}`)},
		{Seq: 6, At: time.Unix(50, 0), Kind: KindCompaction, Payload: jsonRaw(`{"summary":"s","dropped_messages":4,"before_tokens":4000,"after_tokens":1000,"turn":3,"cost":{"prompt_tokens":5000,"completion_tokens":100}}`)},
		{Seq: 7, At: time.Unix(60, 0), Kind: KindAssistantMessage, Payload: jsonRaw(`{"message":{"role":"assistant","content":"done"},"turn":3,"usage":{"prompt_tokens":1200,"completion_tokens":10}}`)},
		{Seq: 8, At: time.Unix(70, 0), Kind: KindRunEnd, Payload: jsonRaw(`{"status":"completed","turns":3}`)},
	}
	rep, err := Analyze(entries)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Turns != 3 || rep.ContextWindow != 8000 || rep.ContextPeak != 3000 || rep.Elapsed != 70*time.Second {
		t.Errorf("基本情况不对: %+v", rep)
	}
	// 输入 1000+3000+1200，加上生成摘要的 5000。
	if rep.Total.PromptTokens != 10200 || rep.Total.CompletionTokens != 180 || rep.Total.CachedTokens != 400 {
		t.Errorf("总用量不对: %+v", rep.Total)
	}
	if rep.CompactionUsage.PromptTokens != 5000 || rep.Compactions != 1 {
		t.Errorf("压缩用量不对: %+v", rep)
	}
	// 压缩让上下文缩小了 3000，之后只有第 3 轮受益。
	if rep.PromptTokensSaved != 3000 {
		t.Errorf("省下的输入 token 应为 3000，实际 %d", rep.PromptTokensSaved)
	}
	// 缓存命中 400，占全部输入 10200 的约 3.9%。
	if rep.CachedRatio < 0.039 || rep.CachedRatio > 0.0393 {
		t.Errorf("缓存命中率不对: %f", rep.CachedRatio)
	}
	if rep.ToolCalls["read_file"] != 1 || rep.ToolTokens["run_command"] != 500 {
		t.Errorf("工具统计不对: %+v", rep)
	}
	// 第 3 轮之后压缩不再影响它，所以 7、8 两条记录的顺序不影响结果。
	if r := rep.String(); r == "" {
		t.Errorf("报告文本不应为空")
	}
}

func TestStateCompleted(t *testing.T) {
	final := llm.Message{Role: llm.RoleAssistant, Content: "done"}
	cases := []struct {
		name    string
		entries []Entry
		want    bool
	}{
		{"成功的结束记录", []Entry{{Kind: KindRunEnd, Payload: jsonRaw(`{"status":"completed"}`)}}, true},
		{"失败的结束记录", []Entry{{Kind: KindRunEnd, Payload: jsonRaw(`{"status":"failed"}`)}}, false},
		{"结束记录之后又有新的回复", []Entry{
			{Kind: KindRunEnd, Payload: jsonRaw(`{"status":"failed"}`)},
			{Kind: KindAssistantMessage, Payload: jsonRaw(`{"message":{"role":"assistant","content":"done"}}`)},
		}, true},
		{"最后一条是最终回答", []Entry{{Kind: KindAssistantMessage, Payload: jsonRaw(`{"message":{"role":"assistant","content":"done"}}`)}}, true},
		{"模型还在等工具结果", []Entry{
			{Kind: KindAssistantMessage, Payload: jsonRaw(`{"message":{"role":"assistant","tool_calls":[{"id":"a","name":"read_file"}]}}`)},
		}, false},
		{"空日志", nil, false},
	}
	for _, c := range cases {
		state, err := Replay(c.entries)
		if err != nil {
			t.Fatal(err)
		}
		if got := state.Completed(); got != c.want {
			t.Errorf("%s: Completed = %v，期望 %v", c.name, got, c.want)
		}
	}
	_ = final
}

// BenchmarkAppend 衡量追加一条记录的开销（内存存储；数据库存储的开销见 store 的测试）。
func BenchmarkAppend(b *testing.B) {
	log := NewMemLog("bench")
	defer log.Close()
	ctx := context.Background()
	payload := ToolResultPayload{CallID: "c", Name: "read_file", Output: strings.Repeat("x", 2000)}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := log.Append(ctx, KindToolResult, payload); err != nil {
			b.Fatal(err)
		}
	}
}

func jsonRaw(s string) []byte { return []byte(s) }
