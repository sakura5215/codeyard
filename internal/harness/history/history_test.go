package history

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/sakura5215/codeyard/internal/llm"
	"github.com/sakura5215/codeyard/internal/llm/llmtest"
)

func big(n int) string { return strings.Repeat("a", n) }

func TestEstimateTokens(t *testing.T) {
	if got := EstimateTokens([]llm.Message{{Role: llm.RoleUser, Content: big(400)}}); got < 100 || got > 110 {
		t.Errorf("400 个 ASCII 字符约 100 个 token，实际 %d", got)
	}
	if got := EstimateTokens([]llm.Message{{Role: llm.RoleUser, Content: "中文内容测试"}}); got < 5 || got > 12 {
		t.Errorf("5 个汉字约 5 个 token 加固定开销，实际 %d", got)
	}
}

func TestTokensUsesObservedUsage(t *testing.T) {
	m := New(DefaultConfig(32000))
	m.Append(llm.Message{Role: llm.RoleUser, Content: big(400)})
	estimated := m.Tokens()
	m.ObserveUsage(llm.Usage{PromptTokens: 900, CompletionTokens: 10})
	if m.Tokens() != 910 {
		t.Errorf("拿到用量后应以用量为准，实际 %d", m.Tokens())
	}
	m.Append(llm.Message{Role: llm.RoleUser, Content: big(400)})
	if m.Tokens() <= 910 {
		t.Errorf("新增消息后估算应增加，实际 %d", m.Tokens())
	}
	if estimated == 0 {
		t.Errorf("没有用量时应给出估算值")
	}
}

func TestShouldCompact(t *testing.T) {
	m := New(Config{CompactThreshold: 100, KeepTokens: 10})
	m.Append(llm.Message{Role: llm.RoleUser, Content: big(500)})
	if !m.ShouldCompact() {
		t.Errorf("超过阈值时应压缩")
	}
	empty := New(Config{CompactThreshold: 100, KeepTokens: 10})
	if empty.ShouldCompact() {
		t.Errorf("没有内容时不应压缩")
	}
}

func TestSplitKeepsToolGroupTogether(t *testing.T) {
	m := New(Config{CompactThreshold: 1000, KeepTokens: 10})
	msgs := []llm.Message{
		{Role: llm.RoleUser, Content: "fix"},
		{Role: llm.RoleAssistant, ToolCalls: []llm.ToolCall{{ID: "1", Name: "write_file"}}},
		{Role: llm.RoleTool, ToolCallID: "1", Content: big(2000)},
		{Role: llm.RoleAssistant, ToolCalls: []llm.ToolCall{{ID: "2", Name: "list_dir"}}},
		{Role: llm.RoleTool, ToolCallID: "2", Content: "dir/"},
	}
	m.Append(msgs...)
	older, recent, ok := m.Split()
	if !ok {
		t.Fatal("应能找到切点")
	}
	if len(older) != 3 || len(recent) != 2 {
		t.Fatalf("切点应落在第 2 条助手消息上，实际较早 %d 条、最近 %d 条", len(older), len(recent))
	}
	if recent[0].Role != llm.RoleAssistant || recent[1].Role != llm.RoleTool {
		t.Errorf("保留部分必须从一条完整的消息开始: %+v", recent)
	}
}

func TestSplitRefusesWhenNothingToDrop(t *testing.T) {
	m := New(Config{KeepTokens: 100000})
	m.Append(llm.Message{Role: llm.RoleUser, Content: "hi"}, llm.Message{Role: llm.RoleAssistant, Content: "hello"})
	if _, _, ok := m.Split(); ok {
		t.Errorf("全部消息都要保留时不应压缩")
	}
}

func TestCompactAndFallback(t *testing.T) {
	ctx := context.Background()
	fake := llmtest.New(llmtest.Turn{Text: "1. 任务目标：修复登录\n2. 已完成：无"})
	summary, _, err := Compact(ctx, fake, "qwen", []llm.Message{{Role: llm.RoleUser, Content: "fix login"}})
	if err != nil || !strings.Contains(summary, "修复登录") {
		t.Errorf("应返回模型的摘要: %q %v", summary, err)
	}
	if req := fake.Requests()[0]; len(req.Tools) != 0 || req.Messages[0].Role != llm.RoleUser {
		t.Errorf("摘要请求不应带工具，且应以用户消息开头: %+v", req)
	}

	failing := llmtest.New(llmtest.Turn{Err: errors.New("boom")})
	if _, _, err := Compact(ctx, failing, "qwen", nil); err == nil {
		t.Errorf("模型出错时应返回错误")
	}
	fallback := BriefSummary([]llm.Message{{Role: llm.RoleAssistant, Content: "partial work"}})
	if !strings.Contains(fallback, "partial work") {
		t.Errorf("兜底摘要应带上最后一条模型回复: %q", fallback)
	}
}
