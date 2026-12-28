package worker

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/llm"
	"github.com/sakura5215/codeyard/internal/store"
)

// TestHasToolActivity：零信号门控的纯逻辑——轨迹没有工具结果就不值得反思。
func TestHasToolActivity(t *testing.T) {
	if hasToolActivity(nil) {
		t.Fatalf("空轨迹不应有工具活动")
	}
	entries := []session.Entry{
		{Kind: session.KindUserMessage, Payload: json.RawMessage(`{}`)},
		{Kind: session.KindAssistantMessage, Payload: json.RawMessage(`{}`)},
	}
	if hasToolActivity(entries) {
		t.Fatalf("纯问答轨迹不应有工具活动")
	}
	entries = append(entries, session.Entry{Kind: session.KindToolResult, Payload: json.RawMessage(`{}`)})
	if !hasToolActivity(entries) {
		t.Fatalf("有工具结果的轨迹应有工具活动")
	}
}

// 本文件测试 RSI 沉淀与复用两条链（记忆+技能层），需要真实的 MySQL 和 Kafka（见 testEnv），否则跳过：
//
//   - 沉淀链：任务成功 → 独立反思调用产出技能草稿 → 规则门 → candidate 入库 → run_distilled 事件。
//   - 复用链：晋升门放行（active）→ 相似任务经全文检索注入（索引进系统提示词 + skill_read 工具）→
//     模型读技能正文 → 使用留痕。

// rsiFlow 是同时扮演主循环、反思调用的脚本模型：
//   - 反思请求（系统提示词是提炼提示）→ 回一条技能草稿 JSON；
//   - 带技能索引的任务请求（系统提示词里有"可复用技能"段）→ 先调 skill_read 读正文，再给出最终回答；
//   - 其他任务请求 → 照常写一个文件后回答。
type rsiFlow struct {
	mu     sync.Mutex
	calls  int
	system string
}

func (s *rsiFlow) Name() string { return "rsiFlow" }

const rsiDraftJSON = `{"skill": true, "name": "fix-login-timeout", "description": "修复登录超时类问题的通用做法。",
	"tags": "登录,超时,修复", "body": "## 何时使用\n用户报告登录或会话超时问题时。\n## 步骤\n定位超时配置，按场景调大并加说明。\n## 陷阱\n不要盲目调大，先确认是哪一层的超时。\n## 验证\n用对应命令复测登录流程。"}`

func (s *rsiFlow) ChatStream(_ context.Context, req *llm.Request) (<-chan llm.StreamEvent, error) {
	s.mu.Lock()
	s.calls++
	s.system = req.System
	sys := req.System
	s.mu.Unlock()
	hasToolResult := false
	for _, m := range req.Messages {
		if m.Role == llm.RoleTool {
			hasToolResult = true
		}
	}
	ch := make(chan llm.StreamEvent, 8)
	go func() {
		defer close(ch)
		switch {
		case strings.Contains(sys, "复盘助手"):
			// 反思请求：回技能草稿。
			ch <- llm.StreamEvent{Type: llm.StreamText, Text: rsiDraftJSON}
		case strings.Contains(sys, "可复用技能") && !hasToolResult:
			// 相似任务：读技能正文再干活。
			ch <- llm.StreamEvent{Type: llm.StreamToolCall, Tool: &llm.ToolCall{ID: "r1", Name: "skill_read", Args: json.RawMessage(`{"name":"fix-login-timeout"}`)}}
		case strings.Contains(sys, "可复用技能"):
			ch <- llm.StreamEvent{Type: llm.StreamText, Text: "按技能的步骤处理了登录超时。"}
		case !hasToolResult:
			ch <- llm.StreamEvent{Type: llm.StreamToolCall, Tool: &llm.ToolCall{ID: "w1", Name: "write_file", Args: json.RawMessage(`{"path":"a.txt","content":"done"}`)}}
		default:
			ch <- llm.StreamEvent{Type: llm.StreamText, Text: "文件已写入。"}
		}
	}()
	return ch, nil
}

// TestRSIDistillAndReuse：两条链一次跑完。
// 沉淀：任务成功后反思调用产出 candidate；人审放行后成为 active。
// 复用：相似任务检索命中，模型经 skill_read 读到正文，使用计数落库。
func TestRSIDistillAndReuse(t *testing.T) {
	st, brokers := testEnv(t)
	cleanAll(t, os.Getenv("CODEYARD_TEST_MYSQL_DSN"))
	ctx := context.Background()

	name := "worker-租户-rsi-" + time.Now().Format("150405.000")
	if err := st.CreateTenant(ctx, store.Tenant{Name: name, QuotaLimit: 10_000_000}); err != nil {
		t.Fatal(err)
	}
	tenant, err := st.GetTenantByName(ctx, name)
	if err != nil {
		t.Fatal(err)
	}

	provider := &rsiFlow{}
	w := newTestWorker(t, st, brokers, provider, nil)
	startWorker(t, w)

	// 第一个任务：带关键词的编码任务，成功后触发反思提炼。
	_, tasks, err := st.CreateBatchWithTasks(ctx, store.Batch{TenantID: tenant.ID, Instruction: "修复登录超时的问题", Model: "rsiFlow", MaxRuntimeSeconds: 60},
		[]store.TaskInput{{}})
	if err != nil {
		t.Fatal(err)
	}
	first := tasks[0]
	if !first.RSI {
		t.Fatalf("默认应提炼技能")
	}
	publishTask(t, w.prod, first.ID, first.TenantID)
	done := waitForTask(t, st, first.ID)
	if done.Status != store.StatusSucceeded {
		t.Fatalf("第一个任务应成功: %+v", done)
	}
	var result runResult
	if err := json.Unmarshal([]byte(done.Result), &result); err != nil {
		t.Fatalf("任务结果不是 JSON: %v", err)
	}
	if result.RSI == nil || result.RSI.Status != "distilled" {
		t.Fatalf("应提炼出技能草稿: %s", done.Result)
	}
	skills, err := st.ListSkills(ctx, tenant.ID, store.SkillCandidate)
	if err != nil {
		t.Fatal(err)
	}
	if len(skills) != 1 || skills[0].Name != "fix-login-timeout" {
		t.Fatalf("应有一条 candidate 技能: %+v", skills)
	}
	if skills[0].ProvenanceTaskID != first.ID {
		t.Fatalf("技能应能追溯到来源任务")
	}

	// 晋升门：人审放行前不注入；放行后成为 active。
	if err := st.SetSkillStatus(ctx, tenant.ID, skills[0].ID, store.SkillActive); err != nil {
		t.Fatal(err)
	}
	// 状态机：active 不能被 promote（跳转不存在）。
	if err := st.SetSkillStatus(ctx, tenant.ID, skills[0].ID, store.SkillActive); err == nil {
		t.Fatalf("active → active 应被状态机拒绝")
	}

	// 第二个任务：指令与技能同域，检索命中后注入索引，模型读技能正文，使用留痕。
	_, tasks2, err := st.CreateBatchWithTasks(ctx, store.Batch{TenantID: tenant.ID, Instruction: "处理登录超时的故障单", Model: "rsiFlow", MaxRuntimeSeconds: 60},
		[]store.TaskInput{{}})
	if err != nil {
		t.Fatal(err)
	}
	second := tasks2[0]
	publishTask(t, w.prod, second.ID, second.TenantID)
	done2 := waitForTask(t, st, second.ID)
	if done2.Status != store.StatusSucceeded {
		t.Fatalf("第二个任务应成功: %+v", done2)
	}
	skills2, err := st.ListSkills(ctx, tenant.ID, store.SkillActive)
	if err != nil {
		t.Fatal(err)
	}
	if len(skills2) != 1 {
		t.Fatalf("应有一条 active 技能: %+v", skills2)
	}
	if skills2[0].UseCount != 1 {
		t.Fatalf("技能应被使用过一次，use_count=%d", skills2[0].UseCount)
	}

	// 显式关掉 RSI 的任务不提炼。
	off := false
	_, tasks3, err := st.CreateBatchWithTasks(ctx, store.Batch{TenantID: tenant.ID, Instruction: "写一个新的登录重试脚本", Model: "rsiFlow", MaxRuntimeSeconds: 60},
		[]store.TaskInput{{RSI: &off}})
	if err != nil {
		t.Fatal(err)
	}
	if tasks3[0].RSI {
		t.Fatalf("显式关闭后不应提炼")
	}
}
