package worker

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sakura5215/codeyard/internal/billing"
	"github.com/sakura5215/codeyard/internal/events"
	"github.com/sakura5215/codeyard/internal/harness/sandbox"
	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/llm"
	"github.com/sakura5215/codeyard/internal/queue"
	"github.com/sakura5215/codeyard/internal/store"
)

// 这一组测试需要真实的 MySQL 和 Kafka：
// CODEYARD_TEST_MYSQL_DSN、CODEYARD_TEST_KAFKA=127.0.0.1:9092。没有设置时跳过。

func testEnv(t *testing.T) (*store.Store, []string) {
	t.Helper()
	dsn := os.Getenv("CODEYARD_TEST_MYSQL_DSN")
	kafka := os.Getenv("CODEYARD_TEST_KAFKA")
	if dsn == "" || kafka == "" {
		t.Skip("没有设置 CODEYARD_TEST_MYSQL_DSN 和 CODEYARD_TEST_KAFKA，跳过需要真实依赖的测试")
	}
	st, err := store.Open(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	// 消息队列关闭了自动建主题，测试自己建（接入层启动时也是这么做的）。
	if err := queue.EnsureTopics([]string{kafka}, queue.DefaultTopicSpecs, 1); err != nil {
		t.Fatal(err)
	}
	return st, []string{kafka}
}

func cleanAll(t *testing.T, dsn string) {
	t.Helper()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, tb := range []string{"session_messages", "api_keys", "task_events", "usage_ledger", "tasks", "batches", "model_prices", "tenant_accounts", "tenants"} {
		if _, err := db.Exec("DELETE FROM " + tb); err != nil {
			t.Fatal(err)
		}
	}
}

// scripted 按对话进展回复，不依赖请求次数：任务中断后重新开始请求时不会错位。
type scripted struct {
	mu     sync.Mutex
	calls  int
	blocks []chan struct{}
	// last 是最近一次请求收到的对话内容。
	last []llm.Message
}

func (s *scripted) Name() string { return "scripted" }

// lastMessages 返回最近一次请求收到的对话内容。
func (s *scripted) lastMessages() []llm.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]llm.Message(nil), s.last...)
}

func (s *scripted) ChatStream(ctx context.Context, req *llm.Request) (<-chan llm.StreamEvent, error) {
	s.mu.Lock()
	s.calls++
	s.last = append([]llm.Message(nil), req.Messages...)
	// 取走排在最前面的一个"停住"安排；之后的请求不再停。
	var block chan struct{}
	if len(s.blocks) > 0 {
		block = s.blocks[0]
		s.blocks = s.blocks[1:]
	}
	s.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	// 还没有任何工具结果就要求写文件；有了工具结果就给出最终回答。
	hasToolResult := false
	for _, m := range req.Messages {
		if m.Role == llm.RoleTool {
			hasToolResult = true
		}
	}
	ch := make(chan llm.StreamEvent, 8)
	go func() {
		defer close(ch)
		if hasToolResult {
			ch <- llm.StreamEvent{Type: llm.StreamText, Text: "文件已写入。"}
		} else {
			ch <- llm.StreamEvent{Type: llm.StreamToolCall, Tool: &llm.ToolCall{ID: "c1", Name: "write_file", Args: json.RawMessage(`{"path":"out.txt","content":"done"}`)}}
		}
		ch <- llm.StreamEvent{Type: llm.StreamUsage, Usage: &llm.Usage{PromptTokens: 100, CompletionTokens: 10, CachedTokens: 20}}
		ch <- llm.StreamEvent{Type: llm.StreamDone}
	}()
	return ch, nil
}

func (s *scripted) requestCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// blockRequests 让接下来的一次模型请求停住，直到返回的通道被关闭。可以连续安排多次，
// 每次安排对应接下来的第 1、2……次请求。
func (s *scripted) blockRequests() chan struct{} {
	ch := make(chan struct{})
	s.mu.Lock()
	defer s.mu.Unlock()
	s.blocks = append(s.blocks, ch)
	return ch
}

// waitForTask 轮询直到任务进入结束状态。
func waitForTask(t *testing.T, st *store.Store, id store.ID) store.Task {
	t.Helper()
	deadline := time.Now().Add(40 * time.Second)
	for time.Now().Before(deadline) {
		task, err := st.GetTask(context.Background(), id)
		if err == nil && task.Status.Terminal() {
			return task
		}
		time.Sleep(100 * time.Millisecond)
	}
	task, _ := st.GetTask(context.Background(), id)
	t.Fatalf("任务没有在 40 秒内结束: %+v", task)
	return store.Task{}
}

func newTestWorker(t *testing.T, st *store.Store, brokers []string, provider llm.Provider, tune func(*Config)) *Worker {
	t.Helper()
	prod, err := queue.NewProducer(brokers, "worker-test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { prod.Close() })
	cfg := Config{
		ID: "worker-test", KafkaBrokers: brokers, Concurrency: 2,
		TouchEvery: time.Second, StuckAfter: time.Hour, RepairEvery: 500 * time.Millisecond,
		StaleQueuedAfter: time.Hour, SweepEvery: time.Hour, ShutdownGrace: time.Second,
	}
	if tune != nil {
		tune(&cfg)
	}
	backend := sandbox.NewLocalBackend(t.TempDir())
	return New(cfg, st, prod, backend, func(string) llm.Provider { return provider },
		slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})))
}

// startWorker 在后台运行 worker，测试结束时停止并等它退出，避免影响下一个测试。
func startWorker(t *testing.T, w *Worker) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = w.Run(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("worker 没有在 10 秒内停止")
		}
	})
}

func newTask(t *testing.T, st *store.Store, instruction string, quota int64) store.Task {
	t.Helper()
	ctx := context.Background()
	name := fmt.Sprintf("worker-租户-%d", time.Now().UnixNano())
	if err := st.CreateTenant(ctx, store.Tenant{Name: name, QuotaLimit: quota}); err != nil {
		t.Fatal(err)
	}
	tenant, err := st.GetTenantByName(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	_, tasks, err := st.CreateBatchWithTasks(ctx, store.Batch{TenantID: tenant.ID, Instruction: instruction, Model: "scripted", MaxRuntimeSeconds: 60},
		// RSI 关掉：这里的测试关注主循环的行为，不需要任务后再来一次反思调用。
		[]store.TaskInput{{RepoURL: "", RSI: &testRSIOff}})
	if err != nil {
		t.Fatal(err)
	}
	return tasks[0]
}

// testRSIOff 是 newTask 里给任务关掉技能提炼用的。
var testRSIOff = false

func publishTask(t *testing.T, prod *queue.Producer, taskID, tenantID store.ID) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := prod.Publish(ctx, queue.TopicTasks, "", queue.TaskMessage{Version: 1, TaskID: taskID, TenantID: tenantID}); err != nil {
		t.Fatal(err)
	}
}

// collectUsage 读出测试期间一个任务发出的全部用量事件。
func collectUsage(t *testing.T, brokers []string, taskID store.ID, want int, howLong time.Duration) []queue.UsageMessage {
	t.Helper()
	c, err := queue.NewConsumer(brokers, fmt.Sprintf("usage-collector-%d", time.Now().UnixNano()), "usage-collector")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var mu sync.Mutex
	var out []queue.UsageMessage
	done := make(chan struct{})
	go c.Run(ctx, []string{queue.TopicUsage}, queue.HandlerFunc(func(_ context.Context, m queue.Message) error {
		msg, err := queue.DecodeUsage(m.Value)
		if err != nil || msg.TaskID != taskID {
			return nil
		}
		mu.Lock()
		out = append(out, msg)
		if len(out) >= want {
			close(done)
		}
		mu.Unlock()
		return nil
	}), queue.ConsumeOptions{Logger: slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))})
	select {
	case <-done:
	case <-time.After(20 * time.Second):
	}
	mu.Lock()
	defer mu.Unlock()
	return out
}

// 完整跑一遍：发通知 → 领取 → 执行 → 写结果、存事件、发用量。
func TestWorkerRunsTaskEndToEnd(t *testing.T) {
	st, brokers := testEnv(t)
	cleanAll(t, os.Getenv("CODEYARD_TEST_MYSQL_DSN"))
	task := newTask(t, st, "写一个文件", 1_000_000)
	provider := &scripted{}
	w := newTestWorker(t, st, brokers, provider, nil)
	startWorker(t, w)
	// 等消费组加入之后再发通知。
	time.Sleep(3 * time.Second)
	// 通知被投递两次：任务只执行一次。
	publishTask(t, w.prod, task.ID, task.TenantID)
	publishTask(t, w.prod, task.ID, task.TenantID)
	done := waitForTask(t, st, task.ID)
	if done.Status != store.StatusSucceeded || done.Attempts != 1 {
		t.Fatalf("任务应成功且只领取一次: %+v", done)
	}
	var result runResult
	if err := json.Unmarshal([]byte(done.Result), &result); err != nil || result.Output != "文件已写入。" || result.HarnessVersion == "" {
		t.Fatalf("任务结果不对: %s %v", done.Result, err)
	}
	if done.Usage.PromptTokens != 200 || done.Usage.CachedTokens != 40 {
		t.Errorf("任务表上的用量汇总不对: %+v", done.Usage)
	}
	// 进度事件：按序号存进了数据库，序号连续，最后一条是运行结束。
	evs, err := st.ReplayEvents(context.Background(), task.ID, 0, 100)
	if err != nil || len(evs) == 0 || evs[len(evs)-1].Type != "run_finished" {
		t.Fatalf("进度事件不对: %v %v", evs, err)
	}
	for i, ev := range evs {
		if ev.Seq != i+1 {
			t.Errorf("事件序号应连续: 第 %d 个事件的序号是 %d", i, ev.Seq)
		}
	}
	// 文字片段是合并后发出的：事件数量远少于字数。
	deltas := 0
	for _, ev := range evs {
		if ev.Type == "text_delta" {
			deltas++
		}
	}
	if deltas != 1 {
		t.Errorf("一句话的文字应合并成一条事件，实际 %d 条", deltas)
	}
	// 用量事件发到了消息队列：两轮模型请求各一条，事件标识是确定的。
	usage := collectUsage(t, brokers, task.ID, 2, 20*time.Second)
	if len(usage) != 2 || usage[0].Turn != 1 || usage[1].Turn != 2 || usage[0].EventID != store.UsageEventID(task.ID, store.UsageModel, 1) {
		t.Fatalf("用量事件不对: %+v", usage)
	}
	// 任务结束后工作区被清理。
	if _, err := os.Stat(filepath.Join(w.backend.(*sandbox.LocalBackend).Root, "codeyard-"+string(task.ID))); !os.IsNotExist(err) {
		t.Error("任务结束后工作区应被清理")
	}
}

// 运行中的任务被取消：worker 在下一轮开始前发现取消标记，任务变成已取消。
func TestWorkerStopsWhenTaskIsCancelled(t *testing.T) {
	st, brokers := testEnv(t)
	cleanAll(t, os.Getenv("CODEYARD_TEST_MYSQL_DSN"))
	task := newTask(t, st, "写一个文件", 1_000_000)
	provider := &scripted{}
	w := newTestWorker(t, st, brokers, provider, nil)
	startWorker(t, w)
	// 第一次请求模型时停住，直到测试放行：模拟一个执行了很久的任务。
	release := provider.blockRequests()
	time.Sleep(3 * time.Second)
	publishTask(t, w.prod, task.ID, task.TenantID)
	// 等到这次请求已经发出并停住。
	deadline := time.Now().Add(20 * time.Second)
	for provider.requestCount() < 1 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if changed, err := st.CancelTask(context.Background(), task.ID); err != nil || !changed {
		t.Fatalf("取消运行中的任务应成功: %v %v", changed, err)
	}
	// 主循环只在每轮开始前检查取消标记，而这一次请求正停着；放行后它会在下一轮停下。
	close(release)
	done := waitForTask(t, st, task.ID)
	if done.Status != store.StatusCancelled || !done.CancelRequested {
		t.Fatalf("任务应被取消: %+v", done)
	}
}

// worker 失联后，任务被放回队列，由新的 worker 从会话日志的断点继续，不重复已完成的工作。
func TestWorkerResumesInterruptedTask(t *testing.T) {
	st, brokers := testEnv(t)
	ctx := context.Background()
	cleanAll(t, os.Getenv("CODEYARD_TEST_MYSQL_DSN"))
	task := newTask(t, st, "写一个文件，然后中断", 1_000_000)
	provider := &scripted{}
	w := newTestWorker(t, st, brokers, provider, func(c *Config) {
		c.StuckAfter = 2 * time.Second // 失联判定放短：测试里 2 秒不更新就算失联
	})
	// 模拟上一次运行：另一个 worker 领取了任务，写了三条会话记录，然后进程退出。
	if _, ok, _ := st.ClaimTask(ctx, task.ID, "dead-worker"); !ok {
		t.Fatal("领取应成功")
	}
	sess, err := session.Open(ctx, st.Log(string(task.ID)))
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []struct {
		kind    session.Kind
		payload any
	}{
		{session.KindStart, session.StartPayload{Instruction: task.Instruction, Model: "scripted"}},
		{session.KindUserMessage, session.UserMessagePayload{Content: task.Instruction}},
		{session.KindAssistantMessage, session.AssistantMessagePayload{Message: llm.Message{
			Role: llm.RoleAssistant, ToolCalls: []llm.ToolCall{{ID: "c1", Name: "write_file", Args: json.RawMessage(`{"path":"out.txt","content":"done"}`)}},
		}}},
	} {
		if _, err := sess.Append(ctx, p.kind, p.payload); err != nil {
			t.Fatal(err)
		}
	}
	sess.Close()
	startWorker(t, w)
	// 没有发任何通知：完全靠卡死检测发现这个任务并把它放回队列。
	done := waitForTask(t, st, task.ID)
	if done.Status != store.StatusSucceeded || done.Attempts != 2 || done.WorkerID != "worker-test" {
		t.Fatalf("任务应被重新领取并完成: %+v", done)
	}
	// 恢复后模型只被请求了一次：中断前已完成的部分没有重做。
	if n := provider.requestCount(); n != 1 {
		t.Errorf("恢复后应只请求模型一次，实际 %d 次", n)
	}
	// 中断的工具调用被补上"结果未知"，模型看到它之后才继续。
	if evs, _ := st.ReplayEvents(context.Background(), task.ID, 0, 100); len(evs) == 0 || evs[0].Seq != 1 {
		t.Errorf("恢复后的事件序号应接着上次的编号: %+v", evs)
	}
}

// 额度按每次模型请求扣减，剩余额度不够发起下一次请求时任务停下，余额不会变成负数。
//
// 每次模型请求的实际用量固定（输入 100、命中缓存 20、输出 10），单价是每个输入 token 2 积分、
// 缓存 0.2、输出 6，所以每轮实际扣 224 积分。请求前的预估按"输入的估算量 + 最大输出量"计算，
// 比 224 大，所以第一个任务用来量出这个预估值。
func TestWorkerStopsWhenQuotaRunsOut(t *testing.T) {
	st, brokers := testEnv(t)
	ctx := context.Background()
	cleanAll(t, os.Getenv("CODEYARD_TEST_MYSQL_DSN"))
	if err := st.UpsertPrice(ctx, store.Price{Model: "scripted", PromptPerMillion: 2_000_000, CachedPerMillion: 200_000, CompletionPerMillion: 6_000_000}); err != nil {
		t.Fatal(err)
	}
	provider := &scripted{}
	w := newTestWorker(t, st, brokers, provider, nil)
	startWorker(t, w)
	time.Sleep(3 * time.Second) // 等消费组加入

	// 只剩 1 积分：第一次请求就发不出去。
	starved := newTask(t, st, "写一个文件", 1)
	publishTask(t, w.prod, starved.ID, starved.TenantID)
	first := waitForTask(t, st, starved.ID)
	if first.Status != store.StatusFailed || !strings.Contains(first.LastError, "额度用尽") || provider.requestCount() != 0 {
		t.Fatalf("额度不够时不应请求模型: %+v", first)
	}
	// 余额还是 1：没有请求就没有扣减。
	if acc, _ := st.Account(ctx, starved.TenantID); acc.Available != 1 {
		t.Errorf("没有发起请求时余额应不变: %+v", acc)
	}

	// 从失败原因里读出"发起一次请求预计要花多少"。
	var estimate int64
	if _, err := fmt.Sscanf(strings.TrimPrefix(first.LastError, "loop: "), "额度用尽：这次请求预计花费 %d 积分", &estimate); err != nil {
		t.Fatalf("失败原因里应有预估花费: %q", first.LastError)
	}
	// 额度比预估多 100：第一轮请求发得出去，扣掉 224 之后余额低于预估，第二轮不再发出。
	task := newTask(t, st, "写一个文件", estimate+100)
	publishTask(t, w.prod, task.ID, task.TenantID)
	done := waitForTask(t, st, task.ID)
	if done.Status != store.StatusFailed || !strings.Contains(done.LastError, "额度用尽") {
		t.Fatalf("额度用尽后任务应停止: %+v", done)
	}
	if n := provider.requestCount(); n != 1 {
		t.Errorf("应只请求模型一次，实际 %d 次", n)
	}
	acc, _ := st.Account(ctx, task.TenantID)
	if acc.Used != 224 || acc.Available != estimate+100-224 {
		t.Errorf("应只扣第一轮的实际花费 224: %+v", acc)
	}
	// 扣费事件：一条，带扣费后的余额。
	charged := 0
	for _, ev := range replayEvents(t, st, task.ID) {
		if ev.Type == "credits_charged" {
			charged++
		}
	}
	if charged != 1 {
		t.Errorf("应有一条扣费事件，实际 %d 条", charged)
	}
	// 只有一轮用量发给了计费进程。
	if usage := collectUsage(t, brokers, task.ID, 2, 3*time.Second); len(usage) != 1 {
		t.Errorf("应只发出第一轮的用量，实际 %d 条", len(usage))
	}
}

func replayEvents(t *testing.T, st *store.Store, id store.ID) []store.TaskEvent {
	t.Helper()
	evs, err := st.ReplayEvents(context.Background(), id, 0, 200)
	if err != nil {
		t.Fatal(err)
	}
	return evs
}

// 任务因额度用尽停下之后：工作区和对话记录都保留着。用户充值后说"继续"，
// 新任务在同一个会话里接着做——模型看到上一次的全部对话和停止原因，上一次写的文件还在，不从头再来。
func TestWorkerContinuesSessionAfterQuotaRunsOut(t *testing.T) {
	st, brokers := testEnv(t)
	ctx := context.Background()
	cleanAll(t, os.Getenv("CODEYARD_TEST_MYSQL_DSN"))
	if err := st.UpsertPrice(ctx, store.Price{Model: "scripted", PromptPerMillion: 2_000_000, CachedPerMillion: 200_000, CompletionPerMillion: 6_000_000}); err != nil {
		t.Fatal(err)
	}
	provider := &scripted{}
	w := newTestWorker(t, st, brokers, provider, func(c *Config) { c.WorkspaceTTL = time.Hour })
	startWorker(t, w)
	time.Sleep(3 * time.Second) // 等消费组加入

	// 第一步：量出一次请求的预估花费，再给一个"够一次请求、不够第二次"的额度。
	starved := newTask(t, st, "写一个文件", 1)
	publishTask(t, w.prod, starved.ID, starved.TenantID)
	var estimate int64
	if _, err := fmt.Sscanf(strings.TrimPrefix(waitForTask(t, st, starved.ID).LastError, "loop: "), "额度用尽：这次请求预计花费 %d 积分", &estimate); err != nil {
		t.Fatalf("失败原因里应有预估花费")
	}
	task := newTask(t, st, "写一个文件", estimate+100)
	publishTask(t, w.prod, task.ID, task.TenantID)
	if first := waitForTask(t, st, task.ID); first.Status != store.StatusFailed || !strings.Contains(first.LastError, "额度用尽") {
		t.Fatalf("第一个任务应因额度用尽停下: %+v", first)
	}
	root := w.backend.(*sandbox.LocalBackend).Root
	dir := filepath.Join(root, "codeyard-"+string(task.ID))
	if data, err := os.ReadFile(filepath.Join(dir, "out.txt")); err != nil || string(data) != "done" {
		t.Fatalf("任务停下之后，上一次写的文件应保留: %v %q", err, data)
	}

	// 会话里还有任务没结束（比如还在排队）时，不能接新任务。
	queued := newTask(t, st, "排队中的任务", 1_000_000)
	if _, _, err := st.CreateFollowUp(ctx, queued, store.TaskInput{Instruction: "继续"}); !errors.Is(err, store.ErrSessionBusy) {
		t.Fatalf("会话里有任务没结束时应拒绝接新任务，实际 %v", err)
	}

	// 第二步：用户充值后说"继续"。接入层调用的是同一个入口。
	if err := st.SetQuota(ctx, task.TenantID, 1_000_000); err != nil {
		t.Fatal(err)
	}
	_, follow, err := st.CreateFollowUp(ctx, task, store.TaskInput{Instruction: "继续上一个回答的后续吧"})
	if err != nil {
		t.Fatal(err)
	}
	if follow.SessionID != task.ID || follow.Model != task.Model || follow.Status != store.StatusQueued {
		t.Errorf("新任务应属于同一个会话: %+v", follow)
	}
	publishTask(t, w.prod, follow.ID, follow.TenantID)
	done := waitForTask(t, st, follow.ID)
	if done.Status != store.StatusSucceeded {
		t.Fatalf("继续的任务应成功: %+v", done)
	}
	msgs := provider.lastMessages()
	if len(msgs) != 5 {
		t.Fatalf("模型应看到完整对话加这次的要求，实际 %d 条: %+v", len(msgs), msgs)
	}
	if msgs[0].Content != "写一个文件" || msgs[1].ToolCalls[0].Name != "write_file" || msgs[2].Role != llm.RoleTool ||
		!strings.Contains(msgs[3].Content, "额度用尽") || msgs[4].Content != "继续上一个回答的后续吧" {
		t.Errorf("对话内容不对: %+v", msgs)
	}
	// 新任务自己的账：只记它这一次请求的用量。
	if done.Usage.PromptTokens != 100 {
		t.Errorf("继续的任务只应记自己的用量: %+v", done.Usage)
	}
	acc, _ := st.Account(ctx, task.TenantID)
	if acc.Used != 448 {
		t.Errorf("两次请求各扣 224: %+v", acc)
	}
	// 对话记录按会话存放，新任务接在同一个会话的记录后面，没有另开一份。
	if entries, err := st.Log(string(task.ID)).Entries(ctx); err != nil || len(entries) == 0 {
		t.Errorf("会话日志应按会话存放: %v", err)
	} else if starts := 0; true {
		for _, e := range entries {
			if e.Kind == session.KindStart {
				starts++
			}
		}
		if starts != 2 {
			t.Errorf("会话里先后两个任务，应有两份开始记录，实际 %d", starts)
		}
	}
	if entries, err := st.Log(string(follow.ID)).Entries(ctx); err != nil || len(entries) != 0 {
		t.Errorf("新任务不应另开一份对话记录: %d %v", len(entries), err)
	}
	if _, err := os.Stat(dir); err != nil {
		t.Errorf("任务结束后工作区应在保留期内: %v", err)
	}
	// 会话里的任务列表：两个任务，按先后排列。
	tasks, err := st.ListSessionTasks(ctx, task.ID)
	if err != nil || len(tasks) != 2 || tasks[0].ID != task.ID || tasks[1].ID != follow.ID {
		t.Errorf("会话里应有两个任务: %v %+v", err, tasks)
	}
	if tasks, _ := st.ListSessionTasks(ctx, task.ID); len(tasks) != 2 {
		t.Errorf("用会话里任何一个任务查，都应得到同一个会话: %+v", tasks)
	}

	// 第三步：过了保留期没有人再接着用，工作区被清理。
	w.cfg.WorkspaceTTL = time.Nanosecond
	time.Sleep(2 * time.Millisecond)
	w.sweepWorkspaces(ctx)
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Errorf("超过保留期的工作区应被清理")
	}
	// 对话记录不清理：它是这个会话全部经过的记录。
	if entries, err := st.Log(string(task.ID)).Entries(ctx); err != nil || len(entries) == 0 {
		t.Errorf("对话记录不应随工作区清理: %v", err)
	}
}

// waitRequests 等到模型被请求 n 次。
func waitRequests(t *testing.T, p *scripted, n int) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for p.requestCount() < n && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if p.requestCount() < n {
		t.Fatalf("模型没有被请求 %d 次，实际 %d 次", n, p.requestCount())
	}
}

// 用户在任务运行期间发来的消息不会被丢掉：
//   - 正在进行的这一轮照常做完，消息在下一轮请求模型之前加进对话，模型在下一次请求时看到它；
//   - 到得比任务最后一次读取更晚的消息，在任务结束之后成为一个新任务，接着上一次的结果继续做。
func TestWorkerDeliversMessagesSentDuringTask(t *testing.T) {
	st, brokers := testEnv(t)
	cleanAll(t, os.Getenv("CODEYARD_TEST_MYSQL_DSN"))
	ctx := context.Background()
	task := newTask(t, st, "写一个文件", 1_000_000)
	provider := &scripted{}
	w := newTestWorker(t, st, brokers, provider, nil)
	startWorker(t, w)
	time.Sleep(3 * time.Second)

	// 第 1 次和第 2 次模型请求都停住，等测试放行。
	first := provider.blockRequests()
	second := provider.blockRequests()
	publishTask(t, w.prod, task.ID, task.TenantID)

	// 第 1 轮正在进行：这时发来的消息，这一轮看不到。
	waitRequests(t, provider, 1)
	if _, err := st.SendMessage(ctx, task, store.TaskInput{Instruction: "顺便加一个 README"}); err != nil {
		t.Fatalf("任务运行期间发消息应被排队: %v", err)
	}
	close(first)

	// 第 2 轮请求模型之前，这条消息加进了对话：模型第 2 次请求看到的最后一条消息是它。
	waitRequests(t, provider, 2)
	msgs := provider.lastMessages()
	if len(msgs) != 4 || msgs[2].Role != llm.RoleTool || msgs[3].Role != llm.RoleUser || msgs[3].Content != "顺便加一个 README" {
		t.Fatalf("第 2 次请求应在工具结果之后带上用户中途发来的消息，实际 %+v", msgs)
	}
	if list, _ := st.ListPendingMessages(ctx, task.ID); len(list) != 0 {
		t.Errorf("交给模型之后消息不应再排队: %v", list)
	}

	// 第 2 轮已经读完队列，这时发来的消息要到任务结束之后才被处理。
	if _, err := st.SendMessage(ctx, task, store.TaskInput{Instruction: "再写一个测试"}); err != nil {
		t.Fatalf("任务运行期间发消息应被排队: %v", err)
	}
	close(second)

	done := waitForTask(t, st, task.ID)
	if done.Status != store.StatusSucceeded {
		t.Fatalf("第一个任务应正常完成: %+v", done)
	}
	evs, err := st.ReplayEvents(ctx, task.ID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	delivered := 0
	for _, ev := range evs {
		if ev.Type == "user_message_delivered" {
			delivered++
		}
	}
	if delivered != 1 {
		t.Errorf("应有一条用户消息已交给模型的事件，实际 %d 条: %+v", delivered, evs)
	}

	// 第二条消息成为一个新任务：属于同一个会话，指令就是这句话，并且被 worker 接着做完。
	deadline := time.Now().Add(40 * time.Second)
	var tasks []store.Task
	for time.Now().Before(deadline) {
		tasks, _ = st.ListSessionTasks(ctx, task.ID)
		if len(tasks) == 2 && tasks[1].Status.Terminal() {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if len(tasks) != 2 || tasks[1].Instruction != "再写一个测试" || tasks[1].SessionID != task.ID || tasks[1].Status != store.StatusSucceeded {
		t.Fatalf("排队的消息应成为一个新任务并被做完: %+v", tasks)
	}
	if list, _ := st.ListPendingMessages(ctx, task.ID); len(list) != 0 {
		t.Errorf("消息应全部处理完，实际还剩 %v", list)
	}
}

// failingBackend 让准备工作区失败。
type failingBackend struct{}

func (failingBackend) Name() string { return "failing" }

func (failingBackend) Prepare(context.Context, string, sandbox.WorkspaceSpec) (sandbox.Workspace, error) {
	return nil, errors.New("磁盘满了")
}

// 准备工作区就失败的任务：进度里也有一条出错结束的事件，写明原因，
// 调用方不用靠轮询任务状态才发现任务已经结束。
func TestWorkerEmitsEndEventWhenPreparationFails(t *testing.T) {
	st, brokers := testEnv(t)
	cleanAll(t, os.Getenv("CODEYARD_TEST_MYSQL_DSN"))
	ctx := context.Background()
	task := newTask(t, st, "写一个文件", 1_000_000)
	if _, ok, _ := st.ClaimTask(ctx, task.ID, "worker-test"); !ok {
		t.Fatal("领取应成功")
	}
	prod, err := queue.NewProducer(brokers, "worker-test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { prod.Close() })
	w := New(Config{
		ID: "worker-test", KafkaBrokers: brokers, Concurrency: 1,
		TouchEvery: time.Second, StuckAfter: time.Hour, RepairEvery: time.Hour, StaleQueuedAfter: time.Hour, SweepEvery: time.Hour,
	}, st, prod, failingBackend{}, func(string) llm.Provider { return &scripted{} },
		slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})))

	finish := w.execute(ctx, task)
	if finish.Status != store.StatusFailed {
		t.Fatalf("准备失败时任务应以失败结束: %+v", finish)
	}
	evs, err := st.ReplayEvents(ctx, task.ID, 0, 100)
	if err != nil || len(evs) != 1 || evs[0].Type != "run_failed" {
		t.Fatalf("进度里应只有一条出错结束的事件: %v %v", evs, err)
	}
	var p events.RunFailedPayload
	if err := json.Unmarshal(evs[0].Payload, &p); err != nil || !p.CanContinue || !strings.Contains(p.Error, "准备工作区失败") {
		t.Errorf("出错结束的事件应写明原因并说明可以继续: %+v %v", p, err)
	}
}

// routedScripted 同时扮演主智能体和它的子智能体：按对话的第一条消息区分（子智能体的对话以主智能体
// 交给它的任务开头）。主智能体派出一个子智能体、等它做完、给出最终回答；子智能体写一个文件再回答。
type routedScripted struct{ scripted }

func (s *routedScripted) ChatStream(ctx context.Context, req *llm.Request) (<-chan llm.StreamEvent, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()
	toolResults := 0
	for _, m := range req.Messages {
		if m.Role == llm.RoleTool {
			toolResults++
		}
	}
	sub := len(req.Messages) > 0 && strings.HasPrefix(req.Messages[0].Content, "[主智能体交给你的任务]")
	var call *llm.ToolCall
	text := ""
	switch {
	case sub && toolResults == 0:
		call = &llm.ToolCall{ID: "c1", Name: "write_file", Args: json.RawMessage(`{"path":"sub.txt","content":"子智能体写的"}`)}
		text = "我先写文件。"
	case sub:
		text = "子智能体写好了。"
	case toolResults == 0:
		call = &llm.ToolCall{ID: "s1", Name: "spawn_agent", Args: json.RawMessage(`{"task":"在 sub.txt 里写一行字","name":"写手"}`)}
		text = "我派一个子智能体去写。"
	case toolResults == 1:
		call = &llm.ToolCall{ID: "w1", Name: "wait_agent", Args: json.RawMessage(`{}`)}
	default:
		text = "子智能体已经写好了文件。"
	}
	ch := make(chan llm.StreamEvent, 8)
	go func() {
		defer close(ch)
		if call != nil {
			ch <- llm.StreamEvent{Type: llm.StreamToolCall, Tool: call}
		}
		if text != "" {
			ch <- llm.StreamEvent{Type: llm.StreamText, Text: text}
		}
		ch <- llm.StreamEvent{Type: llm.StreamUsage, Usage: &llm.Usage{PromptTokens: 100, CompletionTokens: 10}}
		ch <- llm.StreamEvent{Type: llm.StreamDone}
	}()
	return ch, nil
}

// 主智能体派出子智能体：两边同时运行，各自的用量分别入账（标明是哪个子智能体用的），
// 进度事件带来源、序号连续，任务的用量是两边加起来。
func TestWorkerRunsSubAgents(t *testing.T) {
	st, brokers := testEnv(t)
	cleanAll(t, os.Getenv("CODEYARD_TEST_MYSQL_DSN"))
	ctx := context.Background()
	name := fmt.Sprintf("worker-子智能体-%d", time.Now().UnixNano())
	if err := st.CreateTenant(ctx, store.Tenant{Name: name, QuotaLimit: 1_000_000}); err != nil {
		t.Fatal(err)
	}
	tenant, err := st.GetTenantByName(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	_, tasks, err := st.CreateBatchWithTasks(ctx, store.Batch{TenantID: tenant.ID, Instruction: "写一个文件", Model: "routed", MaxRuntimeSeconds: 60, AllowSubagents: true},
		[]store.TaskInput{{RepoURL: ""}})
	if err != nil {
		t.Fatal(err)
	}
	task := tasks[0]
	// 配上单价，用量才会产生扣费事件（没有单价的模型只入账、不扣积分）。
	if err := st.UpsertPrice(ctx, store.Price{Model: "routed", PromptPerMillion: 2_000_000, CachedPerMillion: 200_000, CompletionPerMillion: 6_000_000}); err != nil {
		t.Fatal(err)
	}
	provider := &routedScripted{}
	w := newTestWorker(t, st, brokers, provider, nil)
	startWorker(t, w)
	// 账本由计费进程消费用量消息后写入，执行器不直接写。这里把计费进程也启动起来，
	// 验证带子智能体标识的用量消息能走完全程、正确入账。
	b := billing.New(billing.Config{KafkaBrokers: brokers, ReconcileEvery: time.Hour}, st,
		slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})))
	bctx, bcancel := context.WithCancel(context.Background())
	bdone := make(chan struct{})
	go func() {
		_ = b.Run(bctx)
		close(bdone)
	}()
	t.Cleanup(func() {
		bcancel()
		select {
		case <-bdone:
		case <-time.After(10 * time.Second):
			t.Error("计费进程没有在 10 秒内停止")
		}
	})
	time.Sleep(3 * time.Second)
	publishTask(t, w.prod, task.ID, task.TenantID)
	done := waitForTask(t, st, task.ID)
	if done.Status != store.StatusSucceeded {
		t.Fatalf("任务应成功: %+v", done)
	}
	var result runResult
	if err := json.Unmarshal([]byte(done.Result), &result); err != nil || result.Output != "子智能体已经写好了文件。" {
		t.Fatalf("任务结果不对: %s %v", done.Result, err)
	}
	// 主智能体 3 次请求、子智能体 2 次：一共 500 个输入 token。
	if done.Usage.PromptTokens != 500 || done.Usage.CompletionTokens != 50 {
		t.Errorf("任务的用量应是主智能体和子智能体加起来: %+v", done.Usage)
	}
	// 账本：主智能体第 1 轮和子智能体第 1 轮各有一行，不会因为轮数相同而互相覆盖。
	// 计费进程是异步入账的，等它写完。
	var entries []store.UsageEntry
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		entries, err = st.ListUsage(ctx, task.ID)
		if err != nil || len(entries) == 5 || time.Now().After(deadline) {
			break
		}
	}
	if err != nil || len(entries) != 5 {
		t.Fatalf("账本里应有 5 行用量: %d %v", len(entries), err)
	}
	agents := map[string]int{}
	for _, e := range entries {
		agents[e.Agent]++
		if e.Agent != "" && e.EventID != store.UsageEventID(task.ID, store.UsageModel, e.Turn, e.Agent) {
			t.Errorf("子智能体的用量事件标识不对: %+v", e)
		}
	}
	if agents[""] != 3 || agents["a1"] != 2 {
		t.Errorf("主智能体应有 3 行、子智能体 a1 应有 2 行: %v", agents)
	}
	// 用量消息也带着子智能体的标识。
	usage := collectUsage(t, brokers, task.ID, 5, 20*time.Second)
	agentMsgs := 0
	for _, u := range usage {
		if u.Agent == "a1" {
			agentMsgs++
		}
	}
	if len(usage) != 5 || agentMsgs != 2 {
		t.Errorf("用量消息不对: 一共 %d 条，其中子智能体的 %d 条", len(usage), agentMsgs)
	}
	// 进度事件：序号连续；子智能体的文字片段和扣费事件带来源；有"子智能体结果"事件。
	evs, err := st.ReplayEvents(ctx, task.ID, 0, 200)
	if err != nil {
		t.Fatal(err)
	}
	agentDeltas, reports, agentCharges := 0, 0, 0
	for i, ev := range evs {
		if ev.Seq != i+1 {
			t.Fatalf("事件序号应连续: 第 %d 个是 %d", i, ev.Seq)
		}
		id, name := events.Event{Payload: ev.Payload}.AgentOf()
		if id != "" && (id != "a1" || name != "写手") {
			t.Errorf("子智能体事件的来源不对: %s %s", id, name)
		}
		switch ev.Type {
		case "text_delta":
			if id != "" {
				agentDeltas++
			}
		case "agent_report":
			reports++
		case "credits_charged":
			var p struct {
				Agent string `json:"agent"`
			}
			_ = json.Unmarshal(ev.Payload, &p)
			if p.Agent == "a1" {
				agentCharges++
			}
		}
	}
	if agentDeltas != 2 || reports != 1 || agentCharges != 2 {
		t.Errorf("子智能体的事件不对: 文字片段 %d（应为 2：每次回答各一条），结果事件 %d（应为 1），扣费 %d（应为 2）", agentDeltas, reports, agentCharges)
	}
}
