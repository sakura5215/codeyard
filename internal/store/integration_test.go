package store

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"
)

// 这一组测试需要真实的 MySQL。连接方式放在环境变量 CODEYARD_TEST_MYSQL_DSN 里，例如
// root:password@tcp(127.0.0.1:3306)/codeyard_test?parseTime=true&charset=utf8mb4&loc=Local
// 没有设置时整组跳过。
func testStore(t *testing.T) *Store {
	t.Helper()
	dsn := os.Getenv("CODEYARD_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("没有设置 CODEYARD_TEST_MYSQL_DSN，跳过需要 MySQL 的测试")
	}
	st, err := Open(context.Background(), dsn)
	if err != nil {
		t.Fatalf("连接测试数据库: %v", err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

// allTables 是本包用到的全部表。每个测试开始时清空，让测试互不影响。
var allTables = []string{"session_records", "session_messages", "api_keys", "task_events", "usage_ledger", "skills", "skill_usage", "tasks", "batches", "model_prices", "tenant_accounts", "tenants"}

func cleanTables(t *testing.T, st *Store) {
	t.Helper()
	for _, tb := range allTables {
		if _, err := st.db.Exec("DELETE FROM " + tb); err != nil {
			t.Fatalf("清空 %s: %v", tb, err)
		}
	}
}

// newTenant 建一个租户并返回。
func newTenant(t *testing.T, st *Store, ctx context.Context, name string, quota int64) Tenant {
	t.Helper()
	if err := st.CreateTenant(ctx, Tenant{Name: name, QuotaLimit: quota}); err != nil {
		t.Fatal(err)
	}
	tenant, err := st.GetTenantByName(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	return tenant
}

func TestTenantChargeStopsAtLimit(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	cleanTables(t, st)
	tenant := newTenant(t, st, ctx, "alpha", 100)

	if err := st.CreateTenant(ctx, Tenant{Name: "alpha", QuotaLimit: 100}); !IsDuplicate(err) {
		t.Errorf("重复的租户名应报已存在，实际 %v", err)
	}

	// 每次扣 30：扣三次后剩 10，第四次只扣 10，可用额度停在 0，不出现负数。
	var total int64
	for _, want := range []int64{30, 30, 30, 10, 0} {
		acc, charged, err := st.Charge(ctx, tenant.ID, 30)
		if err != nil {
			t.Fatalf("扣减失败: %v", err)
		}
		if charged != want {
			t.Errorf("这次应扣 %d，实际扣了 %d", want, charged)
		}
		total += charged
		if acc.Available != 100-total || acc.Used != total || acc.Available < 0 {
			t.Errorf("扣减后账户不对: %+v", acc)
		}
	}

	// 多个任务同时扣减：总额不会超过上限。
	cleanTables(t, st)
	tenant = newTenant(t, st, ctx, "beta", 100)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var sum int64
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, charged, err := st.Charge(ctx, tenant.ID, 7)
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			sum += charged
			mu.Unlock()
		}()
	}
	wg.Wait()
	// 上限 100，每次最多扣 7：14 次扣满 98，最后一次只扣 2。
	if sum != 100 {
		t.Errorf("并发扣减总共扣了 %d，应为 100", sum)
	}
	if acc, _ := st.Account(ctx, tenant.ID); acc.Used != 100 || acc.Available != 0 {
		t.Errorf("并发扣减后账户不对: %+v", acc)
	}

	// 额度上限不能调到比已用额度还低。
	if err := st.SetQuota(ctx, tenant.ID, 99); err != ErrQuotaBelowUsed {
		t.Errorf("上限低于已用额度时应拒绝，实际 %v", err)
	}
	if acc, _ := st.Account(ctx, tenant.ID); acc.Limit != 100 {
		t.Errorf("被拒绝的修改不应生效: %+v", acc)
	}
	if err := st.SetQuota(ctx, tenant.ID, 150); err != nil {
		t.Fatalf("调高上限应成功: %v", err)
	}
	if acc, _ := st.Account(ctx, tenant.ID); acc.Limit != 150 || acc.Available != 50 {
		t.Errorf("调高上限后账户不对: %+v", acc)
	}
	if err := st.SetQuota(ctx, tenant.ID, 150); err != nil {
		t.Errorf("改成相同的上限不应报错: %v", err)
	}
}

func TestCreateBatchWithTasksAndIdempotency(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	cleanTables(t, st)
	tenant := newTenant(t, st, ctx, "beta", 1000)
	batch, tasks, err := st.CreateBatchWithTasks(ctx, Batch{TenantID: tenant.ID, Instruction: "修复登录问题", Model: "qwen", MaxRuntimeSeconds: 600},
		[]TaskInput{{RepoURL: "https://a", IdempotencyKey: "run-1"}, {RepoURL: "https://b"}, {RepoURL: "https://c", Instruction: "自定义指令"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 3 {
		t.Fatalf("应创建 3 个任务，实际 %d", len(tasks))
	}
	first := tasks[0]
	if first.Status != StatusQueued || first.Attempts != 0 || first.BatchID != batch.ID || first.StartedAt != nil {
		t.Errorf("任务初始状态不对: %+v", first)
	}
	if first.Instruction != "修复登录问题" || tasks[2].Instruction != "自定义指令" {
		t.Errorf("没有单独指令的任务应使用批次指令: %+v", tasks)
	}
	for i := 1; i < len(tasks); i++ {
		if tasks[i].ID <= tasks[i-1].ID {
			t.Errorf("同一批任务的标识应递增: %s, %s", tasks[i-1].ID, tasks[i].ID)
		}
	}

	// 第二次提交撞上幂等键：整批失败，批次也没有建立。
	_, _, err = st.CreateBatchWithTasks(ctx, Batch{TenantID: tenant.ID, Instruction: "再来一次", Model: "qwen", MaxRuntimeSeconds: 600},
		[]TaskInput{{RepoURL: "https://d", IdempotencyKey: "run-1"}})
	if !IsDuplicate(err) {
		t.Errorf("重复的幂等键应报已存在，实际 %v", err)
	}
	if batches, _ := st.ListBatches(ctx, tenant.ID, "", 10); len(batches) != 1 {
		t.Errorf("失败的那次提交不应留下批次，实际有 %d 个", len(batches))
	}
	if list, _ := st.ListTasks(ctx, TaskFilter{TenantID: tenant.ID}); len(list) != 3 {
		t.Errorf("失败的那次提交不应留下任务，实际有 %d 个", len(list))
	}
	// 不带幂等键的任务可以有任意多个。
	if _, _, err := st.CreateBatchWithTasks(ctx, Batch{TenantID: tenant.ID, Instruction: "y", Model: "qwen", MaxRuntimeSeconds: 600},
		[]TaskInput{{RepoURL: "https://e"}, {RepoURL: "https://f"}}); err != nil {
		t.Errorf("不带幂等键的任务不应互相冲突: %v", err)
	}
	old, err := st.GetTaskByKey(ctx, tenant.ID, "run-1")
	if err != nil || old.RepoURL != "https://a" {
		t.Errorf("按幂等键取任务不对: %+v %v", old, err)
	}
}

func TestClaimTaskOnlyOneWorkerWins(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	cleanTables(t, st)
	tenant := newTenant(t, st, ctx, "gamma", 10_000)
	_, tasks, err := st.CreateBatchWithTasks(ctx, Batch{TenantID: tenant.ID, Instruction: "x", Model: "m", MaxRuntimeSeconds: 60},
		[]TaskInput{{RepoURL: "r"}})
	if err != nil {
		t.Fatal(err)
	}
	taskID := tasks[0].ID
	var wg sync.WaitGroup
	var mu sync.Mutex
	var winners []string
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			worker := fmt.Sprintf("worker-%d", i)
			_, ok, err := st.ClaimTask(ctx, taskID, worker)
			if err != nil {
				t.Error(err)
				return
			}
			if ok {
				mu.Lock()
				winners = append(winners, worker)
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	if len(winners) != 1 {
		t.Fatalf("有 %d 个 worker 同时领到了任务: %v", len(winners), winners)
	}
	got, _ := st.GetTask(ctx, taskID)
	if got.Status != StatusRunning || got.WorkerID != winners[0] || got.Attempts != 1 || got.StartedAt == nil {
		t.Errorf("领取后的任务不对: %+v", got)
	}
	// 已经在运行的任务再次领取会失败，调用方拿到任务当前的内容。
	_, ok, err := st.ClaimTask(ctx, taskID, "worker-late")
	if err != nil || ok {
		t.Errorf("运行中的任务不应被再次领取: %v %v", ok, err)
	}
	// 不存在的任务返回记录不存在。
	if _, _, err := st.ClaimTask(ctx, "00000000000000000000000000", "w"); !IsNotFound(err) {
		t.Errorf("领取不存在的任务应报记录不存在，实际 %v", err)
	}
}

func TestCancelTask(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	cleanTables(t, st)
	tenant := newTenant(t, st, ctx, "delta", 100)
	_, tasks, err := st.CreateBatchWithTasks(ctx, Batch{TenantID: tenant.ID, Instruction: "x", Model: "m", MaxRuntimeSeconds: 60},
		[]TaskInput{{RepoURL: "a"}, {RepoURL: "b"}})
	if err != nil {
		t.Fatal(err)
	}
	queued, running := tasks[0].ID, tasks[1].ID
	if _, ok, _ := st.ClaimTask(ctx, running, "w1"); !ok {
		t.Fatal("领取应成功")
	}

	// 排队中的任务直接变成已取消。
	if changed, err := st.CancelTask(ctx, queued); err != nil || !changed {
		t.Fatalf("取消排队中的任务应生效: %v %v", changed, err)
	}
	got, _ := st.GetTask(ctx, queued)
	if got.Status != StatusCancelled || !got.CancelRequested || got.FinishedAt == nil {
		t.Errorf("排队中的任务取消后应直接结束: %+v", got)
	}
	// 已取消的任务不能再被领取。
	if _, ok, _ := st.ClaimTask(ctx, queued, "w2"); ok {
		t.Error("已取消的任务不应被领取")
	}

	// 运行中的任务只设置取消标记，等 worker 自己停下。
	if changed, err := st.CancelTask(ctx, running); err != nil || !changed {
		t.Fatalf("取消运行中的任务应生效: %v %v", changed, err)
	}
	got, _ = st.GetTask(ctx, running)
	if got.Status != StatusRunning || !got.CancelRequested || got.FinishedAt != nil {
		t.Errorf("运行中的任务取消后应仍在运行并带上取消标记: %+v", got)
	}
	// 已经结束的任务无法取消。
	if changed, _ := st.CancelTask(ctx, queued); changed {
		t.Error("已取消的任务不应再次被取消")
	}
}

func TestFinishTaskAndStuckRequeue(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	cleanTables(t, st)
	tenant := newTenant(t, st, ctx, "epsilon", 100)
	_, tasks, err := st.CreateBatchWithTasks(ctx, Batch{TenantID: tenant.ID, Instruction: "x", Model: "m", MaxRuntimeSeconds: 60},
		[]TaskInput{{RepoURL: "a"}, {RepoURL: "b"}, {RepoURL: "c"}})
	if err != nil {
		t.Fatal(err)
	}
	done, crashed, exhausted := tasks[0].ID, tasks[1].ID, tasks[2].ID
	for _, id := range []ID{done, crashed, exhausted} {
		if _, ok, _ := st.ClaimTask(ctx, id, "w1"); !ok {
			t.Fatal("领取应成功")
		}
	}

	// 1. 正常结束：写入状态、结果和用量汇总。
	ok, err := st.FinishTask(ctx, FinishParams{TaskID: done, WorkerID: "w1", Status: StatusSucceeded, Result: map[string]any{"diff": "+1 -0"},
		Usage: Usage{PromptTokens: 1200, CompletionTokens: 80}})
	if err != nil || !ok {
		t.Fatalf("结束任务应生效: %v %v", ok, err)
	}
	got, _ := st.GetTask(ctx, done)
	if got.Status != StatusSucceeded || got.Usage.PromptTokens != 1200 || got.FinishedAt == nil {
		t.Errorf("结束后的任务不对: %+v", got)
	}
	var result map[string]any
	if err := json.Unmarshal([]byte(got.Result), &result); err != nil || result["diff"] != "+1 -0" {
		t.Errorf("结果应存成 JSON: %q %v", got.Result, err)
	}
	// 别的 worker 不能结束不属于自己的任务。
	if ok, _ := st.FinishTask(ctx, FinishParams{TaskID: crashed, WorkerID: "w-other", Status: StatusFailed, LastError: "x"}); ok {
		t.Error("别的 worker 不应能结束这个任务")
	}
	if _, err := st.FinishTask(ctx, FinishParams{TaskID: crashed, WorkerID: "w1", Status: StatusRunning}); err == nil {
		t.Error("结束任务时状态不能是运行中")
	}

	// 2. worker 崩溃：任务停在运行中，很久没有更新。
	stale := time.Now().Add(-2 * time.Hour)
	for _, id := range []ID{crashed, exhausted} {
		if _, err := st.db.Exec("UPDATE tasks SET updated_at = ? WHERE id = ?", stale, id); err != nil {
			t.Fatal(err)
		}
	}
	// 重试次数已用完的任务：先领三次，让它达到上限。
	for i := 0; i < 2; i++ {
		if _, err := st.db.Exec("UPDATE tasks SET status = 'queued' WHERE id = ?", exhausted); err != nil {
			t.Fatal(err)
		}
		if _, ok, _ := st.ClaimTask(ctx, exhausted, "w1"); !ok {
			t.Fatal("领取应成功")
		}
	}
	if _, err := st.db.Exec("UPDATE tasks SET updated_at = ? WHERE id = ?", stale, exhausted); err != nil {
		t.Fatal(err)
	}
	requeued, failed, err := st.RequeueStuck(ctx, time.Hour, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(requeued) != 1 || requeued[0] != crashed || failed != 1 {
		t.Errorf("应放回 %s（且返回它的标识以便补发通知）、标为失败 1 个，实际 %v 和 %d", crashed, requeued, failed)
	}
	got, _ = st.GetTask(ctx, crashed)
	if got.Status != StatusQueued || got.WorkerID != "" || got.Attempts != 1 || got.LastError == "" {
		t.Errorf("失去联系的任务应放回队列: %+v", got)
	}
	// 放回队列时保留了第一次的开始时间，重试时它不丢。
	if got.StartedAt == nil {
		t.Errorf("放回队列的任务应保留开始时间")
	}
	got, _ = st.GetTask(ctx, exhausted)
	if got.Status != StatusFailed || got.Attempts != 3 || got.FinishedAt == nil {
		t.Errorf("重试次数用完的任务应标为失败: %+v", got)
	}

	// 3. 旧 worker 的结果已经过期，不能覆盖任务的当前状态。
	if ok, _ := st.FinishTask(ctx, FinishParams{TaskID: crashed, WorkerID: "w1", Status: StatusSucceeded, Result: "过期结果"}); ok {
		t.Error("任务已放回队列，旧 worker 不应能结束它")
	}
	// 被重新领取后由新的 worker 正常结束。
	if _, ok, _ := st.ClaimTask(ctx, crashed, "w2"); !ok {
		t.Fatal("放回队列的任务应能被重新领取")
	}
	if ok, _ := st.FinishTask(ctx, FinishParams{TaskID: crashed, WorkerID: "w2", Status: StatusCancelled}); !ok {
		t.Error("新 worker 应能结束任务")
	}

	// 按批次统计状态：1 个成功、1 个失败、1 个取消。
	counts, _ := st.CountByStatus(ctx, tasks[0].BatchID)
	if counts[StatusSucceeded] != 1 || counts[StatusFailed] != 1 || counts[StatusCancelled] != 1 || len(counts) != 3 {
		t.Errorf("批次状态统计不对: %v", counts)
	}
}

func TestListTasksPagination(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	cleanTables(t, st)
	tenant := newTenant(t, st, ctx, "zeta", 100)
	_, tasks, err := st.CreateBatchWithTasks(ctx, Batch{TenantID: tenant.ID, Instruction: "x", Model: "m", MaxRuntimeSeconds: 60},
		[]TaskInput{{RepoURL: "a"}, {RepoURL: "b"}, {RepoURL: "c"}, {RepoURL: "d"}, {RepoURL: "e"}})
	if err != nil {
		t.Fatal(err)
	}
	// 从最新的开始，每次两页翻到底。
	var got []ID
	before := ID("")
	for page := 0; page < 4; page++ {
		list, err := st.ListTasks(ctx, TaskFilter{TenantID: tenant.ID, Before: before, Limit: 2})
		if err != nil {
			t.Fatal(err)
		}
		if len(list) == 0 {
			break
		}
		for _, task := range list {
			got = append(got, task.ID)
			before = task.ID
		}
	}
	if len(got) != 5 {
		t.Fatalf("翻页应列出全部 5 个任务，实际 %d 个", len(got))
	}
	// 创建顺序的倒序。
	for i := range got {
		if got[i] != tasks[4-i].ID {
			t.Fatalf("顺序不对: 第 %d 个是 %s，期望 %s", i, got[i], tasks[4-i].ID)
		}
	}
	// 按状态筛选。
	st.ClaimTask(ctx, tasks[0].ID, "w")
	running, _ := st.ListTasks(ctx, TaskFilter{TenantID: tenant.ID, Status: StatusRunning})
	if len(running) != 1 || running[0].ID != tasks[0].ID {
		t.Errorf("按状态筛选不对: %+v", running)
	}
}

func TestUsageLedger(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	cleanTables(t, st)
	tenant := newTenant(t, st, ctx, "eta", 100)
	if err := st.UpsertPrice(ctx, Price{Model: "qwen", PromptPerMillion: 2000, CachedPerMillion: 200, CompletionPerMillion: 8000}); err != nil {
		t.Fatal(err)
	}
	// 重复写入同一模型的单价是更新，不是报错。
	if err := st.UpsertPrice(ctx, Price{Model: "qwen", PromptPerMillion: 3000, CachedPerMillion: 300, CompletionPerMillion: 9000}); err != nil {
		t.Fatal(err)
	}
	price, err := st.Price(ctx, "qwen")
	if err != nil || price.PromptPerMillion != 3000 {
		t.Fatalf("单价不对: %+v %v", price, err)
	}
	if _, err := st.Price(ctx, "no-such-model"); !IsNotFound(err) {
		t.Errorf("不存在的模型应报记录不存在，实际 %v", err)
	}

	taskID := ID("01TASK0000000000000000000")
	entries := []UsageEntry{
		{EventID: UsageEventID(taskID, UsageModel, 1), TaskID: taskID, TenantID: tenant.ID, Turn: 1, Kind: UsageModel, Model: "qwen",
			Usage: Usage{PromptTokens: 1_500_000, CachedTokens: 500_000, CompletionTokens: 1_000_000}, OccurredAt: time.Now()},
		{EventID: UsageEventID(taskID, UsageCompaction, 2), TaskID: taskID, TenantID: tenant.ID, Turn: 2, Kind: UsageCompaction, Model: "qwen",
			Usage: Usage{PromptTokens: 4000, CompletionTokens: 100}, OccurredAt: time.Now()},
	}
	for i := range entries {
		entries[i].Credits = price.Cost(entries[i].Usage)
	}
	n, err := st.AppendUsage(ctx, entries)
	if err != nil || n != 2 {
		t.Fatalf("第一次写入应插入 2 行: %d %v", n, err)
	}
	// 消息队列重复投递：同一批再写一次，一行都不写。
	if n, err := st.AppendUsage(ctx, entries); err != nil || n != 0 {
		t.Errorf("重复写入应被跳过: 插入 %d 行，错误 %v", n, err)
	}
	// 新旧混在一批里：只写入新的。
	third := UsageEntry{EventID: UsageEventID(taskID, UsageModel, 2), TaskID: taskID, TenantID: tenant.ID, Turn: 2, Kind: UsageModel, Model: "qwen",
		Usage: Usage{PromptTokens: 2000, CompletionTokens: 50}, OccurredAt: time.Now()}
	third.Credits = price.Cost(third.Usage)
	if n, err := st.AppendUsage(ctx, []UsageEntry{entries[0], third}); err != nil || n != 1 {
		t.Errorf("混合的一批应只写入新的 1 行: %d %v", n, err)
	}

	list, err := st.ListUsage(ctx, taskID)
	if err != nil || len(list) != 3 {
		t.Fatalf("应有 3 行明细: %d %v", len(list), err)
	}
	if list[0].Kind != UsageModel || list[1].Kind != UsageCompaction || list[0].Credits != 12150 {
		t.Errorf("明细内容不对: %+v", list)
	}
	// 汇总 = 三行之和。
	sum, credits, err := st.SumUsage(ctx, taskID)
	if err != nil || sum.PromptTokens != 1_500_000+4000+2000 || credits != list[0].Credits+list[1].Credits+list[2].Credits {
		t.Errorf("汇总不对: %+v %d %v", sum, credits, err)
	}
	// 租户维度：昨天之前的账单为空，今天的有账。
	if _, creditsBefore, _ := st.TenantUsageSince(ctx, tenant.ID, time.Now().Add(24*time.Hour)); creditsBefore != 0 {
		t.Errorf("未来的时间段不应有账: %d", creditsBefore)
	}
	if _, creditsToday, _ := st.TenantUsageSince(ctx, tenant.ID, time.Now().Add(-24*time.Hour)); creditsToday != credits {
		t.Errorf("租户消费汇总不对: %d", creditsToday)
	}
}

func TestTaskEvents(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	cleanTables(t, st)
	taskID := ID("01TASK0000000000000000000")
	now := time.Now()
	evs := []TaskEvent{
		{TaskID: taskID, Seq: 1, Type: "turn_started", Payload: json.RawMessage(`{"turn":1}`), At: now.Add(-3 * time.Hour)},
		{TaskID: taskID, Seq: 2, Type: "tool_called", Payload: json.RawMessage(`{"turn":1}`), At: now.Add(-2 * time.Hour)},
		{TaskID: taskID, Seq: 3, Type: "tool_finished", Payload: json.RawMessage(`{"turn":1}`), At: now.Add(-1 * time.Hour)},
	}
	n, err := st.AppendEvents(ctx, evs)
	if err != nil || n != 3 {
		t.Fatalf("第一次写入应插入 3 行: %d %v", n, err)
	}
	if n, err := st.AppendEvents(ctx, evs); err != nil || n != 0 {
		t.Errorf("重复写入应被跳过: %d %v", n, err)
	}
	// 内容不是 JSON 的事件整批都不写入。
	bad := []TaskEvent{{TaskID: taskID, Seq: 9, Type: "x", Payload: json.RawMessage(`not json`), At: now}}
	if _, err := st.AppendEvents(ctx, bad); err == nil {
		t.Error("内容不是 JSON 时应报错")
	}
	// 断线重连：补发第 2 号之后的事件。
	replay, err := st.ReplayEvents(ctx, taskID, 1, 10)
	if err != nil || len(replay) != 2 || replay[0].Seq != 2 || replay[1].Seq != 3 {
		t.Fatalf("补发不对: %+v %v", replay, err)
	}
	// 清理过期事件：一次最多删两行。
	deleted, err := st.DeleteEventsBefore(ctx, now.Add(-90*time.Minute), 2)
	if err != nil || deleted != 2 {
		t.Fatalf("第一次清理应删 2 行: %d %v", deleted, err)
	}
	deleted, err = st.DeleteEventsBefore(ctx, now.Add(-90*time.Minute), 2)
	if err != nil || deleted != 0 {
		t.Errorf("没有过期事件时不应删除: %d %v", deleted, err)
	}
	// 按序号顺序读出的顺序
	if replay, _ := st.ReplayEvents(ctx, taskID, 0, 10); len(replay) != 1 || replay[0].Seq != 3 {
		t.Errorf("清理后应只剩第 3 号事件: %+v", replay)
	}
}

// 一个会话里的任务一个做完才能做下一个：上一个任务还在排队或运行时，接新任务的请求被拒绝；
// 结束之后才能接，新任务属于同一个会话。旧数据没有填会话标识时，任务自己就是会话。
func TestFollowUpInSession(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	cleanTables(t, st)
	tenant := newTenant(t, st, ctx, "会话租户", 1000)
	b := Batch{TenantID: tenant.ID, Instruction: "写一个文件", Model: "m", SandboxImage: "img:1", MaxRuntimeSeconds: 90}
	_, tasks, err := st.CreateBatchWithTasks(ctx, b, []TaskInput{{RepoURL: "https://example.com/a.git", BaseBranch: "main", IdempotencyKey: "k1"}})
	if err != nil {
		t.Fatal(err)
	}
	first := tasks[0]
	if first.SessionID != first.ID {
		t.Errorf("新任务自己就是会话的第一个任务: %+v", first)
	}

	// 还在排队：不能接。
	if _, _, err := st.CreateFollowUp(ctx, first, TaskInput{Instruction: "继续"}); err != ErrSessionBusy {
		t.Fatalf("任务还在排队时应拒绝接新任务，实际 %v", err)
	}
	if claimed, ok, _ := st.ClaimTask(ctx, first.ID, "w1"); !ok || claimed.SessionID != first.ID {
		t.Fatal("领取应成功")
	}
	if _, _, err := st.CreateFollowUp(ctx, first, TaskInput{Instruction: "继续"}); err != ErrSessionBusy {
		t.Fatalf("任务运行中应拒绝接新任务，实际 %v", err)
	}
	if ok, _ := st.FinishTask(ctx, FinishParams{TaskID: first.ID, WorkerID: "w1", Status: StatusFailed, LastError: "额度用尽"}); !ok {
		t.Fatal("结束任务应成功")
	}

	// 结束之后：接一个新任务，沿用上一个任务的仓库、分支、模型、镜像和最长运行时间。
	_, follow, err := st.CreateFollowUp(ctx, first, TaskInput{Instruction: "继续上一个回答的后续吧", IdempotencyKey: "k2"})
	if err != nil {
		t.Fatal(err)
	}
	if err != nil || follow.SessionID != first.ID || follow.ID == first.ID || follow.BatchID == first.BatchID || follow.Status != StatusQueued {
		t.Errorf("新任务应属于同一个会话，但有自己的标识和批次: %v %+v", err, follow)
	}
	if follow.RepoURL != first.RepoURL || follow.BaseBranch != "main" || follow.Model != "m" || follow.MaxRuntimeSeconds != 90 || follow.Instruction != "继续上一个回答的后续吧" {
		t.Errorf("新任务应沿用上一个任务的配置: %+v", follow)
	}
	if fb, _ := st.GetBatch(ctx, follow.BatchID); fb.SandboxImage != "img:1" || fb.TenantID != tenant.ID {
		t.Errorf("新任务的批次应沿用原来的镜像: %+v", fb)
	}
	// 新任务在排队：再接一个被拒绝。重复的幂等键按重复处理。
	if _, _, err := st.CreateFollowUp(ctx, first, TaskInput{Instruction: "再接一个"}); err != ErrSessionBusy {
		t.Errorf("新任务还在排队时应拒绝再接，实际 %v", err)
	}
	// 没有写要求时，任务指令是"接着上一次的结果继续。"。
	if claimed, ok, _ := st.ClaimTask(ctx, follow.ID, "w2"); !ok {
		t.Fatal("领取应成功")
	} else if claimed.Instruction != "继续上一个回答的后续吧" {
		t.Errorf("指令不对: %q", claimed.Instruction)
	}
	if ok, _ := st.FinishTask(ctx, FinishParams{TaskID: follow.ID, WorkerID: "w2", Status: StatusSucceeded}); !ok {
		t.Fatal("结束任务应成功")
	}
	_, third, err := st.CreateFollowUp(ctx, first, TaskInput{})
	if err != nil {
		t.Fatal(err)
	}
	if third.Instruction != ContinueInstruction {
		t.Errorf("没有写要求时应使用默认指令，实际 %q", third.Instruction)
	}

	// 会话里的任务按先后排列；用会话里任何一个任务查，都是同一个会话。
	list, err := st.ListSessionTasks(ctx, first.ID)
	if err != nil || len(list) != 3 || list[0].ID != first.ID || list[2].ID != third.ID {
		t.Errorf("会话里应有三个任务: %v %+v", err, list)
	}
	// 最近活动时间：会话里各个任务的更新时间中最晚的那个。
	last, err := st.SessionLastActive(ctx, first.ID)
	if err != nil || last.Before(third.CreatedAt.Add(-time.Millisecond)) {
		t.Errorf("会话最近活动时间不对: %v %v（新任务创建于 %v）", last, err, third.CreatedAt)
	}
	if _, err := st.SessionLastActive(ctx, "01AAAAAAAAAAAAAAAAAAAAAAAA"); err != ErrNotFound {
		t.Errorf("不存在的会话应返回 ErrNotFound，实际 %v", err)
	}
	// 旧数据：会话标识留空的任务，读出来时会话标识是它自己。
	if _, err := st.db.ExecContext(ctx, `UPDATE tasks SET session_id = '' WHERE id = ?`, third.ID); err != nil {
		t.Fatal(err)
	}
	if got, err := st.GetTask(ctx, third.ID); err != nil || got.SessionID != third.ID {
		t.Errorf("旧数据读出来时会话标识应是它自己: %+v %v", got, err)
	}
}

// 多个请求同时要在同一个会话里接新任务：只会成功一个，其余的都被拒绝（会话里已经有一个排队中的任务）。
func TestFollowUpRaceOnlyOneWins(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	cleanTables(t, st)
	tenant := newTenant(t, st, ctx, "并发会话租户", 1000)
	_, tasks, err := st.CreateBatchWithTasks(ctx, Batch{TenantID: tenant.ID, Instruction: "x", Model: "m", MaxRuntimeSeconds: 60}, []TaskInput{{}})
	if err != nil {
		t.Fatal(err)
	}
	first := tasks[0]
	if _, ok, _ := st.ClaimTask(ctx, first.ID, "w1"); !ok {
		t.Fatal("领取应成功")
	}
	if ok, _ := st.FinishTask(ctx, FinishParams{TaskID: first.ID, WorkerID: "w1", Status: StatusSucceeded}); !ok {
		t.Fatal("结束任务应成功")
	}
	const n = 12
	var wg sync.WaitGroup
	results := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, err := st.CreateFollowUp(ctx, first, TaskInput{Instruction: "继续"})
			results <- err
		}()
	}
	wg.Wait()
	close(results)
	won, busy, other := 0, 0, 0
	for err := range results {
		switch {
		case err == nil:
			won++
		case err == ErrSessionBusy:
			busy++
		default:
			other++
			t.Errorf("不应出现别的错误: %v", err)
		}
	}
	if won != 1 || busy != n-1 || other != 0 {
		t.Errorf("应只有一个请求成功: 成功 %d，被拒绝 %d，其他错误 %d", won, busy, other)
	}
	if tasks, _ := st.ListSessionTasks(ctx, first.ID); len(tasks) != 2 {
		t.Errorf("会话里应只多出一个任务: %d 个", len(tasks))
	}
}

// 用户在会话里发消息：会话忙时这句话排队，不建任务；任务结束之后，最早的那条排队的消息成为新任务的指令，
// 其余的继续排队。
func TestSendMessageQueuesWhileSessionIsBusy(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	cleanTables(t, st)
	tenant := newTenant(t, st, ctx, "消息租户", 1000)
	_, tasks, err := st.CreateBatchWithTasks(ctx, Batch{TenantID: tenant.ID, Instruction: "写一个文件", Model: "m", SandboxImage: "img:1", MaxRuntimeSeconds: 90},
		[]TaskInput{{RepoURL: "https://example.com/a.git"}})
	if err != nil {
		t.Fatal(err)
	}
	first := tasks[0]

	// 任务还在排队（会话忙）：消息排队，不建任务。
	sent, err := st.SendMessage(ctx, first, TaskInput{Instruction: "顺便加一个 README", IdempotencyKey: "k1"})
	if err != nil || sent.Task != nil || sent.Message == nil || sent.Message.Status != MessagePending {
		t.Fatalf("会话忙时消息应排队: %+v %v", sent, err)
	}
	if list, err := st.ListPendingMessages(ctx, first.ID); err != nil || len(list) != 1 || list[0].Content != "顺便加一个 README" {
		t.Fatalf("应有一条待处理消息: %v %v", list, err)
	}
	// 同一个幂等键再发：拿回同一条消息，不重复排队。
	again, err := st.SendMessage(ctx, first, TaskInput{Instruction: "顺便加一个 README", IdempotencyKey: "k1"})
	if err != nil || again.Message == nil || again.Message.ID != sent.Message.ID {
		t.Errorf("重复发送应返回原消息: %+v %v", again, err)
	}
	if list, _ := st.ListPendingMessages(ctx, first.ID); len(list) != 1 {
		t.Errorf("重复发送不应再排队一条，实际 %d 条", len(list))
	}
	// 会话忙时，没有内容的"继续"没有意义。
	if _, err := st.SendMessage(ctx, first, TaskInput{}); err != ErrSessionBusy {
		t.Errorf("会话忙时空消息应返回 ErrSessionBusy，实际 %v", err)
	}
	// 会话忙时不把排队的消息升为任务。
	if made, err := st.PromotePending(ctx, 10); err != nil || len(made) != 0 {
		t.Errorf("会话忙时不应建任务: %v %v", made, err)
	}

	// 排队的消息有上限。
	for i := 0; i < MaxPendingMessages-1; i++ {
		if _, err := st.SendMessage(ctx, first, TaskInput{Instruction: "补充"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.SendMessage(ctx, first, TaskInput{Instruction: "太多了"}); err != ErrInboxFull {
		t.Errorf("超过上限应返回 ErrInboxFull，实际 %v", err)
	}
	// 任务把一条消息交给了模型：它离开队列，并记下是在哪个任务里交付的。
	if err := st.MarkMessagesDelivered(ctx, first.ID, first.ID, []string{string(sent.Message.ID)}); err != nil {
		t.Fatal(err)
	}
	if got, err := st.GetMessage(ctx, sent.Message.ID); err != nil || got.Status != MessageDelivered || got.DeliveredTaskID != first.ID {
		t.Errorf("交付后应记下交给的任务: %+v %v", got, err)
	}
	list, _ := st.ListPendingMessages(ctx, first.ID)
	if len(list) != MaxPendingMessages-1 {
		t.Fatalf("交付后应少一条待处理消息，实际 %d 条", len(list))
	}
	oldestID := list[0].ID
	if _, err := st.SendMessage(ctx, first, TaskInput{Instruction: "现在有空位了"}); err != nil {
		t.Errorf("交付之后应有空位，实际 %v", err)
	}

	// 任务结束：最早的那条排队的消息成为新任务的指令，其余的继续排队。
	if _, ok, _ := st.ClaimTask(ctx, first.ID, "w1"); !ok {
		t.Fatal("领取应成功")
	}
	if ok, _ := st.FinishTask(ctx, FinishParams{TaskID: first.ID, WorkerID: "w1", Status: StatusSucceeded}); !ok {
		t.Fatal("结束任务应成功")
	}
	made, err := st.PromotePending(ctx, 10)
	if err != nil || len(made) != 1 {
		t.Fatalf("任务结束后应把一条消息升为任务: %v %v", made, err)
	}
	follow := made[0]
	if follow.Instruction != "补充" || follow.SessionID != first.ID || follow.Status != StatusQueued || follow.RepoURL != "https://example.com/a.git" || follow.Model != "m" {
		t.Errorf("新任务不对: %+v", follow)
	}
	if got, err := st.GetMessage(ctx, oldestID); err != nil || got.Status != MessageDelivered || got.DeliveredTaskID != follow.ID {
		t.Errorf("升为任务的消息应记为已交付，交给的是新任务: %+v %v", got, err)
	}
	if list, _ := st.ListPendingMessages(ctx, first.ID); len(list) != MaxPendingMessages-1 {
		t.Errorf("其余的消息应继续排队，实际 %d 条", len(list))
	}
	// 新任务在排队（会话又忙了）：剩下的消息不再升级。
	if again, err := st.PromotePending(ctx, 10); err != nil || len(again) != 0 {
		t.Errorf("会话又忙时不应再建任务: %v %v", again, err)
	}
	if list, _ := st.ListSessionTasks(ctx, first.ID); len(list) != 2 {
		t.Errorf("会话里应只多出一个任务，实际 %d 个", len(list))
	}
	// 早已交付的消息会被清理，没交付的不会。
	if n, err := st.PruneDeliveredMessages(ctx, time.Hour); err != nil || n != 0 {
		t.Errorf("刚交付的消息不应被清理: %d %v", n, err)
	}
	if n, err := st.PruneDeliveredMessages(ctx, -time.Second); err != nil || n != 2 {
		t.Errorf("已交付的两条应被清理: %d %v", n, err)
	}
	if list, _ := st.ListPendingMessages(ctx, first.ID); len(list) != MaxPendingMessages-1 {
		t.Errorf("没交付的消息不应被清理，实际剩 %d 条", len(list))
	}
}

// 会话空闲时发消息：直接成为新任务的指令，不进队列。重复发送返回同一个任务。
func TestSendMessageStartsTaskWhenSessionIsIdle(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	cleanTables(t, st)
	tenant := newTenant(t, st, ctx, "空闲消息租户", 1000)
	_, tasks, err := st.CreateBatchWithTasks(ctx, Batch{TenantID: tenant.ID, Instruction: "写一个文件", Model: "m", MaxRuntimeSeconds: 90}, []TaskInput{{}})
	if err != nil {
		t.Fatal(err)
	}
	first := tasks[0]
	if _, ok, _ := st.ClaimTask(ctx, first.ID, "w1"); !ok {
		t.Fatal("领取应成功")
	}
	if ok, _ := st.FinishTask(ctx, FinishParams{TaskID: first.ID, WorkerID: "w1", Status: StatusSucceeded}); !ok {
		t.Fatal("结束任务应成功")
	}
	sent, err := st.SendMessage(ctx, first, TaskInput{Instruction: "再改一下", IdempotencyKey: "x"})
	if err != nil || sent.Task == nil || sent.Message != nil {
		t.Fatalf("会话空闲时应直接建任务: %+v %v", sent, err)
	}
	if sent.Task.Instruction != "再改一下" || sent.Task.SessionID != first.ID || sent.Task.Status != StatusQueued {
		t.Errorf("新任务不对: %+v", sent.Task)
	}
	if list, err := st.ListPendingMessages(ctx, first.ID); err != nil || len(list) != 0 {
		t.Errorf("会话空闲时不应有排队的消息: %v %v", list, err)
	}
	// 重复发送返回同一个任务。
	if again, err := st.SendMessage(ctx, first, TaskInput{Instruction: "再改一下", IdempotencyKey: "x"}); err != nil || again.Task == nil || again.Task.ID != sent.Task.ID {
		t.Errorf("重复发送应返回原任务: %+v %v", again, err)
	}
	if list, _ := st.ListSessionTasks(ctx, first.ID); len(list) != 2 {
		t.Errorf("重复发送不应多建任务，实际 %d 个任务", len(list))
	}
}

// 多个请求同时向一个空闲的会话发消息：只有一个直接成为任务，其余的排队，消息一条不少。
func TestSendMessageRaceKeepsEveryMessage(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	cleanTables(t, st)
	tenant := newTenant(t, st, ctx, "并发消息租户", 1000)
	_, tasks, err := st.CreateBatchWithTasks(ctx, Batch{TenantID: tenant.ID, Instruction: "写一个文件", Model: "m", MaxRuntimeSeconds: 90}, []TaskInput{{}})
	if err != nil {
		t.Fatal(err)
	}
	first := tasks[0]
	if _, ok, _ := st.ClaimTask(ctx, first.ID, "w1"); !ok {
		t.Fatal("领取应成功")
	}
	if ok, _ := st.FinishTask(ctx, FinishParams{TaskID: first.ID, WorkerID: "w1", Status: StatusSucceeded}); !ok {
		t.Fatal("结束任务应成功")
	}
	const n = 12
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := st.SendMessage(ctx, first, TaskInput{Instruction: "补充"}); err != nil {
				t.Errorf("不应出现错误: %v", err)
			}
		}()
	}
	wg.Wait()
	if list, _ := st.ListSessionTasks(ctx, first.ID); len(list) != 2 {
		t.Errorf("应只建出一个任务，实际会话里有 %d 个任务", len(list))
	}
	if list, _ := st.ListPendingMessages(ctx, first.ID); len(list) != n-1 {
		t.Errorf("其余 %d 条消息应全部在队列里，实际 %d 条", n-1, len(list))
	}
}

// 多个 worker 同时把空闲会话里排队的消息升为任务：只会建出一个任务。
func TestPromotePendingIsSafeUnderConcurrency(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	cleanTables(t, st)
	tenant := newTenant(t, st, ctx, "并发升任务租户", 1000)
	_, tasks, err := st.CreateBatchWithTasks(ctx, Batch{TenantID: tenant.ID, Instruction: "写一个文件", Model: "m", MaxRuntimeSeconds: 60}, []TaskInput{{}})
	if err != nil {
		t.Fatal(err)
	}
	first := tasks[0]
	if _, ok, _ := st.ClaimTask(ctx, first.ID, "w1"); !ok {
		t.Fatal("领取应成功")
	}
	if _, err := st.SendMessage(ctx, first, TaskInput{Instruction: "补充"}); err != nil {
		t.Fatal(err)
	}
	if ok, _ := st.FinishTask(ctx, FinishParams{TaskID: first.ID, WorkerID: "w1", Status: StatusSucceeded}); !ok {
		t.Fatal("结束任务应成功")
	}
	const n = 8
	var wg sync.WaitGroup
	var mu sync.Mutex
	total := 0
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			made, err := st.PromotePending(ctx, 10)
			if err != nil {
				t.Errorf("PromotePending: %v", err)
				return
			}
			mu.Lock()
			total += len(made)
			mu.Unlock()
		}()
	}
	wg.Wait()
	if total != 1 {
		t.Errorf("并发的升级只应建出一个任务，实际 %d 个", total)
	}
	if list, _ := st.ListSessionTasks(ctx, first.ID); len(list) != 2 {
		t.Errorf("会话里应只多出一个任务，实际 %d 个", len(list))
	}
}
