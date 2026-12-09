package billing

import (
	"bytes"
	"context"
	"database/sql"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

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
	if err := queue.EnsureTopics([]string{kafka}, queue.DefaultTopicSpecs, 1); err != nil {
		t.Fatal(err)
	}
	return st, []string{kafka}
}

func startBilling(t *testing.T, st *store.Store, brokers []string, log *slog.Logger) *Billing {
	t.Helper()
	b := New(Config{KafkaBrokers: brokers, ReconcileEvery: time.Hour}, st, log)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = b.Run(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("计费进程没有在 10 秒内停止")
		}
	})
	return b
}

func newBillingTask(t *testing.T, st *store.Store) (store.Tenant, store.Task) {
	t.Helper()
	ctx := context.Background()
	if err := st.UpsertPrice(ctx, store.Price{Model: "m1", PromptPerMillion: 2_000_000, CachedPerMillion: 200_000, CompletionPerMillion: 6_000_000}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateTenant(ctx, store.Tenant{Name: "计费租户", QuotaLimit: 10_000}); err != nil {
		t.Fatal(err)
	}
	tenant, err := st.GetTenantByName(ctx, "计费租户")
	if err != nil {
		t.Fatal(err)
	}
	_, tasks, err := st.CreateBatchWithTasks(ctx, store.Batch{TenantID: tenant.ID, Instruction: "x", Model: "m1", MaxRuntimeSeconds: 60},
		[]store.TaskInput{{RepoURL: "r"}})
	if err != nil {
		t.Fatal(err)
	}
	return tenant, tasks[0]
}

// 用量入账：重复投递的事件只记一笔；积分按单价逐笔计算。
func TestBillingRecordsUsage(t *testing.T) {
	st, brokers := testEnv(t)
	ctx := context.Background()
	tenant, task := newBillingTask(t, st)

	prod, err := queue.NewProducer(brokers, "billing-test")
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	startBilling(t, st, brokers, slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})))
	time.Sleep(3 * time.Second) // 等消费组加入

	// 两笔用量，其中第一笔被投递两次。
	at := time.Now()
	first := queue.NewUsageMessage(task.ID, tenant.ID, queue.UsageModel, 1, "m1", store.Usage{PromptTokens: 1000, CachedTokens: 400, CompletionTokens: 50}, at)
	second := queue.NewUsageMessage(task.ID, tenant.ID, queue.UsageCompaction, 1, "m1", store.Usage{PromptTokens: 2000, CompletionTokens: 100}, at)
	publish := func(m queue.UsageMessage) {
		t.Helper()
		pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if err := prod.Publish(pctx, queue.TopicUsage, string(tenant.ID), m); err != nil {
			t.Fatal(err)
		}
	}
	publish(first)
	publish(first)
	publish(second)
	waitFor(t, func() bool { return rowCount(t, st, task.ID) == 2 }, 20*time.Second, "用量没有入账")
	// 重复的那一笔再等一会也不应出现。
	time.Sleep(500 * time.Millisecond)
	entries, _ := st.ListUsage(ctx, task.ID)
	if len(entries) != 2 {
		t.Fatalf("重复投递的事件不应重复入账: %d 行", len(entries))
	}
	// 积分按单价逐笔计算：600 个未命中缓存的输入 token、400 个命中缓存的、50 个输出。
	if entries[0].Credits != 1200+80+300 || entries[1].Credits != 4000+600 {
		t.Errorf("积分计算不对: %+v", entries)
	}

	// 入账不改动额度：额度由 worker 在每次请求之后直接扣减。
	if acc, _ := st.Account(ctx, tenant.ID); acc.Used != 0 || acc.Available != 10_000 {
		t.Errorf("入账不应扣减额度: %+v", acc)
	}

	// 没有配置单价的模型：token 照常入账，积分记为零。
	other := queue.NewUsageMessage(task.ID, tenant.ID, queue.UsageModel, 9, "unknown-model", store.Usage{PromptTokens: 100}, at)
	publish(other)
	waitFor(t, func() bool { return rowCount(t, st, task.ID) == 3 }, 20*time.Second, "未知模型的用量没有入账")
	entries, _ = st.ListUsage(ctx, task.ID)
	if entries[2].Credits != 0 {
		t.Errorf("没有单价的模型积分应为零: %+v", entries[2])
	}
}

// 对账：账本比账户少（账户扣了额度、账本没有对应的记录）时，能把这个租户找出来并记日志。
func TestReconcileFindsMissingEntries(t *testing.T) {
	st, _ := testEnv(t)
	ctx := context.Background()
	tenant, task := newBillingTask(t, st)

	// 账本里有一笔 1200 积分，账户却扣了 1800：有 600 积分的用量没有入账。
	if _, err := st.AppendUsage(ctx, []store.UsageEntry{{
		EventID: store.UsageEventID(task.ID, store.UsageModel, 1), TaskID: task.ID, TenantID: tenant.ID, Turn: 1,
		Kind: store.UsageModel, Model: "m1", OccurredAt: time.Now(), Usage: store.Usage{PromptTokens: 600}, Credits: 1200,
	}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.Charge(ctx, tenant.ID, 1800); err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	b := New(Config{KafkaBrokers: []string{"unused"}}, st, slog.New(slog.NewTextHandler(&buf, nil)))
	b.reconcile(ctx)
	if out := buf.String(); !strings.Contains(out, "账本积分少于账户已用额度") {
		t.Errorf("对账应发现账本与账户不一致，实际输出:\n%s", out)
	}
	// 任务表上的用量汇总和账本不一致时同样要报出来：先领取并结束这个任务。
	if _, ok, _ := st.ClaimTask(ctx, task.ID, "w1"); !ok {
		t.Fatal("领取应成功")
	}
	if ok, err := st.FinishTask(ctx, store.FinishParams{TaskID: task.ID, WorkerID: "w1", Status: store.StatusSucceeded,
		Usage: store.Usage{PromptTokens: 999}}); !ok || err != nil {
		t.Fatal("结束任务应成功")
	}
	buf.Reset()
	b.reconcile(ctx)
	if out := buf.String(); !strings.Contains(out, "账本与任务表的用量不一致") {
		t.Errorf("对账应发现账本与任务表不一致，实际输出:\n%s", out)
	}
}

func rowCount(t *testing.T, st *store.Store, taskID store.ID) int {
	t.Helper()
	entries, err := st.ListUsage(context.Background(), taskID)
	if err != nil {
		t.Fatal(err)
	}
	return len(entries)
}

func waitFor(t *testing.T, cond func() bool, d time.Duration, msg string) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal(msg)
}
