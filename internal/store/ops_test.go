package store

import (
	"context"
	"testing"
	"time"
)

// 这一组测试需要真实的 MySQL，连接方式同 integration_test.go。

func TestAPIKeys(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	cleanTables(t, st)
	tenant := newTenant(t, st, ctx, "密钥租户", 100)
	other := newTenant(t, st, ctx, "别的租户", 100)

	k, err := st.CreateAPIKey(ctx, tenant.ID, "测试")
	if err != nil {
		t.Fatal(err)
	}
	if len(k.Secret) < 30 || k.Prefix != k.Secret[:10] {
		t.Fatalf("密钥格式不对: %+v", k)
	}
	// 按密钥能找到租户；错误的密钥查不到。
	got, err := st.TenantForKey(ctx, k.Secret)
	if err != nil || got != tenant.ID {
		t.Fatalf("应按密钥找到租户: %q %v", got, err)
	}
	if _, err := st.TenantForKey(ctx, "cy_not_a_key"); err != ErrBadKey {
		t.Errorf("不存在的密钥应返回 ErrBadKey，实际 %v", err)
	}
	// 最近使用时间只更新，不报错。
	st.TouchAPIKey(ctx, k.Secret)
	st.TouchAPIKey(ctx, "cy_not_a_key")
	keys, err := st.ListAPIKeys(ctx, tenant.ID)
	if err != nil || len(keys) != 1 || keys[0].LastUsedAt == nil || keys[0].Revoked {
		t.Fatalf("列出的密钥不对: %+v %v", keys, err)
	}
	// 别的租户不能吊销它。
	if _, ok, _ := st.RevokeAPIKey(ctx, other.ID, k.ID); ok {
		t.Error("别的租户不应能吊销")
	}
	if _, ok, err := st.RevokeAPIKey(ctx, tenant.ID, k.ID); !ok || err != nil {
		t.Fatalf("吊销应成功: %v %v", ok, err)
	}
	if _, err := st.TenantForKey(ctx, k.Secret); err != ErrBadKey {
		t.Errorf("吊销后密钥应失效: %v", err)
	}
	// 吊销两次：第二次没有改动。
	if _, ok, _ := st.RevokeAPIKey(ctx, tenant.ID, k.ID); ok {
		t.Error("重复吊销不应再生效")
	}
}

func TestRepairQueries(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	cleanTables(t, st)
	tenant := newTenant(t, st, ctx, "修补租户", 1_000_000)
	b := Batch{TenantID: tenant.ID, Instruction: "x", Model: "m", MaxRuntimeSeconds: 60}
	_, tasks, err := st.CreateBatchWithTasks(ctx, b, []TaskInput{
		{IdempotencyKey: "a", RepoURL: "r"}, {IdempotencyKey: "b", RepoURL: "r"},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 刚写入的任务不算"没人通知"：更新时间很新。
	if stale, err := st.ListStaleQueued(ctx, time.Minute, 10); err != nil || len(stale) != 0 {
		t.Fatalf("刚写入的任务不应被列为没人通知: %v %v", stale, err)
	}
	if _, err := st.db.Exec("UPDATE tasks SET updated_at = ? WHERE id = ?", time.Now().Add(-2*time.Minute), tasks[0].ID); err != nil {
		t.Fatal(err)
	}
	stale, err := st.ListStaleQueued(ctx, time.Minute, 10)
	if err != nil || len(stale) != 1 || stale[0].ID != tasks[0].ID {
		t.Fatalf("应只列出超时没更新的那个: %+v %v", stale, err)
	}
	// 已经被领取的任务不算排队中。
	if _, ok, _ := st.ClaimTask(ctx, tasks[0].ID, "w1"); !ok {
		t.Fatal("领取应成功")
	}
	if stale, err := st.ListStaleQueued(ctx, time.Minute, 10); err != nil || len(stale) != 0 {
		t.Fatalf("已被领取的任务不应被列为没人通知: %+v %v", stale, err)
	}

	// 事件序号：恢复运行时要从已有最大序号接着编号。
	if seq, err := st.LastEventSeq(ctx, tasks[1].ID); err != nil || seq != 0 {
		t.Fatalf("没有事件时应为 0: %d %v", seq, err)
	}
	_, _ = st.AppendEvents(ctx, []TaskEvent{
		{TaskID: tasks[1].ID, Seq: 1, Type: "turn_started", Payload: []byte(`{}`), At: time.Now()},
		{TaskID: tasks[1].ID, Seq: 5, Type: "run_finished", Payload: []byte(`{}`), At: time.Now()},
	})
	if seq, err := st.LastEventSeq(ctx, tasks[1].ID); err != nil || seq != 5 {
		t.Fatalf("应为最大序号 5: %d %v", seq, err)
	}
}

// 对账查询：账本积分少于账户已用额度的租户要能被找出来。
func TestListLedgerBelowAccount(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	cleanTables(t, st)
	tenant := newTenant(t, st, ctx, "对账租户", 10_000)
	taskID, err := NewID()
	if err != nil {
		t.Fatal(err)
	}
	other := newTenant(t, st, ctx, "没有账本的租户", 10_000)
	entry := UsageEntry{EventID: UsageEventID(taskID, UsageModel, 1), TaskID: taskID, TenantID: tenant.ID,
		Turn: 1, Kind: UsageModel, Model: "m", Usage: Usage{PromptTokens: 600}, Credits: 600, OccurredAt: time.Now()}
	if _, err := st.AppendUsage(ctx, []UsageEntry{entry}); err != nil {
		t.Fatal(err)
	}

	// 账本 600，账户已用不超过 600：对得上。额度用尽时账户扣得比账本少，也算对得上。
	for _, c := range []int64{500, 100} {
		if _, _, err := st.Charge(ctx, tenant.ID, c); err != nil {
			t.Fatal(err)
		}
	}
	if gaps, err := st.ListLedgerBelowAccount(ctx); err != nil || len(gaps) != 0 {
		t.Fatalf("账本不少于账户已用时不应列出任何租户: %+v %v", gaps, err)
	}
	// 再扣一笔没有对应账本的用量：账本 600，账户已用 800。
	if _, _, err := st.Charge(ctx, tenant.ID, 200); err != nil {
		t.Fatal(err)
	}
	gaps, err := st.ListLedgerBelowAccount(ctx)
	if err != nil || len(gaps) != 1 || gaps[0].TenantID != tenant.ID || gaps[0].LedgerCredits != 600 || gaps[0].Used != 800 {
		t.Fatalf("应列出账本少于账户的那个租户: %+v %v", gaps, err)
	}
	// 没有账本、也没有扣减的租户不在列表里。
	for _, g := range gaps {
		if g.TenantID == other.ID {
			t.Errorf("没有用量的租户不应被列出: %+v", g)
		}
	}
}
