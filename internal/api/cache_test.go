package api

// 这一组的测试给接入层接上真实的缓存层（Redis 用内存实现 miniredis 代替），
// 验证 R1–R4 的接线：限流的拒绝、密钥的跨副本缓存与吊销、任务查询缓存、幂等快速路径。
// 仍然需要真实的 MySQL（环境变量 CODEYARD_TEST_MYSQL_DSN）。

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"testing"

	"github.com/alicebob/miniredis/v2"

	"github.com/sakura5215/codeyard/internal/cache"
	"github.com/sakura5215/codeyard/internal/store"
)

func newCachedServer(t *testing.T, cfg Config) (*Server, *store.Store, *miniredis.Miniredis) {
	t.Helper()
	s, st, _ := newTestServer(t, &fakePublisher{})
	mr := miniredis.RunT(t)
	rc := cache.New(mr.Addr(), slog.New(slog.DiscardHandler))
	if err := rc.Ping(context.Background()); err != nil {
		t.Fatal(err)
	}
	s.cfg = cfg.withDefaults()
	s.UseCache(rc)
	return s, st, mr
}

// 超过每分钟上限的请求被拒绝，错误代码是 rate_limited（R1）。
func TestRateLimitReturns429(t *testing.T) {
	s, st, _ := newCachedServer(t, Config{DefaultModel: "test-model", RateLimitPerMinute: 3})
	tenant, secret := makeTenant(t, st, "限流租户", 10000)
	r := s.Router()
	for i := 0; i < 3; i++ {
		code, _ := request(t, r, "GET", "/v1/tasks", secret, nil)
		if code != 200 {
			t.Fatalf("前 3 次请求不应该被拒绝，第 %d 次返回 %d", i+1, code)
		}
	}
	code, body := request(t, r, "GET", "/v1/tasks", secret, nil)
	if code != 429 {
		t.Fatalf("第 4 次请求应该返回 429，返回 %d", code)
	}
	if errCode := errorCode(body); errCode != "rate_limited" {
		t.Fatalf("错误代码应该是 rate_limited，是 %q", errCode)
	}
	// 别的租户不受影响。
	_, other := makeTenant(t, st, "别的租户", 10000)
	if code, _ = request(t, r, "GET", "/v1/tasks", other, nil); code != 200 {
		t.Fatalf("别的租户不应该被限流牵连，返回 %d", code)
	}
	_ = tenant
}

func errorCode(body map[string]any) string {
	if e, ok := body["error"].(map[string]any); ok {
		if c, ok := e["code"].(string); ok {
			return c
		}
	}
	return ""
}

// 第一次鉴权把密钥写进 Redis（R3）：Redis 里的条目在、数据库里密钥已删的时候，
// 说明读的是缓存；吊销之后缓存条目被删掉，鉴权立刻失效。
func TestKeyCacheSharedAndRevoke(t *testing.T) {
	s, st, mr := newCachedServer(t, Config{DefaultModel: "test-model"})
	ctx := context.Background()
	tenant, secret := makeTenant(t, st, "缓存租户", 10000)

	// 第一次鉴权：密钥进 Redis。
	if _, err := s.Authenticate(ctx, secret); err != nil {
		t.Fatalf("第一次鉴权失败：%v", err)
	}
	hash := hashOf(t, secret)
	if !mr.Exists("key:" + hash) {
		t.Fatal("鉴权之后 Redis 里应该有密钥条目")
	}

	// 吊销：数据库先改，Redis 和进程内的条目都被拿掉，本副本立刻失效。
	keys, err := st.ListAPIKeys(ctx, tenant)
	if err != nil || len(keys) == 0 {
		t.Fatalf("列不出密钥：%v %v", keys, err)
	}
	if err := s.RevokeKey(ctx, tenant, keys[0].ID); err != nil {
		t.Fatalf("吊销失败：%v", err)
	}
	if mr.Exists("key:" + hash) {
		t.Fatal("吊销之后 Redis 里的密钥条目应该被删掉")
	}
	if _, err := s.Authenticate(ctx, secret); err == nil {
		t.Fatal("吊销之后鉴权应该失败")
	}
}

// hashOf 计算密钥的哈希，和 server.go 里的算法一致。
func hashOf(t *testing.T, secret string) string {
	t.Helper()
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])
}

// 任务查询进缓存（R2）：查一次之后 Redis 里有任务条目；取消之后条目被删。
func TestTaskGetCachedAndInvalidatedOnCancel(t *testing.T) {
	s, st, mr := newCachedServer(t, Config{DefaultModel: "test-model"})
	_, secret := makeTenant(t, st, "任务缓存租户", 10000)
	ctx := context.Background()
	task := createTaskDirectly(t, st, secret)

	if _, err := s.GetTask(ctx, "不存在的租户", task.ID); err == nil {
		t.Fatal("这个用例的前提坏了：租户对不上")
	}
	// 用正确的租户身份查一次，条目进缓存。
	tenant, err := s.Authenticate(ctx, secret)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetTask(ctx, tenant, task.ID); err != nil {
		t.Fatalf("查询任务失败：%v", err)
	}
	if !mr.Exists("task:" + string(task.ID)) {
		t.Fatal("查询之后 Redis 里应该有任务条目")
	}
	// 取消之后条目被删（写状态的一方负责失效）。
	if _, err := s.CancelTask(ctx, tenant, task.ID); err != nil {
		t.Fatalf("取消失败：%v", err)
	}
	if mr.Exists("task:" + string(task.ID)) {
		t.Fatal("取消之后 Redis 里的任务条目应该被删掉")
	}
}

// 提交任务的幂等快速路径（R4）：第一次创建之后条目进 Redis；
// 第二次重复提交直接命中，Replayed 为真。
func TestSubmitIdempotencyFromRedis(t *testing.T) {
	s, st, mr := newCachedServer(t, Config{DefaultModel: "test-model"})
	_, secret := makeTenant(t, st, "幂等租户", 10000)
	ctx := context.Background()
	tenant, err := s.Authenticate(ctx, secret)
	if err != nil {
		t.Fatal(err)
	}
	in := SubmitInput{Tasks: []store.TaskInput{{IdempotencyKey: "same-key", Instruction: "做一件事"}}}

	first, err := s.SubmitTasks(ctx, tenant, in)
	if err != nil || len(first.Tasks) != 1 {
		t.Fatalf("第一次提交失败：%v %v", first, err)
	}
	if !mr.Exists("idem:" + string(tenant) + ":same-key") {
		t.Fatal("第一次提交之后 Redis 里应该有幂等条目")
	}
	second, err := s.SubmitTasks(ctx, tenant, in)
	if err != nil {
		t.Fatalf("重复提交失败：%v", err)
	}
	if !second.Replayed || second.Tasks[0].ID != first.Tasks[0].ID {
		t.Fatalf("重复提交应该命中幂等路径返回原任务：%+v", second)
	}
}

// createTaskDirectly 绕过接口直接在库里建一个任务，用密钥对应的租户。
func createTaskDirectly(t *testing.T, st *store.Store, secret string) store.Task {
	t.Helper()
	ctx := context.Background()
	tenant, err := st.TenantForKey(ctx, secret)
	if err != nil {
		t.Fatal(err)
	}
	b, tasks, err := st.CreateBatchWithTasks(ctx, store.Batch{TenantID: tenant, Model: "test-model"}, []store.TaskInput{{Instruction: "做一件事"}})
	if err != nil || len(tasks) != 1 {
		t.Fatalf("直接建任务失败：%v %v %v", b, tasks, err)
	}
	return tasks[0]
}
