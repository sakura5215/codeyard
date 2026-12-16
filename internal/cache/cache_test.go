package cache

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/sakura5215/codeyard/internal/store"
)

func newTestCache(t *testing.T) (*Cache, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	return New(mr.Addr(), nil), mr
}

// 关闭状态的缓存：所有方法都安全，行为是"未命中/放行"。
func TestDisabledCacheIsTransparent(t *testing.T) {
	c := New("", nil)
	if c.Enabled() {
		t.Fatal("空地址不应该启用缓存")
	}
	if !c.AllowRequest(context.Background(), "t1", 1, time.Minute) {
		t.Fatal("关闭的缓存不应该限流")
	}
	if !c.StreamEnter(context.Background(), "t1", 1) {
		t.Fatal("关闭的缓存不应该限制事件流")
	}
	c.StreamExit(context.Background(), "t1")
	if _, found := c.GetTask(context.Background(), "task"); found {
		t.Fatal("关闭的缓存不应该命中任务")
	}
	if _, found := c.GetKeyTenant(context.Background(), "h"); found {
		t.Fatal("关闭的缓存不应该命中密钥")
	}
	if _, found := c.GetAccount(context.Background(), "t1"); found {
		t.Fatal("关闭的缓存不应该命中账户")
	}
	if _, found := c.GetSubmitKey(context.Background(), "t1", "k"); found {
		t.Fatal("关闭的缓存不应该命中幂等键")
	}
}

// 接不通的 Redis：全部按未命中处理，限流放行，不 panic。
func TestBrokenRedisDegrades(t *testing.T) {
	c := New("127.0.0.1:1", nil) // 没有服务在听的端口
	ctx := context.Background()
	if _, found := c.GetTask(ctx, "task"); found {
		t.Fatal("不可用的 Redis 不应该命中")
	}
	if !c.AllowRequest(ctx, "t1", 1, time.Minute) {
		t.Fatal("Redis 不可用时限流应该放行")
	}
	if !c.StreamEnter(ctx, "t1", 1) {
		t.Fatal("Redis 不可用时事件流应该放行")
	}
}

// 固定窗口限流：一个窗口里超过 limit 的请求被拒绝；窗口翻页后重新计数。
func TestRateLimitFixedWindow(t *testing.T) {
	c, mr := newTestCache(t)
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if !c.AllowRequest(ctx, "t1", 3, time.Minute) {
			t.Fatalf("第 %d 次请求不应该被拒绝", i+1)
		}
	}
	if c.AllowRequest(ctx, "t1", 3, time.Minute) {
		t.Fatal("第 4 次请求应该被拒绝")
	}
	// 别的租户互不影响。
	if !c.AllowRequest(ctx, "t2", 3, time.Minute) {
		t.Fatal("别的租户不应该被牵连")
	}
	// 计数条目过期（两个窗口的期限）之后重新计数。窗口的编号取自真实时钟，
	// 测试里改不了它，这里验证的是"过期之后旧计数不再挡人"。
	mr.FastForward(121 * time.Second)
	if !c.AllowRequest(ctx, "t1", 3, time.Minute) {
		t.Fatal("新窗口的第一个请求不应该被拒绝")
	}
}

// 事件流计数：进入超过上限被拒；退出后名额空出来；计数不会退成负数。
func TestStreamGauge(t *testing.T) {
	c, _ := newTestCache(t)
	ctx := context.Background()
	if !c.StreamEnter(ctx, "t1", 2) {
		t.Fatal("第一个事件流不应该被拒绝")
	}
	if !c.StreamEnter(ctx, "t1", 2) {
		t.Fatal("第二个事件流不应该被拒绝")
	}
	if c.StreamEnter(ctx, "t1", 2) {
		t.Fatal("第三个事件流应该被拒绝")
	}
	c.StreamExit(ctx, "t1")
	if !c.StreamEnter(ctx, "t1", 2) {
		t.Fatal("退出了一个之后应该有空位")
	}
	// 多退出几次不会把计数退成负数。
	c.StreamExit(ctx, "t1")
	c.StreamExit(ctx, "t1")
	c.StreamExit(ctx, "t1")
	if !c.StreamEnter(ctx, "t1", 1) {
		t.Fatal("退多了之后计数应该归零，第一个进入不该被拒")
	}
}

// 任务缓存：写入、命中、失效。
func TestTaskCache(t *testing.T) {
	c, _ := newTestCache(t)
	ctx := context.Background()
	task := store.Task{ID: "t1", TenantID: "ten1", Status: store.StatusQueued, Instruction: "写个测试"}
	c.PutTask(ctx, task)
	got, found := c.GetTask(ctx, "t1")
	if !found || got.ID != task.ID || got.TenantID != task.TenantID || got.Instruction != task.Instruction {
		t.Fatalf("未命中或字段不符：%v %v", found, got)
	}
	c.ForgetTask(ctx, "t1")
	if _, found = c.GetTask(ctx, "t1"); found {
		t.Fatal("失效之后不应该命中")
	}
}

// 密钥与账户缓存：写入、命中、失效。
func TestKeyAndAccountCache(t *testing.T) {
	c, _ := newTestCache(t)
	ctx := context.Background()
	c.PutKeyTenant(ctx, "hash1", "ten1")
	if tenant, found := c.GetKeyTenant(ctx, "hash1"); !found || tenant != "ten1" {
		t.Fatalf("密钥缓存未命中或值不对：%v %v", found, tenant)
	}
	c.ForgetKey(ctx, "hash1")
	if _, found := c.GetKeyTenant(ctx, "hash1"); found {
		t.Fatal("吊销之后不应该命中")
	}

	acc := store.Account{TenantID: "ten1", Limit: 1000, Used: 100, Available: 900}
	c.PutAccount(ctx, acc)
	got, found := c.GetAccount(ctx, "ten1")
	if !found || got.Available != 900 {
		t.Fatalf("账户缓存未命中或值不对：%v %v", found, got)
	}
	c.ForgetAccount(ctx, "ten1")
	if _, found = c.GetAccount(ctx, "ten1"); found {
		t.Fatal("失效之后不应该命中")
	}
}

// 幂等键：提交和发消息两条路径各自的键互不冲突。
func TestIdempotencyKeys(t *testing.T) {
	c, _ := newTestCache(t)
	ctx := context.Background()
	task := store.Task{ID: "t1", TenantID: "ten1", Status: store.StatusQueued}
	c.PutSubmitKey(ctx, "ten1", "k1", task)
	got, found := c.GetSubmitKey(ctx, "ten1", "k1")
	if !found || got.ID != "t1" {
		t.Fatalf("幂等键未命中或值不对：%v %v", found, got)
	}
	if _, found = c.GetSentKey(ctx, "ten1", "k1"); found {
		t.Fatal("提交的键不应该对发消息的路径生效")
	}

	sent := store.Sent{Message: &store.Message{ID: "m1", SessionID: "s1", Content: "补充"}}
	c.PutSentKey(ctx, "ten1", "k2", sent)
	gotSent, found := c.GetSentKey(ctx, "ten1", "k2")
	if !found || gotSent.Message == nil || gotSent.Message.ID != "m1" {
		t.Fatalf("发消息的幂等键未命中或值不对：%v %v", found, gotSent)
	}
	// 别的租户不能读到。
	if _, found = c.GetSubmitKey(ctx, "ten2", "k1"); found {
		t.Fatal("别的租户不应该命中")
	}
}
