package cache

// 这个测试连真实环境的 Redis（环境变量 CODEYARD_TEST_REDIS_ADDR），验证的不是逻辑
// （逻辑在 cache_test.go 里用内存实现测过了），而是客户端与真实服务端说得上话：
// 协议握手（客户端固定 RESP2）、命令和参数在目标版本上都有效。
// 本机开发环境两份 Redis 都测过：D:\software\Redis-x64-3.2.100（Windows 版 3.2）和
// deploy/docker-compose.dev.yml 里的容器版 7.x。

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/sakura5215/codeyard/internal/store"
)

func TestRealRedisRoundTrip(t *testing.T) {
	addr := testRedisAddr(t)
	ctx := context.Background()
	c := New(addr, nil)
	defer c.Close()
	if err := c.Ping(ctx); err != nil {
		t.Fatalf("连不上 Redis（%s）：%v", addr, err)
	}
	// 租户名带上运行标识，避免同一个分钟窗口里上一次运行留下的计数影响这一次。
	tenant := fmt.Sprintf("集成-%d", time.Now().UnixNano())
	tenantID := store.ID(tenant)
	hash := "hash-" + tenant
	task := store.Task{ID: "task-" + tenantID, TenantID: tenantID, Instruction: "做一件事"}

	// 限流计数：同一窗口内第三次被拒。
	if !c.AllowRequest(ctx, tenant, 2, time.Minute) {
		t.Fatal("第一次请求不应该被限流拒绝")
	}
	if !c.AllowRequest(ctx, tenant, 2, time.Minute) {
		t.Fatal("第二次请求不应该被限流拒绝")
	}
	if c.AllowRequest(ctx, tenant, 2, time.Minute) {
		t.Fatal("第三次请求应该被拒绝（上限 2）")
	}

	// 事件流计数：进入、退出、退多归零。
	if !c.StreamEnter(ctx, tenant, 1) || c.StreamEnter(ctx, tenant, 1) {
		t.Fatal("事件流计数不对")
	}
	c.StreamExit(ctx, tenant)
	if !c.StreamEnter(ctx, tenant, 1) {
		t.Fatal("退出之后应该有空位")
	}
	c.StreamExit(ctx, tenant)
	c.StreamExit(ctx, tenant)
	c.StreamExit(ctx, tenant)

	// 各类对象的读写与失效。
	c.PutTask(ctx, task)
	if got, found := c.GetTask(ctx, task.ID); !found || got.Instruction != task.Instruction {
		t.Fatalf("任务缓存往返不对：%v %v", found, got)
	}
	c.ForgetTask(ctx, task.ID)

	c.PutKeyTenant(ctx, hash, tenantID)
	if got, found := c.GetKeyTenant(ctx, hash); !found || got != tenantID {
		t.Fatalf("密钥缓存往返不对：%v %v", found, got)
	}
	c.ForgetKey(ctx, hash)

	c.PutAccount(ctx, store.Account{TenantID: tenantID, Available: 42})
	if acc, found := c.GetAccount(ctx, tenantID); !found || acc.Available != 42 {
		t.Fatalf("账户缓存往返不对：%v %v", found, acc)
	}
	c.ForgetAccount(ctx, tenantID)

	c.PutSubmitKey(ctx, tenantID, "key-"+tenant, task)
	if got, found := c.GetSubmitKey(ctx, tenantID, "key-"+tenant); !found || got.ID != task.ID {
		t.Fatalf("幂等缓存往返不对：%v %v", found, got)
	}

	// 一整轮之后熔断没有触发（缓存仍可用）。
	if !c.AllowRequest(ctx, "other-"+tenant, 100, time.Minute) {
		t.Fatal("缓存不应该进入熔断")
	}
}

func testRedisAddr(t *testing.T) string {
	t.Helper()
	addr := os.Getenv("CODEYARD_TEST_REDIS_ADDR")
	if addr == "" {
		addr = os.Getenv("REDIS_ADDR")
	}
	if addr == "" {
		t.Skip("没有设置 CODEYARD_TEST_REDIS_ADDR，跳过真实 Redis 的集成测试")
	}
	return addr
}
