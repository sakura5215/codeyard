// Package cache 是平台共用的 Redis 缓存层。
//
// 它只做两件事：挡住一部分数据库读请求（密钥、余额、任务状态、幂等键），以及提供两个
// 数据库做不了的计数（接口限流、同时跟随的事件流数量）。数据库仍然是唯一的真相源：
// 每一处缓存都是"读多写少"，Redis 里放的只是数据库内容的一份带过期时间的副本，
// 写路径（扣减、状态变更、创建任务）照常写数据库，写完让对应的缓存条目失效。
//
// 两条规定：
//   - 键都带前缀（rl: / streams: / task: / key: / acct: / idem: / sent:），互不混用。
//   - 一律"先写数据库，再删缓存"，不更新缓存：删比改安全，删失败只是短暂读到旧值，
//     由条目的过期时间兜底；更新失败则新旧并存，说不清哪份对。
//
// Redis 不可用时的降级：所有读缓存的方法按"没有命中"处理（调用方回数据库），
// 限流和事件流计数按"放行"处理；并且进入 30 秒的熔断期，期间不再碰 Redis，
// 避免数据库恢复之后每个请求都要先等一次 Redis 超时。熔断到期自动重试，
// 成功即恢复。REDIS_ADDR 为空时整个缓存层关闭，平台行为与不接 Redis 时完全相同。
//
// 兼容性：客户端固定用 RESP2 协议（go-redis 的 Protocol:2），对 3.x 到 8.x 的服务端都适用；
// 也没有用到任何 3.2 之后才有的命令参数（SET 的 KEEPTTL、EXPIRE 的 NX 等），开发机上的
// Redis 3.2（Windows 版）和集群里的容器化 Redis 都能跑。
package cache

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

// 熔断参数：一次失败之后多久之内不再尝试 Redis。窗口内全部按"未命中/放行"处理。
const breakFor = 30 * time.Second

// Cache 是 Redis 客户端的薄封装。零值和 disabled 的实例都是安全的：所有方法
// 都按"未命中"或"放行"返回，调用方不用判断缓存是否启用。
type Cache struct {
	addr     string
	rdb      *redis.Client
	log      *slog.Logger
	disabled bool

	// 熔断到期时间（Unix 纳秒）。0 表示不在熔断期。读写用原子操作。
	brokenUntil atomic.Int64
}

// New 按地址（例如 127.0.0.1:6379）创建缓存。addr 为空时返回关闭状态的实例
// （Enabled 为假），所有方法仍可调用、全部按未命中处理。
func New(addr string, log *slog.Logger) *Cache {
	c := &Cache{addr: addr, log: log}
	if addr == "" {
		c.disabled = true
		return c
	}
	if log == nil {
		log = slog.Default()
	}
	c.log = log
	// 只用 RESP2：开发机上的 Redis 3.2 不认识升级协议的握手命令。
	c.rdb = redis.NewClient(&redis.Options{Addr: addr, Protocol: 2, DialTimeout: 2 * time.Second,
		ReadTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second, MaxRetries: 0})
	return c
}

// Enabled 报告缓存是否启用（配置了地址）。
func (c *Cache) Enabled() bool { return c != nil && !c.disabled }

// Ping 检查 Redis 是否可用。启动时调用一次，把结果记进日志；不通过的缓存照样创建，
// 靠熔断机制在它恢复之后自动接上。
func (c *Cache) Ping(ctx context.Context) error {
	if !c.Enabled() {
		return nil
	}
	if err := c.rdb.Ping(ctx).Err(); err != nil {
		c.log.Warn("Redis 不可用，缓存按未命中处理", "addr", c.addr, "err", err)
		c.trip(err)
		return err
	}
	return nil
}

// Close 释放连接。
func (c *Cache) Close() error {
	if c.Enabled() {
		return c.rdb.Close()
	}
	return nil
}

// trip 在一次 Redis 操作失败后进入熔断，并记录状态变化（只记进入，不记每一次失败，
// 否则熔断期内本来就该跳过的请求也刷日志）。
func (c *Cache) trip(err error) {
	if c.brokenUntil.Swap(time.Now().Add(breakFor).UnixNano()) == 0 {
		c.log.Warn("Redis 操作失败，缓存进入 30 秒熔断期，期间按未命中处理", "err", err)
	}
}

// available 报告现在是否应该去碰 Redis：启用且不在熔断期。
func (c *Cache) available() bool {
	if !c.Enabled() {
		return false
	}
	until := c.brokenUntil.Load()
	return until == 0 || time.Now().UnixNano() > until
}

// recover 把熔断标记清掉，留给出错后的第一次成功操作调用。
func (c *Cache) recover() {
	if c.brokenUntil.Swap(0) != 0 {
		c.log.Info("Redis 已恢复，缓存重新生效")
	}
}
