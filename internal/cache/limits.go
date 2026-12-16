package cache

import (
	"context"
	"fmt"
	"time"
)

// 这两个计数是数据库做不了的（数据库没有"每分钟多少次"或"此刻多少个连接"这样的视图），
// 所以它们不是缓存的读多写少副本，而是 Redis 自己维护的计数。失败时一律放行：
// 限流和计数挡住的是失控的调用方，挡住自己的正常用户代价更大。

// AllowRequest 是接口限流（R1）：固定窗口计数，window 之内一个租户最多 limit 次请求。
//
// 固定窗口的边界问题：正好在两个窗口交界处并发的请求，最坏加起来是两倍 limit。
// 滑动窗口要多键统计或 Lua 脚本，换来的精度对这个场景（挡失控脚本，不是精确配额）
// 不值得，宁可用一个保守的默认值。
func (c *Cache) AllowRequest(ctx context.Context, tenant string, limit int, window time.Duration) bool {
	if limit <= 0 || !c.available() {
		return true
	}
	if window <= 0 {
		window = time.Minute
	}
	// 窗口按起点取整，一个窗口一个键；过期时间设成两个窗口，交界处的旧键晚一点自然消失。
	windowStart := time.Now().Unix() / int64(window.Seconds())
	key := fmt.Sprintf("rl:%s:%d", tenant, windowStart)
	n, err := c.rdb.Incr(ctx, key).Result()
	if err != nil {
		c.trip(err)
		return true // 放行，数据库照常回答
	}
	if n == 1 {
		c.rdb.Expire(ctx, key, 2*window)
	}
	if n > int64(limit) {
		return false
	}
	return true
}

// StreamEnter 在一个调用方开始跟随进度事件时计数（R1）：同一租户同时跟随的事件流
// 超过 limit 个时返回 false，接入层拒绝新的跟随。
//
// 计数键每 5 分钟过期兜底：进程崩溃时来不及 StreamExit 的计数会多出来，
// 过期之后计数从零重新开始（放行方向的误差，过期时间一到就自愈）。
func (c *Cache) StreamEnter(ctx context.Context, tenant string, limit int) bool {
	if limit <= 0 || !c.available() {
		return true
	}
	key := "streams:" + tenant
	n, err := c.rdb.Incr(ctx, key).Result()
	if err != nil {
		c.trip(err)
		return true
	}
	c.rdb.Expire(ctx, key, streamGaugeTTL)
	if n > int64(limit) {
		// 没占上名额，把刚才的计数退回去。
		c.rdb.Decr(ctx, key)
		return false
	}
	return true
}

// StreamExit 在一个事件流结束时把计数退回去。失败只剩计数偏大，
// 由过期时间兜底，不重试。
func (c *Cache) StreamExit(ctx context.Context, tenant string) {
	if !c.available() {
		return
	}
	key := "streams:" + tenant
	n, err := c.rdb.Decr(ctx, key).Result()
	if err != nil {
		return
	}
	if n < 0 {
		// 比应有的退多了（比如过期后从零开始又退一次）：归零，让计数回到真实值。
		c.rdb.Set(ctx, key, 0, streamGaugeTTL)
	}
}

const streamGaugeTTL = 5 * time.Minute
