package cache

import (
	"context"
	"encoding/json"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sakura5215/codeyard/internal/store"
)

// 幂等键的快速路径（R4）：同一个幂等键重复提交时，直接从 Redis 里拿到第一次创建的
// 任务，不用再进数据库查。数据库的唯一约束仍然是最终保证：Redis 里没有的键照常走
// 数据库（先查再建），两个并发请求同时未命中时，落进数据库的那一个赢，另一个撞上
// 唯一约束后走现有的"返回已创建任务"路径。所以 Redis 里这份缓存只可能让"重复提交"
// 变快，不可能让"不该重复的重复了"发生。
//
// 条目过期时间 24 小时：幂等语义本来就有期限（任务表里的任务行永久存在，
// 数据库路径随时能接住 24 小时之后的重复请求）。

const idemTTL = 24 * time.Hour

// GetSubmitKey 读"提交任务"幂等键对应的任务。found 为假时调用方走数据库。
func (c *Cache) GetSubmitKey(ctx context.Context, tenant store.ID, key string) (t store.Task, found bool) {
	if !c.available() || key == "" {
		return t, false
	}
	raw, err := c.rdb.Get(ctx, "idem:"+string(tenant)+":"+key).Bytes()
	if err == redis.Nil {
		return t, false
	} else if err != nil {
		c.trip(err)
		return t, false
	}
	if err := json.Unmarshal(raw, &t); err != nil {
		c.rdb.Del(ctx, "idem:"+string(tenant)+":"+key)
		return t, false
	}
	return t, true
}

// PutSubmitKey 记住一个幂等键创建出的任务。数据库写入成功之后才调用。
// 写失败只影响下一次重复提交的速度（退回数据库路径），不影响正确性。
func (c *Cache) PutSubmitKey(ctx context.Context, tenant store.ID, key string, t store.Task) {
	if !c.available() || key == "" {
		return
	}
	raw, err := json.Marshal(t)
	if err != nil {
		return
	}
	if err := c.rdb.Set(ctx, "idem:"+string(tenant)+":"+key, raw, idemTTL).Err(); err != nil {
		c.trip(err)
	}
}

// GetSentKey 读"会话里发消息"幂等键对应的结果（成为新任务，或排队的消息）。
func (c *Cache) GetSentKey(ctx context.Context, tenant store.ID, key string) (sent store.Sent, found bool) {
	if !c.available() || key == "" {
		return sent, false
	}
	raw, err := c.rdb.Get(ctx, "sent:"+string(tenant)+":"+key).Bytes()
	if err == redis.Nil {
		return sent, false
	} else if err != nil {
		c.trip(err)
		return sent, false
	}
	if err := json.Unmarshal(raw, &sent); err != nil {
		c.rdb.Del(ctx, "sent:"+string(tenant)+":"+key)
		return sent, false
	}
	return sent, true
}

// PutSentKey 记住一个发消息幂等键的结果。
func (c *Cache) PutSentKey(ctx context.Context, tenant store.ID, key string, sent store.Sent) {
	if !c.available() || key == "" {
		return
	}
	raw, err := json.Marshal(sent)
	if err != nil {
		return
	}
	if err := c.rdb.Set(ctx, "sent:"+string(tenant)+":"+key, raw, idemTTL).Err(); err != nil {
		c.trip(err)
	}
}
