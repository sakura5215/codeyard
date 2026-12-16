package cache

import (
	"context"
	"encoding/json"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sakura5215/codeyard/internal/store"
)

// 任务的短期读缓存（R2）：提交任务之后调用方会反复查询状态，缓存挡掉这一部分数据库查询。
//
// 缓存的是整个任务行（含归属租户，命中后照常做归属校验），过期时间 10 秒。
// 状态变更（领取、结束、放回队列、取消）的代码在写完数据库之后调 ForgetTask。
// 状态刚变过之后的最多 10 秒里，查询可能看到旧状态；调用方轮询本来就要再查一次，
// 以下一次查询为准。
const taskTTL = 10 * time.Second

// GetTask 读一个任务的缓存副本。found 为假表示未命中（或缓存关闭），调用方去查数据库。
func (c *Cache) GetTask(ctx context.Context, id store.ID) (t store.Task, found bool) {
	if !c.available() {
		return t, false
	}
	raw, err := c.rdb.Get(ctx, "task:"+string(id)).Bytes()
	if err == redis.Nil {
		return t, false
	} else if err != nil {
		c.trip(err)
		return t, false
	}
	if err := json.Unmarshal(raw, &t); err != nil {
		// 缓存里存坏了（版本不一致等）：当作未命中，删掉这份，走数据库。
		c.rdb.Del(ctx, "task:"+string(id))
		return t, false
	}
	return t, true
}

// PutTask 写入一个任务的缓存副本。失败只影响下一次查询多走一次数据库。
func (c *Cache) PutTask(ctx context.Context, t store.Task) {
	if !c.available() {
		return
	}
	raw, err := json.Marshal(t)
	if err != nil {
		return
	}
	if err := c.rdb.Set(ctx, "task:"+string(t.ID), raw, taskTTL).Err(); err != nil {
		c.trip(err)
	}
}

// ForgetTask 在任务状态被写进数据库之后调用，让缓存副本失效。
// 删除失败：条目最多再活 taskTTL，调用方短暂看到旧状态。
func (c *Cache) ForgetTask(ctx context.Context, id store.ID) {
	if !c.available() {
		return
	}
	if err := c.rdb.Del(ctx, "task:"+string(id)).Err(); err != nil {
		c.trip(err)
	}
}

// 调用密钥的租户缓存（R3）：每个接口请求都要验证一次密钥，这是一次数据库查询。
// 接入层的进程内缓存（10 秒）还在，这层是跨副本共享的第二层（默认 60 秒）：
// 多副本共享之后，所有副本加起来每分钟最多为一把密钥查一次数据库。
const keyTTL = 60 * time.Second

// GetKeyTenant 按密钥哈希读租户。found 为假时调用方查数据库。
func (c *Cache) GetKeyTenant(ctx context.Context, hash string) (tenant store.ID, found bool) {
	if !c.available() {
		return tenant, false
	}
	v, err := c.rdb.Get(ctx, "key:"+hash).Result()
	if err == redis.Nil {
		return tenant, false
	} else if err != nil {
		c.trip(err)
		return tenant, false
	}
	return store.ID(v), true
}

// PutKeyTenant 写入密钥到租户的映射。
func (c *Cache) PutKeyTenant(ctx context.Context, hash string, tenant store.ID) {
	if !c.available() {
		return
	}
	if err := c.rdb.Set(ctx, "key:"+hash, string(tenant), keyTTL).Err(); err != nil {
		c.trip(err)
	}
}

// ForgetKey 在密钥被吊销之后调用。各进程内的 10 秒缓存到期之后，吊销对全平台生效：
// 这个窗口内别的副本可能还认这把密钥，和只有进程内缓存时的表现相同。
func (c *Cache) ForgetKey(ctx context.Context, hash string) {
	if !c.available() {
		return
	}
	if err := c.rdb.Del(ctx, "key:"+hash).Err(); err != nil {
		c.trip(err)
	}
}

// 租户账户的短期读缓存（R3）：worker 每次请求模型之前要读一次余额（多智能体时一个任务
// 里主智能体和几个子智能体都会读），过期时间 10 秒；扣减在写完数据库之后调 ForgetAccount。
//
// 读到最多 10 秒前的余额对额度检查是可接受的：扣减本身在数据库的事务里
// 把已用额度封顶在额度上限，可用额度不会是负数，这里看旧值最多让一次本该拦住的
// 请求发出去（之后扣减照常封顶），不会多扣租户的钱。
const accountTTL = 10 * time.Second

// GetAccount 读租户账户的缓存副本。found 为假时调用方查数据库。
func (c *Cache) GetAccount(ctx context.Context, tenant store.ID) (a store.Account, found bool) {
	if !c.available() {
		return a, false
	}
	raw, err := c.rdb.Get(ctx, "acct:"+string(tenant)).Bytes()
	if err == redis.Nil {
		return a, false
	} else if err != nil {
		c.trip(err)
		return a, false
	}
	if err := json.Unmarshal(raw, &a); err != nil {
		c.rdb.Del(ctx, "acct:"+string(tenant))
		return a, false
	}
	return a, true
}

// PutAccount 写入账户的缓存副本。
func (c *Cache) PutAccount(ctx context.Context, a store.Account) {
	if !c.available() {
		return
	}
	raw, err := json.Marshal(a)
	if err != nil {
		return
	}
	if err := c.rdb.Set(ctx, "acct:"+string(a.TenantID), raw, accountTTL).Err(); err != nil {
		c.trip(err)
	}
}

// ForgetAccount 在余额被扣减或额度被调整之后调用。失败：最多 accountTTL 的旧值。
func (c *Cache) ForgetAccount(ctx context.Context, tenant store.ID) {
	if !c.available() {
		return
	}
	if err := c.rdb.Del(ctx, "acct:"+string(tenant)).Err(); err != nil {
		c.trip(err)
	}
}
