package store

import (
	"context"
	"sync"
	"time"
)

// PriceCache 缓存模型单价，省掉每次模型请求前后各查一次数据库。
//
// 单价在 worker（请求前预估花费、请求后按用量扣减）和计费进程（入账）里都会用到，
// 两边的缓存时间相同，所以同一次请求预估和扣减用的单价一致；单价被修改后，
// 最多过一个缓存周期才在两边同时生效。
type PriceCache struct {
	ttl   time.Duration
	mu    sync.Mutex
	cache map[string]priceEntry
}

type priceEntry struct {
	price  Price
	found  bool
	expire time.Time
}

// NewPriceCache 创建单价缓存。ttl 小于等于 0 时按一分钟算。
func NewPriceCache(ttl time.Duration) *PriceCache {
	if ttl <= 0 {
		ttl = time.Minute
	}
	return &PriceCache{ttl: ttl, cache: map[string]priceEntry{}}
}

// Get 返回模型的单价；这个模型还没有配置单价时 found 为 false。
//
// 没有配置单价时用量照常入账、额度不扣减，由调用方决定要不要提醒管理员补配。
func (c *PriceCache) Get(ctx context.Context, s *Store, model string) (price Price, found bool, err error) {
	c.mu.Lock()
	e, ok := c.cache[model]
	c.mu.Unlock()
	if ok && time.Now().Before(e.expire) {
		return e.price, e.found, nil
	}
	price, err = s.Price(ctx, model)
	if err != nil {
		if IsNotFound(err) {
			price, found, err = Price{Model: model}, false, nil
		} else {
			return Price{}, false, err
		}
	} else {
		found = true
	}
	c.mu.Lock()
	c.cache[model] = priceEntry{price: price, found: found, expire: time.Now().Add(c.ttl)}
	c.mu.Unlock()
	return price, found, nil
}
