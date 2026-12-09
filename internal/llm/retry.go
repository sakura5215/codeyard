package llm

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"
)

// RetryOptions 是重试装饰器的参数。
type RetryOptions struct {
	// MaxAttempts 是含第一次在内的最大尝试次数，0 表示 3。
	MaxAttempts int
	// BaseDelay 是第一次重试前的等待时间，0 表示 500 毫秒。
	BaseDelay time.Duration
	// MaxDelay 是单次等待时间的上限，0 表示 10 秒。
	MaxDelay time.Duration
}

type retryProvider struct {
	inner Provider
	opts  RetryOptions
}

// WithRetry 给模型接入加上自动重发。
//
// 只重发流开始之前的失败：连接失败、限流、服务端错误。
// 流已经开始之后出错不重发，因为调用方可能已经消费了一部分内容。
// 客户端错误（鉴权失败、请求格式错误）不重发。
func WithRetry(p Provider, opts RetryOptions) Provider {
	if opts.MaxAttempts <= 0 {
		opts.MaxAttempts = 3
	}
	if opts.BaseDelay <= 0 {
		opts.BaseDelay = 500 * time.Millisecond
	}
	if opts.MaxDelay <= 0 {
		opts.MaxDelay = 10 * time.Second
	}
	return &retryProvider{inner: p, opts: opts}
}

func (r *retryProvider) Name() string { return r.inner.Name() }

func (r *retryProvider) ChatStream(ctx context.Context, req *Request) (<-chan StreamEvent, error) {
	for attempt := 1; ; attempt++ {
		ch, err := r.inner.ChatStream(ctx, req)
		if err == nil {
			return ch, nil
		}
		if !IsRetryable(err) || attempt >= r.opts.MaxAttempts {
			return nil, fmt.Errorf("llm: %s 第 %d 次请求失败: %w", r.Name(), attempt, err)
		}
		delay := r.backoff(attempt, err)
		select {
		case <-ctx.Done():
			return nil, ErrContextCanceled
		case <-time.After(delay):
		}
	}
}

// backoff 计算下一次重发前的等待时间。
//
// 服务端给了等待时间就照做；否则按指数退避并加上随机抖动，
// 避免大量客户端在同一时刻一起重发。
func (r *retryProvider) backoff(attempt int, err error) time.Duration {
	var httpErr *HTTPError
	if errors.As(err, &httpErr) && httpErr.RetryAfter > 0 {
		if httpErr.RetryAfter > r.opts.MaxDelay {
			return r.opts.MaxDelay
		}
		return httpErr.RetryAfter
	}
	delay := float64(r.opts.BaseDelay)
	for i := 1; i < attempt; i++ {
		delay *= 2
	}
	delay *= 0.5 + rand.Float64()
	if delay > float64(r.opts.MaxDelay) {
		delay = float64(r.opts.MaxDelay)
	}
	return time.Duration(delay)
}
