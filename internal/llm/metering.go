package llm

import "context"

// UsageCallback 在一次请求结束时收到该次请求的用量。
//
// ctx 是调用 ChatStream 时传入的上下文，回调可以从中取出任务 ID 等信息。
type UsageCallback func(ctx context.Context, req *Request, u Usage)

type meteredProvider struct {
	inner Provider
	onUse UsageCallback
}

// WithMetering 给模型接入加上用量计量。
//
// 每次请求结束、拿到服务端返回的用量后调用一次回调。
// harness 用它把 token 用量发给计费模块，这是用量事件的唯一采集点。
func WithMetering(p Provider, onUse UsageCallback) Provider {
	return &meteredProvider{inner: p, onUse: onUse}
}

func (m *meteredProvider) Name() string { return m.inner.Name() }

func (m *meteredProvider) ChatStream(ctx context.Context, req *Request) (<-chan StreamEvent, error) {
	inner, err := m.inner.ChatStream(ctx, req)
	if err != nil {
		return nil, err
	}
	if m.onUse == nil {
		return inner, nil
	}
	out := make(chan StreamEvent)
	go func() {
		defer close(out)
		for ev := range inner {
			if ev.Type == StreamUsage && ev.Usage != nil {
				m.onUse(ctx, req, *ev.Usage)
			}
			out <- ev
		}
	}()
	return out, nil
}
