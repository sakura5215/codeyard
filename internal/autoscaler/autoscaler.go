// Package autoscaler 按需要处理的任务量调整执行器的数量。
//
// 执行器每个同时执行固定数量的任务（WORKER_CONCURRENCY）。排队和运行中的任务合起来是需要处理的任务量，
// 需要的执行器数量就是它除以每个执行器的并发数，向上取整：任务多时增加执行器，任务少时减少执行器，
// 最少保留 MinReplicas 个，最多不超过 MaxReplicas 个。
//
// 不用消息队列的积压量来决定，是因为任务通知在执行器领取任务时就已经消费掉了：
// 一个执行器领取任务之后要跑几分钟，这段时间里队列的积压量是 0，但执行器是满负荷的。
// 任务表里的状态才反映真实的处理量。
//
// 增加执行器时立刻调整；减少执行器时先观察一段时间（ScaleDownDelay），期间任务量一直低于当前数量才减少，
// 避免数量随任务到来的节奏来回变动。被减少的执行器如果还有任务在运行，会先把手里的任务做完再做完退出。
package autoscaler

import (
	"context"
	"log/slog"
	"time"
)

// Counts 返回还在排队和正在运行的任务数。
type Counts func(ctx context.Context) (queued, running int, err error)

// Scaler 读取和调整执行器的数量。部署在 Kubernetes 上时它操作的是 Deployment 的副本数。
type Scaler interface {
	Current(ctx context.Context) (int32, error)
	Scale(ctx context.Context, replicas int32) error
}

// Options 是自动扩缩的参数。
type Options struct {
	MinReplicas     int32
	MaxReplicas     int32
	Concurrency     int           // 每个执行器同时执行的任务数
	Interval        time.Duration // 多久检查一次
	ScaleDownDelay  time.Duration // 任务量低于当前数量多久之后才减少执行器
	ScaleDownWindow time.Duration // 增加过执行器之后多久之内不减少
}

// Desired 返回处理这些任务需要几个执行器。
func Desired(queued, running, concurrency int, min, max int32) int32 {
	if concurrency <= 0 {
		concurrency = 1
	}
	need := (queued + running + concurrency - 1) / concurrency
	n := int32(need)
	if n < min {
		n = min
	}
	if n > max {
		n = max
	}
	return n
}

// Run 一直运行到 ctx 被取消。
func Run(ctx context.Context, log *slog.Logger, counts Counts, scaler Scaler, opts Options) error {
	if opts.MinReplicas < 0 {
		opts.MinReplicas = 0
	}
	if opts.MaxReplicas < opts.MinReplicas {
		opts.MaxReplicas = opts.MinReplicas
	}
	if opts.Concurrency <= 0 {
		opts.Concurrency = 1
	}
	if opts.Interval <= 0 {
		opts.Interval = 15 * time.Second
	}
	if opts.ScaleDownDelay <= 0 {
		opts.ScaleDownDelay = time.Minute
	}
	if opts.ScaleDownWindow <= 0 {
		opts.ScaleDownWindow = 5 * time.Minute
	}
	ticker := time.NewTicker(opts.Interval)
	defer ticker.Stop()
	var (
		lastScaleUp time.Time
		// shrinkSince 是任务量开始低于当前执行器数量的时间。
		shrinkSince time.Time
	)
	for {
		var err error
		shrinkSince, lastScaleUp, err = tick(ctx, log, counts, scaler, opts, shrinkSince, lastScaleUp)
		if err != nil && ctx.Err() == nil {
			log.WarnContext(ctx, "调整执行器数量失败，稍后重试", "err", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// tick 检查一次并调整，返回下一次要沿用的两个时间点。
func tick(ctx context.Context, log *slog.Logger, counts Counts, scaler Scaler, opts Options, shrinkSince, lastScaleUp time.Time) (time.Time, time.Time, error) {
	queued, running, err := counts(ctx)
	if err != nil {
		return shrinkSince, lastScaleUp, err
	}
	current, err := scaler.Current(ctx)
	if err != nil {
		return shrinkSince, lastScaleUp, err
	}
	want := Desired(queued, running, opts.Concurrency, opts.MinReplicas, opts.MaxReplicas)
	if want >= current {
		shrinkSince = time.Time{}
		if want > current {
			if err := scaler.Scale(ctx, want); err != nil {
				return shrinkSince, lastScaleUp, err
			}
			log.InfoContext(ctx, "任务量增加，增加执行器", "queued", queued, "running", running, "replicas", current, "wanted", want)
			lastScaleUp = time.Now()
		}
		return shrinkSince, lastScaleUp, nil
	}
	// 需要的数量比当前少：先观察一段时间。
	now := time.Now()
	if shrinkSince.IsZero() {
		shrinkSince = now
	}
	if now.Sub(shrinkSince) < opts.ScaleDownDelay || now.Sub(lastScaleUp) < opts.ScaleDownWindow {
		return shrinkSince, lastScaleUp, nil
	}
	if err := scaler.Scale(ctx, want); err != nil {
		return shrinkSince, lastScaleUp, err
	}
	log.InfoContext(ctx, "任务量减少，减少执行器", "queued", queued, "running", running, "replicas", current, "wanted", want)
	return time.Time{}, lastScaleUp, nil
}
