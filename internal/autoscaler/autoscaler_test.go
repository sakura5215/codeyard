package autoscaler

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"
)

func TestDesired(t *testing.T) {
	cases := []struct {
		name                         string
		queued, running, concurrency int
		min, max, want               int32
	}{
		{"没有任务时保留最少数量", 0, 0, 4, 2, 10, 2},
		{"一个任务也要一个执行器", 1, 0, 4, 0, 10, 1},
		{"向上取整", 5, 0, 4, 0, 10, 2},
		{"排队和运行中的合起来算", 3, 3, 4, 0, 10, 2},
		{"运行中的任务也算处理量", 0, 8, 4, 1, 10, 2},
		{"不超过上限", 100, 0, 4, 0, 5, 5},
		{"并发数写错按 1 算", 3, 0, 0, 0, 10, 3},
	}
	for _, c := range cases {
		if got := Desired(c.queued, c.running, c.concurrency, c.min, c.max); got != c.want {
			t.Errorf("%s: 需要 %d 个执行器，实际 %d", c.name, c.want, got)
		}
	}
}

// fakeScaler 记下每次调整。
type fakeScaler struct {
	current int32
	scales  []int32
	err     error
}

func (f *fakeScaler) Current(context.Context) (int32, error) { return f.current, f.err }
func (f *fakeScaler) Scale(_ context.Context, n int32) error {
	if f.err != nil {
		return f.err
	}
	f.current = n
	f.scales = append(f.scales, n)
	return nil
}

func countsOf(queued, running int) Counts {
	return func(context.Context) (int, int, error) { return queued, running, nil }
}

func TestScaleUpIsImmediate(t *testing.T) {
	s := &fakeScaler{current: 1}
	opts := Options{MinReplicas: 1, MaxReplicas: 10, Concurrency: 2, ScaleDownDelay: time.Minute}
	_, _, err := tick(context.Background(), slog.Default(), countsOf(7, 0), s, opts, time.Time{}, time.Time{})
	if err != nil || len(s.scales) != 1 || s.scales[0] != 4 {
		t.Fatalf("7 个任务、每个执行器同时做 2 个时应立刻增加到 4 个: %v %v", err, s.scales)
	}
}

func TestScaleDownWaits(t *testing.T) {
	log := slog.Default()
	opts := Options{MinReplicas: 1, MaxReplicas: 10, Concurrency: 2, ScaleDownDelay: time.Minute, ScaleDownWindow: 5 * time.Minute}

	// 刚发现任务量变少：先不动，记下开始时间。
	s := &fakeScaler{current: 4}
	since, _, err := tick(context.Background(), log, countsOf(0, 0), s, opts, time.Time{}, long)
	if err != nil || len(s.scales) != 0 || since.IsZero() {
		t.Fatalf("任务量刚变少时不应立刻减少: %v %v %v", err, s.scales, since)
	}

	// 观察够了：减少。
	s = &fakeScaler{current: 4}
	since, _, err = tick(context.Background(), log, countsOf(0, 0), s, opts, long, long)
	if err != nil || len(s.scales) != 1 || s.scales[0] != 1 || !since.IsZero() {
		t.Fatalf("观察够之后应减少到最少数量: %v %v", err, s.scales)
	}

	// 观察够了，但刚增加过执行器：这一段时间里不减少。
	s = &fakeScaler{current: 4}
	_, _, err = tick(context.Background(), log, countsOf(0, 0), s, opts, long, time.Now())
	if err != nil || len(s.scales) != 0 {
		t.Fatalf("刚增加过执行器时不应减少: %v %v", err, s.scales)
	}

	// 观察期间任务量又上去了：下次要从头开始观察。
	s = &fakeScaler{current: 2}
	since, _, err = tick(context.Background(), log, countsOf(4, 0), s, opts, long, long)
	if err != nil || !since.IsZero() {
		t.Fatalf("任务量回升后应清掉观察的起点: %v %v", err, since)
	}
}

func TestTickKeepsStateWhenReadingFails(t *testing.T) {
	boom := errors.New("数据库连接不上")
	// 读不到任务数：不调整，观察的起点保留。
	s := &fakeScaler{current: 3}
	failing := func(context.Context) (int, int, error) { return 0, 0, boom }
	since, up, err := tick(context.Background(), slog.Default(), failing, s, Options{ScaleDownDelay: time.Minute}, long, long)
	if !errors.Is(err, boom) || len(s.scales) != 0 || !since.Equal(long) || !up.Equal(long) {
		t.Fatalf("读任务数失败时不应调整，也不应丢掉状态: %v %v %v %v", err, s.scales, since, up)
	}
	// 调整失败：把错误报出去，下一次检查再试。
	s = &fakeScaler{current: 3, err: boom}
	_, _, err = tick(context.Background(), slog.Default(), countsOf(20, 0), s, Options{MaxReplicas: 10}, long, long)
	if !errors.Is(err, boom) {
		t.Fatalf("读取当前数量失败时应报错，实际 %v", err)
	}
}

// long 是一个很久以前的时间点：表示"已经观察了很久"。
var long = time.Now().Add(-10 * time.Minute)

func TestRunStopsWithContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	s := &fakeScaler{current: 1}
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()
	done := make(chan error, 1)
	go func() {
		// 读取一直失败：运行过程中不应退出，直到 ctx 被取消。
		failing := func(context.Context) (int, int, error) { return 0, 0, errors.New("x") }
		done <- Run(ctx, slog.Default(), failing, s, Options{Interval: 10 * time.Millisecond})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ctx 取消之后应正常退出，实际 %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ctx 取消之后 Run 没有退出")
	}
}
