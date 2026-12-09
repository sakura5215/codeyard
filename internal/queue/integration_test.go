package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/sakura5215/codeyard/internal/store"
)

// 以下测试需要真实的 Kafka，地址放在环境变量 CODEYARD_TEST_KAFKA 里，例如 127.0.0.1:9092。
// 没有设置时跳过。测试会建立自己专用的主题和消费组，结束后删除主题。
func testBrokers(t *testing.T) []string {
	t.Helper()
	addr := os.Getenv("CODEYARD_TEST_KAFKA")
	if addr == "" {
		t.Skip("没有设置 CODEYARD_TEST_KAFKA，跳过需要 Kafka 的测试")
	}
	return []string{addr}
}

func testProducer(t *testing.T, brokers []string) *Producer {
	t.Helper()
	p, err := NewProducer(brokers, "codeyard-test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close() })
	return p
}

func TestPublishThenConsumeInOrder(t *testing.T) {
	brokers := testBrokers(t)
	topic := "cy-test-order-" + testSuffix()
	if err := EnsureTopics(brokers, map[string]TopicSpec{topic: {Partitions: 3, Retention: time.Hour}}, 1); err != nil {
		t.Fatal(err)
	}
	defer deleteTopic(t, brokers, topic)
	p := testProducer(t, brokers)
	ctx := context.Background()

	// 同一个 key 的消息必须按发送顺序到达。
	const key = "task-1"
	for i := 0; i < 30; i++ {
		if err := p.Publish(ctx, topic, key, map[string]int{"i": i}); err != nil {
			t.Fatal(err)
		}
	}
	// 发到不存在的主题会失败，不会静默成功。
	if err := p.Publish(ctx, "cy-test-missing-"+testSuffix(), "", "x"); err == nil {
		t.Error("发到不存在的主题应返回错误")
	}

	var mu sync.Mutex
	var got []int
	ready := make(chan struct{})
	c, err := NewConsumer(brokers, "cy-test-"+testSuffix(), "codeyard-test")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		_ = c.Run(runCtx, []string{topic}, HandlerFunc(func(_ context.Context, m Message) error {
			var body struct{ I int }
			_ = json.Unmarshal(m.Value, &body)
			mu.Lock()
			got = append(got, body.I)
			if len(got) == 30 {
				close(ready)
			}
			mu.Unlock()
			return nil
		}), ConsumeOptions{Logger: slog.New(slog.NewTextHandler(os.Stderr, nil))})
	}()
	select {
	case <-ready:
	case <-time.After(30 * time.Second):
		t.Fatalf("30 秒内没有读完全部消息，读到 %d 条", len(got))
	}
	cancel()
	for i, v := range got {
		if v != i {
			t.Fatalf("同一个 key 的消息应按顺序到达: 第 %d 条是 %d", i, v)
		}
	}
}

func TestDispatchCommitsOnlyContiguousOffsets(t *testing.T) {
	brokers := testBrokers(t)
	suffix := testSuffix()
	topic := "cy-test-dispatch-" + suffix
	group := "cy-test-dispatch-" + suffix
	if err := EnsureTopics(brokers, map[string]TopicSpec{topic: {Partitions: 1, Retention: time.Hour}}, 1); err != nil {
		t.Fatal(err)
	}
	defer deleteTopic(t, brokers, topic)
	p := testProducer(t, brokers)
	ctx := context.Background()
	const n = 12
	for i := 0; i < n; i++ {
		if err := p.Publish(ctx, topic, "", TaskMessage{Version: 1, TaskID: store.ID(strconv.Itoa(i)), EnqueuedAt: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}

	// 第 0 条消息故意拖到最后才完成：它排在最前面，所以全部完成之前位点都不能提交。
	var processed sync.Map
	var mu sync.Mutex
	var finished []int
	// 第 0 条消息由测试显式放行：放行之前它一直停着，不靠轮询猜它是否完成。
	release := make(chan struct{})
	c, err := NewConsumer(brokers, group, "codeyard-test")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		_ = c.Run(runCtx, []string{topic}, HandlerFunc(func(_ context.Context, m Message) error {
			msg, err := DecodeTask(m.Value)
			if err != nil {
				return err
			}
			i, _ := strconv.Atoi(string(msg.TaskID))
			processed.Store(i, true)
			if i == 0 {
				<-release
			}
			mu.Lock()
			finished = append(finished, i)
			sort.Ints(finished)
			mu.Unlock()
			return nil
		}), ConsumeOptions{MaxInFlight: n, Logger: slog.New(slog.NewTextHandler(os.Stderr, nil))})
	}()

	// 等除第 0 条以外的消息全部完成。
	deadline := time.Now().Add(20 * time.Second)
	for {
		mu.Lock()
		doneCount := len(finished)
		mu.Unlock()
		if doneCount == n-1 {
			break
		}
		if doneCount >= n {
			t.Fatal("第 0 条消息不应在放行之前完成")
		}
		if time.Now().After(deadline) {
			t.Fatalf("其它消息没有处理完: %d", doneCount)
		}
		time.Sleep(20 * time.Millisecond)
	}
	// 等自动提交（每秒一次），期间位点不能推进。
	time.Sleep(2500 * time.Millisecond)
	total, perPartition, err := Lag(ctx, brokers, group, topic)
	if err != nil {
		t.Fatal(err)
	}
	if total != int64(n) || perPartition[0] != int64(n) {
		t.Errorf("第 0 条消息完成前不应提交任何位点，队列深度应为 %d，实际 %d（%v）", n, total, perPartition)
	}
	close(release)
	for {
		total, _, err = Lag(ctx, brokers, group, topic)
		if err != nil {
			t.Fatal(err)
		}
		if total == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("全部完成后队列深度应降到 0，实际 %d", total)
		}
		time.Sleep(200 * time.Millisecond)
	}
	cancel()

	// 每条消息恰好处理一次。
	for i := 0; i < n; i++ {
		if _, ok := processed.Load(i); !ok {
			t.Errorf("第 %d 条消息没有被处理", i)
		}
	}
}

func TestConsumerRestartsFromCommittedOffset(t *testing.T) {
	brokers := testBrokers(t)
	suffix := testSuffix()
	topic := "cy-test-resume-" + suffix
	group := "cy-test-resume-" + suffix
	if err := EnsureTopics(brokers, map[string]TopicSpec{topic: {Partitions: 1, Retention: time.Hour}}, 1); err != nil {
		t.Fatal(err)
	}
	defer deleteTopic(t, brokers, topic)
	p := testProducer(t, brokers)
	ctx := context.Background()
	for i := 0; i < 6; i++ {
		if err := p.Publish(ctx, topic, "", strconv.Itoa(i)); err != nil {
			t.Fatal(err)
		}
	}

	// 第一次运行：处理前 4 条，第 5 条处理到一半时"崩溃"（直接停止消费）。
	first := make(chan int, 8)
	stopAt4 := make(chan struct{})
	c, err := NewConsumer(brokers, group, "codeyard-test-a")
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	var once sync.Once
	go c.Run(runCtx, []string{topic}, HandlerFunc(func(hctx context.Context, m Message) error {
		v := decodeInt(t, m.Value)
		first <- v
		if v >= 4 {
			// 模拟处理到一半进程被杀：一直停着，直到消费停止。
			<-hctx.Done()
			return hctx.Err()
		}
		if v == 3 {
			once.Do(func() { close(stopAt4) })
		}
		return nil
	}), ConsumeOptions{})
	waitFor(t, stopAt4, 20*time.Second)
	// 等第 4 条（值为 3）的位点提交后再停。
	time.Sleep(2500 * time.Millisecond)
	cancel()
	c.Close()

	// 第二次运行：同一个消费组，从上次提交的位置继续，只会读到剩下的。
	c2, err := NewConsumer(brokers, group, "codeyard-test-b")
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	second := make(chan int, 8)
	runCtx2, cancel2 := context.WithCancel(ctx)
	defer cancel2()
	go c2.Run(runCtx2, []string{topic}, HandlerFunc(func(_ context.Context, m Message) error {
		v := decodeInt(t, m.Value)
		second <- v
		return nil
	}), ConsumeOptions{})
	var got []int
	deadline := time.After(20 * time.Second)
	for len(got) < 2 {
		select {
		case v := <-second:
			got = append(got, v)
		case <-deadline:
			t.Fatalf("重启后没有读到剩下的消息，读到 %v", got)
		}
	}
	sort.Ints(got)
	if fmt.Sprint(got) != "[4 5]" {
		t.Errorf("重启后应只读到剩下的第 4、5 条，实际 %v", got)
	}
}

func TestSequentialConsumerRetriesFailedMessage(t *testing.T) {
	brokers := testBrokers(t)
	suffix := testSuffix()
	topic := "cy-test-retry-" + suffix
	group := "cy-test-retry-" + suffix
	if err := EnsureTopics(brokers, map[string]TopicSpec{topic: {Partitions: 1, Retention: time.Hour}}, 1); err != nil {
		t.Fatal(err)
	}
	defer deleteTopic(t, brokers, topic)
	p := testProducer(t, brokers)
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if err := p.Publish(ctx, topic, "", strconv.Itoa(i)); err != nil {
			t.Fatal(err)
		}
	}
	// 第一条消息前两次处理失败，第三次成功；后面的消息必须等它成功之后才被处理。
	var attempts, handled int
	var order []int
	c, _ := NewConsumer(brokers, group, "codeyard-test")
	defer c.Close()
	done := make(chan struct{})
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go c.Run(runCtx, []string{topic}, HandlerFunc(func(_ context.Context, m Message) error {
		v := decodeInt(t, m.Value)
		if v == 0 {
			attempts++
			if attempts < 3 {
				return errors.New("临时故障")
			}
		}
		order = append(order, v)
		handled++
		if handled == 3 {
			close(done)
		}
		return nil
	}), ConsumeOptions{RetryBackoff: 50 * time.Millisecond})
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("消息没有全部处理完")
	}
	if fmt.Sprint(order) != "[0 1 2]" {
		t.Errorf("应按顺序处理，实际 %v", order)
	}
	if attempts != 3 {
		t.Errorf("第一条消息应被尝试 3 次，实际 %d 次", attempts)
	}
}

func TestUsageMessageRoundTrip(t *testing.T) {
	task := store.ID("01TASK00000000000000000001")
	tenant := store.ID("01TENANT000000000000000001")
	at := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	m := NewUsageMessage(task, tenant, UsageModel, 3, "qwen", store.Usage{PromptTokens: 100, CachedTokens: 40, CompletionTokens: 7, ReasoningTokens: 2}, at)
	if m.EventID != store.UsageEventID(task, store.UsageModel, 3) {
		t.Errorf("事件标识应与账本的一致: %s", m.EventID)
	}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeUsage(raw)
	if err != nil || got.EventID != m.EventID || got.PromptTokens != 100 || got.CachedTokens != 40 || got.ReasoningTokens != 2 || !got.OccurredAt.Equal(at) {
		t.Errorf("用量消息解析后不一致: %+v %v", got, err)
	}
	if _, err := DecodeUsage([]byte(`{"task_id":"x"}`)); err == nil {
		t.Error("缺少事件标识的用量消息应报错")
	}
	if _, err := DecodeTask([]byte(`{"version":1}`)); err == nil {
		t.Error("缺少任务标识的任务消息应报错")
	}
}

// decodeInt 还原 Publish 发出的整数：Publish 做的是 JSON 编码，字符串 3 上线后是带引号的 "3"。
func decodeInt(t *testing.T, raw []byte) int {
	t.Helper()
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		t.Errorf("消息体不是 JSON 字符串: %q", raw)
		return -1
	}
	v, err := strconv.Atoi(s)
	if err != nil {
		t.Errorf("消息体不是整数: %q", s)
		return -1
	}
	return v
}

func testSuffix() string { return strconv.FormatInt(time.Now().UnixNano()%1_000_000_000, 10) }

func waitFor(t *testing.T, ch <-chan struct{}, d time.Duration) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(d):
		t.Fatal("等待超时")
	}
}

// deleteTopic 删除测试专用的主题，失败时只记录，不影响测试结果。
func deleteTopic(t *testing.T, brokers []string, topic string) {
	t.Helper()
	cfg := sarama.NewConfig()
	cfg.Version = sarama.V2_8_0_0
	admin, err := sarama.NewClusterAdmin(brokers, cfg)
	if err != nil {
		t.Logf("连接 Kafka 删除测试主题失败: %v", err)
		return
	}
	defer admin.Close()
	if err := admin.DeleteTopic(topic); err != nil {
		t.Logf("删除测试主题 %s 失败: %v", topic, err)
	}
}
