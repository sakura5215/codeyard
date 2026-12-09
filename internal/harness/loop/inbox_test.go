package loop

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"testing"

	"github.com/sakura5215/codeyard/internal/events"
	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/llm"
	"github.com/sakura5215/codeyard/internal/llm/llmtest"
)

// 本文件验证任务进行期间用户发来的消息：不丢失、在下一轮请求之前交给模型、不重复、不打断正在进行的这一轮。

// memInbox 是内存里的会话消息队列。
type memInbox struct {
	mu    sync.Mutex
	msgs  []UserMessage
	acked []string
	calls int
	// err 不为空时读取队列返回这个错误。
	err error
	// ackErr 不为空时确认返回这个错误，消息留在队列里（相当于进程在写日志之后、确认之前崩溃）。
	ackErr error
	// onRead 在每次读取队列时被调用，参数是这是第几次读取。用它模拟"消息在某一轮进行途中到达"。
	onRead func(n int)
	// onAck 在确认时被调用，用来检查确认发生在写日志之后。
	onAck func(ids []string)
}

func (b *memInbox) Push(id, content string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.msgs = append(b.msgs, UserMessage{ID: id, Content: content})
}

func (b *memInbox) Pending(context.Context) ([]UserMessage, error) {
	b.mu.Lock()
	n := b.calls + 1
	b.calls = n
	// 先记下此刻队列里有什么，再通知"读取发生了"：回调里新放入的消息要到下一次读取才看得到。
	list := append([]UserMessage(nil), b.msgs...)
	err := b.err
	b.mu.Unlock()
	if b.onRead != nil {
		b.onRead(n)
	}
	return list, err
}

func (b *memInbox) Delivered(_ context.Context, ids []string) error {
	if b.onAck != nil {
		b.onAck(ids)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ackErr != nil {
		return b.ackErr
	}
	b.acked = append(b.acked, ids...)
	kept := b.msgs[:0:0]
	for _, m := range b.msgs {
		used := false
		for _, id := range ids {
			used = used || id == m.ID
		}
		if !used {
			kept = append(kept, m)
		}
	}
	b.msgs = kept
	return nil
}

func (b *memInbox) ackedList() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.acked...)
}

func (b *memInbox) pendingList() []UserMessage {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]UserMessage(nil), b.msgs...)
}

// 任务还在排队时用户就补充了一句：模型第一次请求时就同时看到最初的指令和这句补充。
func TestMessageQueuedBeforeStartReachesFirstRequest(t *testing.T) {
	ctx := context.Background()
	fake := llmtest.New(llmtest.Turn{Text: "完成"})
	sink := &memSink{}
	inbox := &memInbox{}
	inbox.Push("m1", "顺便加一个 README")
	h := New(Config{Model: "fake"}, fake, testRegistry(t), sink, Options{Logger: slog.New(slog.DiscardHandler), Inbox: inbox})
	sess, err := session.Open(t.TempDir(), "session")
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	res, err := h.Start(ctx, "task", sess, testWorkspace(t), startPayload)
	if err != nil || res.Status != StatusCompleted {
		t.Fatalf("任务应正常完成: %+v %v", res, err)
	}
	msgs := fake.Requests()[0].Messages
	if len(msgs) != 2 || msgs[0].Content != startPayload.Instruction || msgs[1].Content != "顺便加一个 README" || msgs[1].Role != llm.RoleUser {
		t.Fatalf("模型第一次请求应看到指令和补充: %+v", msgs)
	}
	if got := inbox.ackedList(); len(got) != 1 || got[0] != "m1" {
		t.Errorf("消息应在写进日志之后被确认，实际确认 %v", got)
	}
	if !equalTypes(sink.types(), []events.Type{
		events.TypeTurnStarted, events.TypeMessageDelivered, events.TypeTextDelta, events.TypeTurnCompleted, events.TypeRunFinished,
	}) {
		t.Errorf("事件顺序不对: %v", sink.types())
	}
}

// 消息在第 1 轮进行途中到达：第 1 轮照常做完（模型请求和工具都不受影响），
// 第 2 轮请求之前消息被加进对话，模型第 2 次请求时看到它排在工具结果之后。
func TestMessageArrivingMidTurnIsDeliveredBeforeNextRequest(t *testing.T) {
	ctx := context.Background()
	fake := llmtest.New(
		llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("c1", "list_dir", nil)}},
		llmtest.Turn{Text: "完成"},
	)
	sink := &memSink{}
	inbox := &memInbox{}
	// 第 1 次读队列（第 1 轮开始时）之后消息才到：第 1 轮看不到它，第 2 轮开始时读到它。
	inbox.onRead = func(n int) {
		if n == 1 {
			inbox.Push("m1", "不用列目录了，直接结束")
		}
	}
	var ackedAfterLog bool
	sess, err := session.Open(t.TempDir(), "session")
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	inbox.onAck = func(ids []string) {
		entries, _ := sess.Entries()
		for _, e := range entries {
			var p session.UserMessagePayload
			if e.Kind == session.KindUserMessage {
				_ = json.Unmarshal(e.Payload, &p)
				ackedAfterLog = ackedAfterLog || p.MessageID == ids[0]
			}
		}
	}
	h := New(Config{Model: "fake"}, fake, testRegistry(t), sink, Options{Logger: slog.New(slog.DiscardHandler), Inbox: inbox})
	res, err := h.Start(ctx, "task", sess, testWorkspace(t), startPayload)
	if err != nil || res.Status != StatusCompleted || res.Turns != 2 {
		t.Fatalf("任务应正常跑完两轮: %+v %v", res, err)
	}
	reqs := fake.Requests()
	if len(reqs) != 2 || len(reqs[0].Messages) != 1 {
		t.Fatalf("第 1 轮的请求不应包含这条消息: %d 次请求，第 1 次 %+v", len(reqs), reqs[0].Messages)
	}
	second := reqs[1].Messages
	if len(second) != 4 || second[2].Role != llm.RoleTool || second[3].Content != "不用列目录了，直接结束" {
		t.Fatalf("第 2 轮的请求应在工具结果之后带上这条消息: %+v", second)
	}
	if !ackedAfterLog {
		t.Error("确认消息时，它应该已经在会话日志里")
	}
	want := []events.Type{
		events.TypeTurnStarted, events.TypeToolCalled, events.TypeToolFinished, events.TypeTurnCompleted,
		events.TypeTurnStarted, events.TypeMessageDelivered, events.TypeTextDelta, events.TypeTurnCompleted, events.TypeRunFinished,
	}
	if !equalTypes(sink.types(), want) {
		t.Errorf("事件顺序不对:\n期望 %v\n实际 %v", want, sink.types())
	}
	for _, e := range sink.events {
		if e.Type == events.TypeMessageDelivered {
			var p events.MessageDeliveredPayload
			if err := e.Decode(&p); err != nil || p.MessageID != "m1" || p.Turn != 2 {
				t.Errorf("交付事件的内容不对: %+v %v", p, err)
			}
		}
	}
}

// 读不到队列不影响任务：消息留在队列里，之后的运行会读到它。
func TestInboxReadFailureDoesNotStopTask(t *testing.T) {
	ctx := context.Background()
	fake := llmtest.New(llmtest.Turn{Text: "完成"})
	inbox := &memInbox{err: errors.New("数据库不可用")}
	inbox.Push("m1", "补充")
	h := New(Config{Model: "fake"}, fake, testRegistry(t), &memSink{}, Options{Logger: slog.New(slog.DiscardHandler), Inbox: inbox})
	res, err := h.Start(ctx, "task", sessionLog(t, "session"), testWorkspace(t), startPayload)
	if err != nil || res.Status != StatusCompleted {
		t.Fatalf("读不到队列时任务应照常完成: %+v %v", res, err)
	}
	if pending := inbox.pendingList(); len(pending) != 1 {
		t.Errorf("消息应留在队列里，实际 %v", pending)
	}
}

// 消息写进了会话日志、但还没来得及向队列确认时进程崩溃：之后的运行会再次读到这条消息，
// 它不会被重复加进对话，只会补上确认。同一批里没写过的消息照常交给模型。
func TestMessageWrittenBeforeCrashIsNotDuplicated(t *testing.T) {
	ctx := context.Background()
	inbox := &memInbox{ackErr: errors.New("进程在确认之前崩溃")}
	inbox.Push("m1", "第一条补充")
	sess := sessionLog(t, "session")
	first := llmtest.New(llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("c1", "list_dir", nil)}}, llmtest.Turn{Text: "完成"})
	h := New(Config{Model: "fake"}, first, testRegistry(t), &memSink{}, Options{Logger: slog.New(slog.DiscardHandler), Inbox: inbox})
	if res, err := h.Start(ctx, "task-1", sess, testWorkspace(t), startPayload); err != nil || res.Status != StatusCompleted {
		t.Fatalf("第一次运行应正常完成: %+v %v", res, err)
	}
	if len(inbox.pendingList()) != 1 {
		t.Fatal("模拟的前提不成立：消息应仍在队列里")
	}

	// 下一个任务：队列里有上次没确认的消息和一条新消息。
	inbox.ackErr = nil
	inbox.Push("m2", "第二条补充")
	second := llmtest.New(llmtest.Turn{Text: "完成"})
	h2 := New(Config{Model: "fake"}, second, testRegistry(t), &memSink{}, Options{Logger: slog.New(slog.DiscardHandler), Inbox: inbox})
	if res, err := h2.Continue(ctx, "task-2", sess, testWorkspace(t), session.StartPayload{Instruction: "继续", Model: "fake"}); err != nil || res.Status != StatusCompleted {
		t.Fatalf("继续应正常完成: %+v %v", res, err)
	}
	msgs := second.Requests()[0].Messages
	count := func(s string) int {
		n := 0
		for _, m := range msgs {
			if m.Content == s {
				n++
			}
		}
		return n
	}
	if count("第一条补充") != 1 || count("第二条补充") != 1 {
		t.Errorf("两条消息都应只出现一次: %+v", msgs)
	}
	if got := inbox.ackedList(); len(got) != 2 {
		t.Errorf("两条消息都应被确认，实际 %v", got)
	}
	if pending := inbox.pendingList(); len(pending) != 0 {
		t.Errorf("队列应被清空，实际 %v", pending)
	}
}

// 写不进会话日志时：任务以失败结束，这条消息不被确认，之后的运行会重新交给模型。
func TestMessageIsNotAcknowledgedWhenLogWriteFails(t *testing.T) {
	ctx := context.Background()
	inbox := &memInbox{}
	inbox.Push("m1", "补充")
	sess := sessionLog(t, "session")
	inbox.onRead = func(int) { _ = sess.Close() }
	h := New(Config{Model: "fake"}, llmtest.New(llmtest.Turn{Text: "完成"}), testRegistry(t), &memSink{}, Options{
		Logger: slog.New(slog.DiscardHandler), Inbox: inbox,
	})
	res, err := h.Start(ctx, "task", sess, testWorkspace(t), startPayload)
	if err != nil || res.Status != StatusFailed {
		t.Fatalf("写日志失败时任务应以失败结束: %+v %v", res, err)
	}
	if len(inbox.ackedList()) != 0 || len(inbox.pendingList()) != 1 {
		t.Errorf("写日志失败的消息不应被确认: 已确认 %v，待处理 %v", inbox.ackedList(), inbox.pendingList())
	}
}

// 没有配置消息队列时，任务照常运行。
func TestNoInboxIsFine(t *testing.T) {
	ctx := context.Background()
	h := New(Config{Model: "fake"}, llmtest.New(llmtest.Turn{Text: "完成"}), testRegistry(t), &memSink{}, Options{Logger: slog.New(slog.DiscardHandler)})
	if res, err := h.Start(ctx, "task", sessionLog(t, "session"), testWorkspace(t), startPayload); err != nil || res.Status != StatusCompleted {
		t.Fatalf("任务应正常完成: %+v %v", res, err)
	}
}

// 结束事件分四种。中途停下的事件写明原因和能否继续；出错结束的事件也说明可以继续。
func TestEndEventsSayWhatHappened(t *testing.T) {
	ctx := context.Background()
	last := func(t *testing.T, opts Options) events.Event {
		t.Helper()
		sink := &memSink{}
		opts.Logger = slog.New(slog.DiscardHandler)
		h := New(Config{Model: "fake"}, llmtest.New(llmtest.Turn{Text: "完成"}), testRegistry(t), sink, opts)
		if _, err := h.Start(ctx, "task", sessionLog(t, "session"), testWorkspace(t), startPayload); err != nil {
			t.Fatal(err)
		}
		evs := sink.events
		return evs[len(evs)-1]
	}
	ev := last(t, Options{Budget: BudgetFunc(func(context.Context, Estimate) error { return ErrQuotaExhausted })})
	var stopped events.RunStoppedPayload
	if ev.Type != events.TypeRunStopped {
		t.Fatalf("额度不够应是中途停下事件，实际 %s", ev.Type)
	}
	if err := ev.Decode(&stopped); err != nil || stopped.ReasonCode != string(StatusQuotaExhausted) || stopped.Reason == "" || !stopped.CanContinue {
		t.Errorf("停下事件的内容不对: %+v %v", stopped, err)
	}
	ev = last(t, Options{Budget: BudgetFunc(func(context.Context, Estimate) error { return errors.New("数据库不可用") })})
	var failed events.RunFailedPayload
	if ev.Type != events.TypeRunFailed {
		t.Fatalf("检查出错应是出错结束事件，实际 %s", ev.Type)
	}
	if err := ev.Decode(&failed); err != nil || failed.Error == "" || !failed.CanContinue {
		t.Errorf("出错事件的内容不对: %+v %v", failed, err)
	}
	for _, s := range []Status{StatusCompleted, StatusFailed, StatusCancelled} {
		if s.Stopped() {
			t.Errorf("%s 不应算作中途停下", s)
		}
	}
	for _, s := range []Status{StatusQuotaExhausted, StatusMaxTurns, StatusTimeout} {
		if !s.Stopped() || s.StopReason() == "" || s.StopReason() == string(s) {
			t.Errorf("%s 应算作中途停下并有一句说明", s)
		}
	}
}

func sessionLog(t *testing.T, name string) *session.Log {
	t.Helper()
	sess, err := session.Open(t.TempDir(), name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sess.Close() })
	return sess
}
