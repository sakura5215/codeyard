package grpcapi

// 进度事件流：已有的从头补发、从指定的序号接着发；任务运行期间新到的事件实时推送；
// 任务结束后，流在发完最后一条事件之后正常结束。

import (
	"context"
	"io"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/sakura5215/codeyard/gen/codeyard/v1"
	"github.com/sakura5215/codeyard/internal/store"
)

// recv 等待流上的下一条事件，超过时限就失败。
func recv(t *testing.T, stream pb.CodeYard_WatchEventsClient) *pb.Event {
	t.Helper()
	type result struct {
		ev  *pb.Event
		err error
	}
	ch := make(chan result, 1)
	go func() {
		ev, err := stream.Recv()
		ch <- result{ev, err}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatalf("应收到一条事件，实际出错: %v", r.err)
		}
		return r.ev
	case <-time.After(5 * time.Second):
		t.Fatal("5 秒内没有收到事件")
		return nil
	}
}

// recvEOF 断言流正常结束。
func recvEOF(t *testing.T, stream pb.CodeYard_WatchEventsClient) {
	t.Helper()
	if _, err := stream.Recv(); err != io.EOF {
		t.Fatalf("流应正常结束，实际 %v", err)
	}
}

func TestGRPCWatchEvents(t *testing.T) {
	h := newHarness(t, "admin-secret")
	tenantID, key := h.createTenant(t, "事件租户", 1000)
	b := context.Background()
	_, tasks, err := h.st.CreateBatchWithTasks(b, store.Batch{TenantID: tenantID, Instruction: "x", Model: "m", MaxRuntimeSeconds: 60}, []store.TaskInput{{RepoURL: "r"}})
	if err != nil {
		t.Fatal(err)
	}
	task := tasks[0]
	if _, ok, _ := h.st.ClaimTask(b, task.ID, "w1"); !ok {
		t.Fatal("领取应成功")
	}
	now := time.Now()
	// 前三条是常见的事件；第四条是这份协议不认识的事件种类，它要原样带出，调用方不能丢掉它。
	if _, err := h.st.AppendEvents(b, []store.TaskEvent{
		{TaskID: task.ID, Seq: 1, Type: "turn_started", Payload: []byte(`{"turn":1}`), At: now},
		{TaskID: task.ID, Seq: 2, Type: "tool_called", Payload: []byte(`{"turn":1,"call_id":"c1","name":"write_file","args":{"path":"a.py","content":"print(1)"}}`), At: now},
		{TaskID: task.ID, Seq: 3, Type: "text_delta", Payload: []byte(`{"turn":1,"delta":"我来写。"}`), At: now},
		{TaskID: task.ID, Seq: 4, Type: "some_new_kind", Payload: []byte(`{"x":1}`), At: now},
	}); err != nil {
		t.Fatal(err)
	}

	// 任务正在运行：先收到已有的四条，然后流保持着，等后面的事件。
	ctx, cancel := context.WithCancel(auth(key))
	defer cancel()
	stream, err := h.client.WatchEvents(ctx, &pb.WatchEventsRequest{TaskId: string(task.ID)})
	if err != nil {
		t.Fatal(err)
	}
	for i := int64(1); i <= 4; i++ {
		ev := recv(t, stream)
		if ev.GetSeq() != i || ev.GetTaskId() != string(task.ID) {
			t.Fatalf("事件的序号或任务不对: %v", ev)
		}
		switch i {
		case 1:
			if d := ev.GetTurnStarted(); d == nil || d.GetTurn() != 1 || ev.GetType() != "turn_started" {
				t.Fatalf("一轮开始的事件不对: %v", ev)
			}
		case 2:
			d := ev.GetToolCalled()
			if d == nil || d.GetTurn() != 1 || d.GetName() != "write_file" || d.GetCallId() != "c1" {
				t.Fatalf("工具调用的事件不对: %v", ev)
			}
			if args := d.GetArguments(); args == nil || args.GetFields()["path"].GetStringValue() != "a.py" || args.GetFields()["content"].GetStringValue() != "print(1)" {
				t.Fatalf("工具参数应转换成通用结构: %v", args)
			}
		case 3:
			if d := ev.GetTextDelta(); d == nil || d.GetDelta() != "我来写。" {
				t.Fatalf("文本片段的事件不对: %v", ev)
			}
		case 4:
			if ev.GetType() != "some_new_kind" || ev.GetRawPayload().GetFields()["x"].GetNumberValue() != 1 {
				t.Fatalf("不认识的事件种类应原样带出: %v", ev)
			}
		}
	}
	// 流到这里保持着：任务还在运行，它既不会结束，也没有事件可发。
	// 下一步写入的事件会从这条流上到达。

	// 任务运行期间新到的事件要推送过来。这里没有消息队列，发现新事件只靠每秒一次的检查。
	if _, err := h.st.AppendEvents(b, []store.TaskEvent{
		{TaskID: task.ID, Seq: 5, Type: "tool_finished", Payload: []byte(`{"turn":1,"call_id":"c1","output":"已写入","took":1500000000}`), At: now},
	}); err != nil {
		t.Fatal(err)
	}
	ev := recv(t, stream)
	if d := ev.GetToolFinished(); ev.GetSeq() != 5 || d == nil || d.GetOutput() != "已写入" || d.GetTookSeconds() != 1.5 {
		t.Fatalf("工具结束的事件不对: %v", ev)
	}

	// 任务结束：结束事件发完之后，流正常结束。
	if _, err := h.st.AppendEvents(b, []store.TaskEvent{
		{TaskID: task.ID, Seq: 6, Type: "credits_charged", Payload: []byte(`{"turn":1,"kind":"compaction","credits":7,"charged":5,"available":3}`), At: now},
		{TaskID: task.ID, Seq: 7, Type: "run_stopped", Payload: []byte(`{"turns":1,"reason_code":"quota_exhausted","reason":"额度不够","can_continue":true}`), At: now},
	}); err != nil {
		t.Fatal(err)
	}
	if ok, _ := h.st.FinishTask(b, store.FinishParams{TaskID: task.ID, WorkerID: "w1", Status: store.StatusFailed, LastError: "额度不够",
		Result: map[string]any{"status": "quota_exhausted", "turns": 1}}); !ok {
		t.Fatal("结束任务应成功")
	}
	if ev = recv(t, stream); ev.GetSeq() != 6 {
		t.Fatalf("应收到第 6 号事件: %v", ev)
	}
	if d := ev.GetCreditsCharged(); d.GetKind() != pb.UsageKind_USAGE_KIND_COMPACTION || d.GetCredits() != 7 || d.GetCharged() != 5 || d.GetAvailable() != 3 {
		t.Fatalf("额度扣减的事件不对: %v", ev)
	}
	if ev = recv(t, stream); ev.GetSeq() != 7 {
		t.Fatalf("应收到第 7 号事件: %v", ev)
	}
	if d := ev.GetRunStopped(); d.GetReason() != pb.OutcomeReason_OUTCOME_REASON_QUOTA_EXHAUSTED || d.GetMessage() != "额度不够" || !d.GetCanContinue() {
		t.Fatalf("中途停下的事件不对: %v", ev)
	}
	recvEOF(t, stream)

	// 断线重连：从第 6 号之后接着收，只收到第 7 号。
	resumed, err := h.client.WatchEvents(auth(key), &pb.WatchEventsRequest{TaskId: string(task.ID), After: 6})
	if err != nil {
		t.Fatal(err)
	}
	if ev = recv(t, resumed); ev.GetSeq() != 7 {
		t.Fatalf("补发应从第 7 号开始: %v", ev)
	}
	recvEOF(t, resumed)

	// 别的租户不能跟随这个任务。
	_, other := h.createTenant(t, "别的事件租户", 1000)
	s, err := h.client.WatchEvents(auth(other), &pb.WatchEventsRequest{TaskId: string(task.ID)})
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Recv()
	wantCode(t, err, codes.NotFound, "not_found")

	// 序号不能是负数。
	s, err = h.client.WatchEvents(auth(key), &pb.WatchEventsRequest{TaskId: string(task.ID), After: -1})
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Recv()
	wantCode(t, err, codes.InvalidArgument, "bad_request")
}

// 调用方取消调用之后，服务器停止跟随，不再查询数据库。
func TestGRPCWatchEventsCancel(t *testing.T) {
	h := newHarness(t, "admin-secret")
	tenantID, key := h.createTenant(t, "取消租户", 1000)
	b := context.Background()
	_, tasks, err := h.st.CreateBatchWithTasks(b, store.Batch{TenantID: tenantID, Instruction: "x", Model: "m", MaxRuntimeSeconds: 60}, []store.TaskInput{{}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(auth(key))
	stream, err := h.client.WatchEvents(ctx, &pb.WatchEventsRequest{TaskId: string(tasks[0].ID)})
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	// 任务还在排队：流没有任何事件可发，只会因为调用被取消而结束。
	if _, err := stream.Recv(); status.Code(err) != codes.Canceled {
		t.Fatalf("取消之后流应以取消结束，实际 %v", err)
	}
}
