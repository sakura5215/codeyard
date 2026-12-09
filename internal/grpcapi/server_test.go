package grpcapi

// CodeYard 服务的一元调用：鉴权、提交、查询、取消、额度、发消息。

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"

	pb "github.com/sakura5215/codeyard/gen/codeyard/v1"
	"github.com/sakura5215/codeyard/internal/store"
)

func TestGRPCSubmitAndQuery(t *testing.T) {
	h := newHarness(t, "admin-secret")
	ctx := context.Background()

	// 没有凭据、凭据错误：都是未通过鉴权。
	_, key := h.createTenant(t, "提交租户", 1000)
	_, err := h.client.GetAccount(ctx, &pb.GetAccountRequest{})
	wantCode(t, err, codes.Unauthenticated, "unauthorized")
	_, err = h.client.GetAccount(auth("cy_wrong"), &pb.GetAccountRequest{})
	wantCode(t, err, codes.Unauthenticated, "unauthorized")

	// 正常提交：任务进入队列，发出一条任务通知。提交时不扣额度。
	input := &pb.SubmitTaskInput{IdempotencyKey: "order-1", RepoUrl: "https://example.com/a.git", Instruction: "加一个 README"}
	res, err := h.client.SubmitTasks(auth(key), &pb.SubmitTasksRequest{Tasks: []*pb.SubmitTaskInput{input}})
	if err != nil {
		t.Fatal(err)
	}
	if res.GetDisposition() != pb.RequestDisposition_REQUEST_DISPOSITION_CREATED || len(res.GetTasks()) != 1 {
		t.Fatalf("提交结果不对: %v", res)
	}
	task := res.GetTasks()[0]
	if task.GetStatus() != pb.TaskStatus_TASK_STATUS_QUEUED || task.GetSessionId() != task.GetId() || task.GetBatchId() != res.GetBatchId() || task.GetOutcome() != nil {
		t.Fatalf("新任务不对: %v", task)
	}
	if h.pub.count() != 1 {
		t.Fatalf("提交时应发出一条任务通知，实际 %d 条", h.pub.count())
	}
	acc, err := h.client.GetAccount(auth(key), &pb.GetAccountRequest{})
	if err != nil || acc.GetAvailable() != 1000 || acc.GetUsed() != 0 || acc.GetQuotaLimit() != 1000 {
		t.Fatalf("提交时不应扣减额度: %v %v", acc, err)
	}

	// 幂等：用同一个键再提交，拿回同一个任务，不新建、不重复通知。
	again, err := h.client.SubmitTasks(auth(key), &pb.SubmitTasksRequest{Tasks: []*pb.SubmitTaskInput{input}})
	if err != nil {
		t.Fatal(err)
	}
	if again.GetDisposition() != pb.RequestDisposition_REQUEST_DISPOSITION_ALREADY_EXISTS || again.GetTasks()[0].GetId() != task.GetId() {
		t.Fatalf("重复提交应返回原任务: %v", again)
	}
	if h.pub.count() != 1 {
		t.Fatalf("重复提交不应再发通知，实际 %d 条", h.pub.count())
	}

	// 查询与分页。
	got, err := h.client.GetTask(auth(key), &pb.GetTaskRequest{TaskId: task.GetId()})
	if err != nil || got.GetId() != task.GetId() || got.GetStatus() != pb.TaskStatus_TASK_STATUS_QUEUED {
		t.Fatalf("查询任务失败: %v %v", got, err)
	}
	if _, err := h.client.SubmitTasks(auth(key), &pb.SubmitTasksRequest{Tasks: []*pb.SubmitTaskInput{{Instruction: "第二个"}}}); err != nil {
		t.Fatal(err)
	}
	page, err := h.client.ListTasks(auth(key), &pb.ListTasksRequest{PageSize: 1})
	if err != nil || len(page.GetTasks()) != 1 || page.GetNextPageToken() == "" {
		t.Fatalf("第一页不对: %v %v", page, err)
	}
	next, err := h.client.ListTasks(auth(key), &pb.ListTasksRequest{PageSize: 1, PageToken: page.GetNextPageToken()})
	if err != nil || len(next.GetTasks()) != 1 || next.GetTasks()[0].GetId() != task.GetId() {
		t.Fatalf("第二页不对: %v %v", next, err)
	}
	// 只列出排队中的任务：两个都在排队。
	list, err := h.client.ListTasks(auth(key), &pb.ListTasksRequest{Status: pb.TaskStatus_TASK_STATUS_QUEUED})
	if err != nil || len(list.GetTasks()) != 2 {
		t.Fatalf("按状态列出不对: %v %v", list, err)
	}

	// 别的租户看不到这个任务。
	_, other := h.createTenant(t, "别的租户", 1000)
	_, err = h.client.GetTask(auth(other), &pb.GetTaskRequest{TaskId: task.GetId()})
	wantCode(t, err, codes.NotFound, "not_found")

	// 取消排队中的任务：直接变成已取消；再取消一次说明它已经结束。
	cancelled, err := h.client.CancelTask(auth(key), &pb.CancelTaskRequest{TaskId: task.GetId()})
	if err != nil || cancelled.GetStatus() != pb.TaskStatus_TASK_STATUS_CANCELLED {
		t.Fatalf("取消应成功: %v %v", cancelled, err)
	}
	if o := cancelled.GetOutcome(); o.GetKind() != pb.OutcomeKind_OUTCOME_KIND_CANCELLED || !o.GetCanContinue() {
		t.Fatalf("取消的任务应说明结束方式: %v", o)
	}
	_, err = h.client.CancelTask(auth(key), &pb.CancelTaskRequest{TaskId: task.GetId()})
	wantCode(t, err, codes.FailedPrecondition, "already_finished")

	// 请求不合法。
	_, err = h.client.SubmitTasks(auth(key), &pb.SubmitTasksRequest{})
	wantCode(t, err, codes.InvalidArgument, "bad_request")

	// 批次的进度按任务表统计。
	batch, err := h.client.GetBatch(auth(key), &pb.GetBatchRequest{BatchId: res.GetBatchId()})
	if err != nil || batch.GetCounts().GetCancelled() != 1 {
		t.Fatalf("批次进度不对: %v %v", batch, err)
	}
	batches, err := h.client.ListBatches(auth(key), &pb.ListBatchesRequest{})
	if err != nil || len(batches.GetBatches()) != 2 || batches.GetNextPageToken() != "" {
		t.Fatalf("列出批次不对: %v %v", batches, err)
	}
}

// 额度的规则与 HTTP 接口相同：批次里的任务共用设置；额度用尽的租户不能再提交。
func TestGRPCBatchAndQuota(t *testing.T) {
	h := newHarness(t, "admin-secret")
	tenantID, key := h.createTenant(t, "额度租户", 300)
	ctx := auth(key)
	res, err := h.client.SubmitTasks(ctx, &pb.SubmitTasksRequest{
		Batch: &pb.BatchOptions{Instruction: "共用指令", MaxRuntimeSeconds: 120},
		Tasks: []*pb.SubmitTaskInput{{}, {}, {}},
	})
	if err != nil || len(res.GetTasks()) != 3 {
		t.Fatalf("三个任务应受理成功: %v %v", res, err)
	}
	first := res.GetTasks()[0]
	if first.GetInstruction() != "共用指令" || first.GetMaxRuntimeSeconds() != 120 || first.GetModel() != "test-model" {
		t.Fatalf("任务应继承批次的设置: %v", first)
	}
	if h.pub.count() != 3 {
		t.Fatalf("应为每个任务发一条通知，实际 %d 条", h.pub.count())
	}

	// 额度用尽：ResourceExhausted，错误代码 insufficient_quota，不再写入任务。
	if _, _, err := h.st.Charge(context.Background(), tenantID, 300); err != nil {
		t.Fatal(err)
	}
	_, err = h.client.SubmitTasks(ctx, &pb.SubmitTasksRequest{Tasks: []*pb.SubmitTaskInput{{Instruction: "x"}}})
	wantCode(t, err, codes.ResourceExhausted, "insufficient_quota")
	if h.pub.count() != 3 {
		t.Fatalf("额度用尽时不应发通知，实际 %d 条", h.pub.count())
	}
	acc, _ := h.client.GetAccount(ctx, &pb.GetAccountRequest{})
	if acc.GetAvailable() != 0 || acc.GetUsed() != 300 {
		t.Fatalf("额度账户不对: %v", acc)
	}
}

// 用量明细：每一行对应一次模型请求。
func TestGRPCUsage(t *testing.T) {
	h := newHarness(t, "admin-secret")
	tenantID, key := h.createTenant(t, "用量租户", 1000)
	ctx := context.Background()
	_, tasks, err := h.st.CreateBatchWithTasks(ctx, store.Batch{TenantID: tenantID, Instruction: "x", Model: "m", MaxRuntimeSeconds: 60}, []store.TaskInput{{}})
	if err != nil {
		t.Fatal(err)
	}
	task := tasks[0]
	if _, err := h.st.AppendUsage(ctx, []store.UsageEntry{
		{EventID: store.UsageEventID(task.ID, store.UsageModel, 1), TaskID: task.ID, TenantID: tenantID, Turn: 1, Kind: store.UsageModel, Model: "m",
			Usage: store.Usage{PromptTokens: 100, CompletionTokens: 20}, Credits: 7},
		{EventID: store.UsageEventID(task.ID, store.UsageCompaction, 2), TaskID: task.ID, TenantID: tenantID, Turn: 2, Kind: store.UsageCompaction, Model: "m",
			Usage: store.Usage{PromptTokens: 50}, Credits: 3},
	}); err != nil {
		t.Fatal(err)
	}
	u, err := h.client.GetTaskUsage(auth(key), &pb.GetTaskUsageRequest{TaskId: string(task.ID)})
	if err != nil || len(u.GetEntries()) != 2 {
		t.Fatalf("用量明细不对: %v %v", u, err)
	}
	e := u.GetEntries()[1]
	if e.GetKind() != pb.UsageKind_USAGE_KIND_COMPACTION || e.GetTurn() != 2 || e.GetCredits() != 3 || e.GetUsage().GetPromptTokens() != 50 {
		t.Errorf("第二行不对: %v", e)
	}
	if u.GetTotal().GetPromptTokens() != 150 || u.GetTotal().GetCompletionTokens() != 20 || u.GetCredits() != 10 {
		t.Errorf("合计不对: %v", u)
	}
}

// 在会话里发消息：会话忙时排队，会话空闲时成为新任务，重复请求拿回第一次的结果。
func TestGRPCSendMessage(t *testing.T) {
	h := newHarness(t, "admin-secret")
	_, key := h.createTenant(t, "发消息租户", 1000)
	ctx := auth(key)
	res, err := h.client.SubmitTasks(ctx, &pb.SubmitTasksRequest{Tasks: []*pb.SubmitTaskInput{{Instruction: "写一个文件", RepoUrl: "https://example.com/a.git", IdempotencyKey: "first"}}})
	if err != nil {
		t.Fatal(err)
	}
	first := res.GetTasks()[0]

	// 会话忙：这句话排队，不建任务、不发任务通知。
	sent, err := h.client.SendMessage(ctx, &pb.SendMessageRequest{TaskId: first.GetId(), Instruction: "顺便加一个 README", IdempotencyKey: "m1"})
	if err != nil {
		t.Fatal(err)
	}
	m := sent.GetMessage()
	if m == nil || m.GetStatus() != pb.MessageStatus_MESSAGE_STATUS_PENDING || m.GetSessionId() != first.GetId() || m.GetContent() != "顺便加一个 README" {
		t.Fatalf("会话忙时这句话应排队: %v", sent)
	}
	if sent.GetDisposition() != pb.RequestDisposition_REQUEST_DISPOSITION_CREATED || h.pub.count() != 1 {
		t.Fatalf("消息排队时不应发任务通知: %v %d", sent.GetDisposition(), h.pub.count())
	}
	// 同一个幂等键再发：拿回同一条消息。
	replay, err := h.client.SendMessage(ctx, &pb.SendMessageRequest{TaskId: first.GetId(), Instruction: "顺便加一个 README", IdempotencyKey: "m1"})
	if err != nil || replay.GetDisposition() != pb.RequestDisposition_REQUEST_DISPOSITION_ALREADY_EXISTS || replay.GetMessage().GetId() != m.GetId() {
		t.Fatalf("重复发送应返回原消息: %v %v", replay, err)
	}
	// 会话忙时，没有内容的话没有意义。
	_, err = h.client.SendMessage(ctx, &pb.SendMessageRequest{TaskId: first.GetId()})
	wantCode(t, err, codes.Aborted, "session_busy")

	// 会话里能看到这条还没交给模型的消息，此时不能再接新任务。
	sess, err := h.client.GetSession(ctx, &pb.GetSessionRequest{SessionId: first.GetId()})
	if err != nil || len(sess.GetPendingMessages()) != 1 || sess.GetCanContinue() || sess.GetSessionId() != first.GetSessionId() {
		t.Fatalf("会话不对: %v %v", sess, err)
	}

	// 第一个任务正常结束：结束方式是"正常结束"，执行结果原样带出。
	b := context.Background()
	if _, ok, _ := h.st.ClaimTask(b, store.ID(first.GetId()), "w1"); !ok {
		t.Fatal("领取应成功")
	}
	ok, err := h.st.FinishTask(b, store.FinishParams{TaskID: store.ID(first.GetId()), WorkerID: "w1", Status: store.StatusSucceeded,
		Result: map[string]any{"status": "completed", "output": "已写入"}})
	if err != nil || !ok {
		t.Fatalf("结束任务应成功: %v", err)
	}
	done, err := h.client.GetTask(ctx, &pb.GetTaskRequest{TaskId: first.GetId()})
	if err != nil || done.GetOutcome().GetKind() != pb.OutcomeKind_OUTCOME_KIND_COMPLETED || done.GetOutcome().GetCanContinue() {
		t.Fatalf("正常结束的任务不对: %v %v", done.GetOutcome(), err)
	}
	if len(done.GetResult().GetFields()) != 2 || done.GetResult().GetFields()["output"].GetStringValue() != "已写入" {
		t.Fatalf("任务的执行结果应原样返回: %v", done.GetResult())
	}

	// 会话空闲：没有内容的一句话就是"继续"，成为一个新任务，沿用原来的仓库。
	sent, err = h.client.SendMessage(ctx, &pb.SendMessageRequest{TaskId: first.GetId(), IdempotencyKey: "follow-1"})
	if err != nil {
		t.Fatal(err)
	}
	follow := sent.GetTask()
	if follow == nil || sent.GetMessage() != nil {
		t.Fatalf("会话空闲时应返回新任务: %v", sent)
	}
	if follow.GetSessionId() != first.GetSessionId() || follow.GetStatus() != pb.TaskStatus_TASK_STATUS_QUEUED ||
		follow.GetInstruction() != "接着上一次的结果继续。" || follow.GetRepoUrl() != "https://example.com/a.git" {
		t.Fatalf("新任务不对: %v", follow)
	}
	if h.pub.count() != 2 {
		t.Fatalf("成为新任务时应发出一条任务通知，实际 %d 条", h.pub.count())
	}
	// 重复请求拿回同一个任务。
	replay, err = h.client.SendMessage(ctx, &pb.SendMessageRequest{TaskId: first.GetId(), IdempotencyKey: "follow-1"})
	if err != nil || replay.GetTask().GetId() != follow.GetId() || replay.GetDisposition() != pb.RequestDisposition_REQUEST_DISPOSITION_ALREADY_EXISTS {
		t.Fatalf("重复请求应返回原任务: %v %v", replay, err)
	}
	// 会话里现在有两个任务；新任务在排队，所以还不能继续。
	sess, err = h.client.GetSession(ctx, &pb.GetSessionRequest{SessionId: first.GetSessionId()})
	if err != nil || len(sess.GetTasks()) != 2 || sess.GetTasks()[0].GetId() != first.GetId() || sess.GetCanContinue() {
		t.Fatalf("会话里应有两个任务，且现在不能继续: %v %v", sess, err)
	}
	// 会话不属于当前租户。
	_, other := h.createTenant(t, "别的发消息租户", 1000)
	_, err = h.client.SendMessage(auth(other), &pb.SendMessageRequest{TaskId: first.GetId(), Instruction: "继续"})
	wantCode(t, err, codes.NotFound, "not_found")
}
