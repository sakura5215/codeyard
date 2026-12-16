package api

// 本文件是接入层的业务：受理任务、查询、在会话里发消息、列出批次、查询额度。
//
// 每个方法只接收已经确认过身份的租户和请求内容，返回数据或者 Error，不接触任何传输细节。
// HTTP 接口和 gRPC 接口都调用这里，所以两种接口的行为、校验规则和错误代码完全相同。

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/store"
)

// SubmitInput 是提交一批任务：批次里的任务共用指令、模型、镜像和最长运行时间。
type SubmitInput struct {
	// BatchInstruction 是批次共用的指令，任务自己没有写指令时使用它。
	BatchInstruction string
	Model            string
	// SandboxImage 为空时使用接入层的默认镜像。
	SandboxImage      string
	MaxRuntimeSeconds int
	// AllowSubagents 为 nil 时表示允许模型派出子智能体。
	AllowSubagents *bool
	Tasks          []store.TaskInput
}

// SubmitTasks 受理一批任务：校验请求、确认租户还有额度、写入任务表、发任务通知。
//
// 用幂等键重复提交时，返回第一次创建的任务，不再创建、不再发通知（Replayed 为 true）。
func (s *Server) SubmitTasks(ctx context.Context, tenant store.ID, in SubmitInput) (SubmitResult, error) {
	if len(in.Tasks) == 0 {
		return SubmitResult{}, ErrBadRequest("至少要提交一个任务")
	}
	if len(in.Tasks) > maxTasksPerBatch {
		return SubmitResult{}, ErrBadRequest("一个批次最多 " + strconv.Itoa(maxTasksPerBatch) + " 个任务")
	}
	batchInstruction := strings.TrimSpace(in.BatchInstruction)
	if len(batchInstruction) > maxInstructionBytes {
		return SubmitResult{}, ErrBadRequest("批次指令过长")
	}
	model, image, maxRuntime := in.Model, in.SandboxImage, in.MaxRuntimeSeconds
	if model == "" {
		model = s.cfg.DefaultModel
	}
	if image == "" {
		image = s.cfg.DefaultSandboxImage
	}
	if maxRuntime == 0 {
		maxRuntime = s.cfg.DefaultMaxRuntimeSec
	}
	if maxRuntime < 0 || maxRuntime > maxRuntimeCeiling {
		return SubmitResult{}, ErrBadRequest("max_runtime_seconds 必须在 1 到 86400 之间")
	}
	if model == "" {
		return SubmitResult{}, InternalError(errors.New("没有配置默认模型，请求里也没有指定模型"))
	}
	inputs := make([]store.TaskInput, 0, len(in.Tasks))
	seen := map[string]bool{}
	for i, t := range in.Tasks {
		ordinal := "第 " + strconv.Itoa(i+1) + " 个任务"
		if len(t.Instruction) > maxInstructionBytes {
			return SubmitResult{}, ErrBadRequest(ordinal + "的指令过长")
		}
		if len(t.RepoURL) > maxRepoURLBytes {
			return SubmitResult{}, ErrBadRequest(ordinal + "的仓库地址过长")
		}
		if len(t.IdempotencyKey) > maxKeyBytes {
			return SubmitResult{}, ErrBadRequest(ordinal + "的幂等键过长")
		}
		if t.IdempotencyKey != "" {
			if seen[t.IdempotencyKey] {
				return SubmitResult{}, ErrBadRequest("同一个请求里的幂等键不能重复")
			}
			seen[t.IdempotencyKey] = true
		}
		if strings.TrimSpace(t.Instruction) == "" && strings.TrimSpace(batchInstruction) == "" {
			return SubmitResult{}, ErrBadRequest(ordinal + "没有指令（任务和批次都没有写）")
		}
		inputs = append(inputs, store.TaskInput{IdempotencyKey: t.IdempotencyKey, RepoURL: t.RepoURL, BaseBranch: t.BaseBranch, Instruction: t.Instruction})
	}

	// 幂等：同一个幂等键已经创建过任务时，直接返回那个任务，不再创建。
	// 先查 Redis（R4）：重复提交的高频路径一次数据库都不用碰；未命中再查数据库。
	single := len(inputs) == 1 && inputs[0].IdempotencyKey != ""
	if single {
		if existing, found := s.rc.GetSubmitKey(ctx, tenant, inputs[0].IdempotencyKey); found {
			return SubmitResult{BatchID: existing.BatchID, Tasks: []TaskView{taskToView(existing)}, Replayed: true}, nil
		}
		existing, err := s.st.GetTaskByKey(ctx, tenant, inputs[0].IdempotencyKey)
		if err == nil {
			s.rc.PutSubmitKey(ctx, tenant, inputs[0].IdempotencyKey, existing)
			return SubmitResult{BatchID: existing.BatchID, Tasks: []TaskView{taskToView(existing)}, Replayed: true}, nil
		}
		if !store.IsNotFound(err) {
			return SubmitResult{}, InternalError(err)
		}
	}

	// 额度用尽的租户不再受理新任务：受理了也发不出第一次模型请求。
	// 这里只拦"可用额度为零"；还剩多少够不够跑完，由 worker 在每次请求模型之前检查。
	acc, err := s.tenantAccount(ctx, tenant)
	if err != nil {
		return SubmitResult{}, InternalError(err)
	}
	if acc.Available <= 0 {
		return SubmitResult{}, ErrInsufficientQuota("额度已用尽，无法提交任务")
	}

	// 1. 写入批次和任务，状态为排队中。此时还没有人知道这些任务。
	b, tasks, err := s.st.CreateBatchWithTasks(ctx, store.Batch{
		TenantID: tenant, Instruction: batchInstruction, Model: model,
		SandboxImage: image, MaxRuntimeSeconds: maxRuntime, AllowSubagents: in.AllowSubagents == nil || *in.AllowSubagents,
	}, inputs)
	if err != nil {
		if store.IsDuplicate(err) {
			// 同一个幂等键的两个请求同时到达，另一个已经创建成功：返回它创建的任务。
			if single {
				if existing, gerr := s.st.GetTaskByKey(ctx, tenant, inputs[0].IdempotencyKey); gerr == nil {
					s.rc.PutSubmitKey(ctx, tenant, inputs[0].IdempotencyKey, existing)
					return SubmitResult{BatchID: existing.BatchID, Tasks: []TaskView{taskToView(existing)}, Replayed: true}, nil
				}
			}
			return SubmitResult{}, ErrConflict("幂等键已被使用")
		}
		return SubmitResult{}, InternalError(err)
	}
	// 记住幂等键创建出的任务（R4）：下一次重复提交直接从 Redis 命中。
	if single {
		s.rc.PutSubmitKey(ctx, tenant, inputs[0].IdempotencyKey, tasks[0])
	}

	// 2. 发任务通知。发送失败不影响受理结果：任务已经在表里，定期修补会补发通知。
	for _, t := range tasks {
		if perr := s.publishTask(ctx, t.ID, tenant); perr != nil {
			s.log.ErrorContext(ctx, "发送任务通知失败，稍后补发", "task", t.ID, "err", perr)
		}
	}
	return SubmitResult{BatchID: b.ID, Tasks: tasksToViews(tasks)}, nil
}

// GetTask 读取一个任务。别的租户的任务按"不存在"回答。
func (s *Server) GetTask(ctx context.Context, tenant, taskID store.ID) (TaskView, error) {
	t, err := s.ownTask(ctx, tenant, taskID)
	if err != nil {
		return TaskView{}, err
	}
	return taskToView(t), nil
}

// ListTasks 按创建时间从新到旧列出任务。
func (s *Server) ListTasks(ctx context.Context, tenant store.ID, q TaskQuery) (TaskPage, error) {
	if q.Status != "" && !q.Status.Valid() {
		return TaskPage{}, ErrBadRequest("status 取值无效")
	}
	limit := pageLimit(q.PageSize)
	tasks, err := s.st.ListTasks(ctx, store.TaskFilter{
		TenantID: tenant, BatchID: q.BatchID, Status: q.Status, Before: q.PageToken, Limit: limit,
	})
	if err != nil {
		return TaskPage{}, InternalError(err)
	}
	page := TaskPage{Tasks: tasksToViews(tasks)}
	// 写满了这一页，多半还有更早的：让调用方从最后一个任务之前接着取。即使恰好没有更多，下一次也只是返回空的一页。
	if len(tasks) == limit {
		page.NextPageToken = tasks[len(tasks)-1].ID
	}
	return page, nil
}

// CancelTask 请求取消任务。排队中的任务直接变成已取消；运行中的任务在下一轮检查时停下。
func (s *Server) CancelTask(ctx context.Context, tenant, taskID store.ID) (TaskView, error) {
	if _, err := s.ownTask(ctx, tenant, taskID); err != nil {
		return TaskView{}, err
	}
	changed, err := s.st.CancelTask(ctx, taskID)
	if err != nil {
		return TaskView{}, InternalError(err)
	}
	if !changed {
		return TaskView{}, ErrAlreadyFinished("任务已经结束，不能取消")
	}
	// 状态变了，让缓存的旧状态失效（R2）。
	s.rc.ForgetTask(ctx, taskID)
	t, err := s.st.GetTask(ctx, taskID)
	if err != nil {
		return TaskView{}, InternalError(err)
	}
	return taskToView(t), nil
}

// TaskUsage 返回一个任务的用量明细。用量明细由计费进程异步入账，稍晚于扣减到达。
func (s *Server) TaskUsage(ctx context.Context, tenant, taskID store.ID) (UsageView, error) {
	if _, err := s.ownTask(ctx, tenant, taskID); err != nil {
		return UsageView{}, err
	}
	entries, err := s.st.ListUsage(ctx, taskID)
	if err != nil {
		return UsageView{}, InternalError(err)
	}
	total, credits, err := s.st.SumUsage(ctx, taskID)
	if err != nil {
		return UsageView{}, InternalError(err)
	}
	view := UsageView{Entries: make([]UsageEntryView, 0, len(entries)), Total: total, Credits: credits}
	for _, e := range entries {
		view.Entries = append(view.Entries, UsageEntryView{
			ID: e.ID, EventID: e.EventID, TaskID: e.TaskID, TenantID: e.TenantID, Turn: e.Turn, Kind: e.Kind, Agent: e.Agent, Model: e.Model,
			Usage: e.Usage, Credits: e.Credits, OccurredAt: e.OccurredAt, CreatedAt: e.CreatedAt,
		})
	}
	return view, nil
}

// ListBatches 按创建时间从新到旧列出批次，并统计每个批次里各种状态的任务数。
func (s *Server) ListBatches(ctx context.Context, tenant store.ID, q BatchQuery) (BatchPage, error) {
	limit := pageLimit(q.PageSize)
	batches, err := s.st.ListBatches(ctx, tenant, q.PageToken, limit)
	if err != nil {
		return BatchPage{}, InternalError(err)
	}
	page := BatchPage{Batches: make([]BatchView, 0, len(batches))}
	for _, b := range batches {
		counts, err := s.st.CountByStatus(ctx, b.ID)
		if err != nil {
			return BatchPage{}, InternalError(err)
		}
		page.Batches = append(page.Batches, batchToView(b, counts))
	}
	if len(batches) == limit {
		page.NextPageToken = batches[len(batches)-1].ID
	}
	return page, nil
}

// GetBatch 读取一个批次及其进度。
func (s *Server) GetBatch(ctx context.Context, tenant, batchID store.ID) (BatchView, error) {
	b, err := s.st.GetBatch(ctx, batchID)
	if err != nil {
		if store.IsNotFound(err) {
			return BatchView{}, ErrNotFound("批次不存在")
		}
		return BatchView{}, InternalError(err)
	}
	if b.TenantID != tenant {
		return BatchView{}, ErrNotFound("批次不存在")
	}
	counts, err := s.st.CountByStatus(ctx, b.ID)
	if err != nil {
		return BatchView{}, InternalError(err)
	}
	return batchToView(b, counts), nil
}

func batchToView(b store.Batch, counts map[store.TaskStatus]int) BatchView {
	return BatchView{
		ID: b.ID, Instruction: b.Instruction, Model: b.Model, SandboxImage: b.SandboxImage,
		MaxRuntimeSeconds: b.MaxRuntimeSeconds, AllowSubagents: b.AllowSubagents, CreatedAt: b.CreatedAt, Counts: statusCounts(counts),
	}
}

// Account 返回租户的额度账户。
func (s *Server) Account(ctx context.Context, tenant store.ID) (AccountView, error) {
	acc, err := s.tenantAccount(ctx, tenant)
	if err != nil {
		return AccountView{}, InternalError(err)
	}
	return accountView(acc), nil
}

// ownTask 读取一个任务，并确认它属于当前租户。别的租户的任务按"不存在"回答，
// 不透露它是否存在。
//
// 读走 Redis 短期缓存（R2，10 秒）：任务被领取、结束、放回队列或取消之后，
// 写状态的那一侧会调 ForgetTask 让缓存失效。租户归属照常校验（缓存里存的是完整任务行）。
func (s *Server) ownTask(ctx context.Context, tenant, taskID store.ID) (store.Task, error) {
	t, found := s.rc.GetTask(ctx, taskID)
	if !found {
		var err error
		t, err = s.st.GetTask(ctx, taskID)
		if err != nil {
			if store.IsNotFound(err) {
				return store.Task{}, ErrNotFound("任务不存在")
			}
			return store.Task{}, InternalError(err)
		}
		s.rc.PutTask(ctx, t)
	}
	if t.TenantID != tenant {
		return store.Task{}, ErrNotFound("任务不存在")
	}
	return t, nil
}

// tenantAccount 读租户的额度账户，读走 Redis 短期缓存（R3，10 秒）。
// 扣减在写完数据库之后让缓存失效（worker 侧）；额度上限调整走管理接口时同样失效。
// 读到最多 10 秒前的余额不影响"可用额度为零才拒绝"这个判断的量级。
func (s *Server) tenantAccount(ctx context.Context, tenant store.ID) (store.Account, error) {
	if acc, found := s.rc.GetAccount(ctx, tenant); found {
		return acc, nil
	}
	acc, err := s.st.Account(ctx, tenant)
	if err != nil {
		return acc, err
	}
	s.rc.PutAccount(ctx, acc)
	return acc, nil
}

// 以下是在会话里发消息和查询会话。

// SendMessage 在一个会话里接用户的一句话。anchor 是会话里的任意一个任务。
//
// 只有用户主动发消息时才会开始新的任务：额度恢复之后平台不会自己把停下的任务重新跑起来，
// 因为用户可能已经另有打算。
//
// 这句话的去向由会话此刻的状态决定：
//   - 会话空闲（上一个任务已经结束）：这句话成为一个新任务的指令，新任务和原来的任务在同一个会话里，
//     共用对话记录和工作区。此时发任务通知。
//   - 会话忙（有任务在排队或运行）：这句话排队，正在运行的任务在下一轮请求模型之前把它加进对话。
//
// 不受理的情况：会话忙而这句话没有内容（session_busy）、排队的消息已到上限（inbox_full）、
// 租户的可用额度为零（insufficient_quota，接了也发不出第一次模型请求）、请求不合法（bad_request）。
// 重复请求（同一个幂等键）不受额度影响：它不会再产生新的任务，直接返回第一次请求的结果。
func (s *Server) SendMessage(ctx context.Context, tenant, anchor store.ID, in MessageInput) (SentView, error) {
	prev, err := s.ownTask(ctx, tenant, anchor)
	if err != nil {
		return SentView{}, err
	}
	in.Instruction = strings.TrimSpace(in.Instruction)
	if len(in.Instruction) > maxInstructionBytes {
		return SentView{}, ErrBadRequest("指令过长")
	}
	if len(in.IdempotencyKey) > maxKeyBytes {
		return SentView{}, ErrBadRequest("幂等键过长")
	}
	if in.IdempotencyKey != "" {
		// 幂等的快速路径（R4）：重复发送直接从 Redis 命中；未命中再查数据库。
		if sent, found := s.rc.GetSentKey(ctx, tenant, in.IdempotencyKey); found {
			return sentView(sent, true), nil
		}
		if sent, found, err := s.st.FindSentByKey(ctx, tenant, in.IdempotencyKey); err != nil {
			return SentView{}, InternalError(err)
		} else if found {
			s.rc.PutSentKey(ctx, tenant, in.IdempotencyKey, sent)
			return sentView(sent, true), nil
		}
	}
	acc, err := s.tenantAccount(ctx, tenant)
	if err != nil {
		return SentView{}, InternalError(err)
	}
	if acc.Available <= 0 {
		return SentView{}, ErrInsufficientQuota("额度已用尽，无法继续任务")
	}
	sent, err := s.st.SendMessage(ctx, prev, store.TaskInput{Instruction: in.Instruction, IdempotencyKey: in.IdempotencyKey})
	if err != nil {
		switch {
		case errors.Is(err, store.ErrSessionBusy):
			return SentView{}, ErrSessionBusy("这个会话里还有任务没有结束，等它结束之后再继续")
		case errors.Is(err, store.ErrInboxFull):
			return SentView{}, ErrInboxFull("这个会话里等待处理的消息太多，等模型处理完再发")
		}
		return SentView{}, InternalError(err)
	}
	// 记住幂等键对应的结果（R4）：数据库写入成功之后才记，下一次重复发送直接命中。
	if in.IdempotencyKey != "" {
		s.rc.PutSentKey(ctx, tenant, in.IdempotencyKey, sent)
	}
	// 会话空闲时这句话成了新任务的指令，发任务通知。发送失败不影响受理结果：
	// 任务已经在表里，定期修补会补发通知。排队中的消息不发通知：正在运行的任务自己会来读它。
	if sent.Task != nil {
		if perr := s.publishTask(ctx, sent.Task.ID, sent.Task.TenantID); perr != nil {
			s.log.ErrorContext(ctx, "发送任务通知失败，稍后补发", "task", sent.Task.ID, "err", perr)
		}
	}
	return sentView(sent, false), nil
}

func sentView(sent store.Sent, replayed bool) SentView {
	v := SentView{Replayed: replayed}
	if sent.Task != nil {
		t := taskToView(*sent.Task)
		v.Task = &t
	}
	if sent.Message != nil {
		v.Message = &MessageView{
			ID: sent.Message.ID, SessionID: sent.Message.SessionID, Content: sent.Message.Content,
			Status: sent.Message.Status, CreatedAt: sent.Message.CreatedAt,
		}
	}
	return v
}

// GetSession 返回一个会话：它里面的全部任务，以及到此刻为止的对话记录。
//
// sessionID 是会话的标识，也就是会话里第一个任务的标识。调用方在用户接着上一次的结果继续之前，
// 用它把之前的经过展示出来；新任务运行时再调用一次，就能看到新增加到对话记录里的内容
// （模型每说完一句话、每执行完一个工具，记录就多一条）。
//
// 对话记录存放在 worker 写日志的目录里。接入层没有配置这个目录（或者多台机器之间没有共享它）时，
// 任务列表照常返回，对话记录为空。
func (s *Server) GetSession(ctx context.Context, tenant, sessionID store.ID) (SessionView, error) {
	anchor, err := s.st.GetTask(ctx, sessionID)
	if err != nil {
		if store.IsNotFound(err) {
			return SessionView{}, ErrNotFound("会话不存在")
		}
		return SessionView{}, InternalError(err)
	}
	if anchor.TenantID != tenant {
		return SessionView{}, ErrNotFound("会话不存在")
	}
	tasks, err := s.st.ListSessionTasks(ctx, anchor.SessionID)
	if err != nil {
		return SessionView{}, InternalError(err)
	}
	// 会话里没有在排队或运行的任务时，才能接新任务。
	busy := false
	for _, t := range tasks {
		if !t.Status.Terminal() {
			busy = true
		}
	}
	view := SessionView{ID: anchor.SessionID, Tasks: tasksToViews(tasks), CanContinue: !busy}
	// 对话记录从会话日志整理出来。日志存在数据库里，所以接入层的任何一个副本都能读到。
	if view.Messages, err = session.ReadTranscript(ctx, s.st, string(anchor.SessionID)); err != nil {
		return SessionView{}, InternalError(err)
	}
	// 还没交给模型的用户消息：它们已经收到，正在运行的任务会在下一轮请求模型之前读取。
	pending, err := s.st.ListPendingMessages(ctx, anchor.SessionID)
	if err != nil {
		return SessionView{}, InternalError(err)
	}
	view.PendingMessages = make([]MessageView, 0, len(pending))
	for _, m := range pending {
		view.PendingMessages = append(view.PendingMessages, MessageView{
			ID: m.ID, SessionID: m.SessionID, Content: m.Content, Status: m.Status, CreatedAt: m.CreatedAt,
		})
	}
	return view, nil
}
