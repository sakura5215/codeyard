package grpcapi

// 本文件实现两个 gRPC 服务。每个方法做三件事：取出租户、调用 api 包里的业务、转换结果。
// 做了什么、为什么这么做，都在 api 包里对应的业务方法上。

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"google.golang.org/grpc/health"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/sakura5215/codeyard/gen/codeyard/v1"
	"github.com/sakura5215/codeyard/internal/api"
	"github.com/sakura5215/codeyard/internal/store"
)

// Server 实现 CodeYard 服务和 Admin 服务。
type Server struct {
	pb.UnimplementedCodeYardServer
	pb.UnimplementedAdminServer
	core   *api.Server
	log    *slog.Logger
	health *health.Server
	// services 是已经注册的业务服务，健康检查按它们逐个报告状态。
	services []string
}

// allowSubagents 取出请求里的 allow_subagents：省略时为 nil，表示允许。
func allowSubagents(b *pb.BatchOptions) *bool {
	if b == nil || b.AllowSubagents == nil {
		return nil
	}
	v := *b.AllowSubagents
	return &v
}

// 以下都是一元调用。

func (s *Server) SubmitTasks(ctx context.Context, req *pb.SubmitTasksRequest) (*pb.SubmitTasksResponse, error) {
	in := api.SubmitInput{BatchInstruction: req.GetBatch().GetInstruction(), Model: req.GetBatch().GetModel(),
		SandboxImage: req.GetBatch().GetSandboxImage(), MaxRuntimeSeconds: int(req.GetBatch().GetMaxRuntimeSeconds()), AllowSubagents: allowSubagents(req.GetBatch())}
	for _, t := range req.GetTasks() {
		// proto 里 deliver 是 optional：省略时走平台的默认（交付），显式给 false 才关掉。
		var deliver *bool
		if t.Deliver != nil {
			v := t.GetDeliver()
			deliver = &v
		}
		// rsi 同理：省略时默认提炼技能，显式给 false 才关掉。
		var rsi *bool
		if t.Rsi != nil {
			v := t.GetRsi()
			rsi = &v
		}
		in.Tasks = append(in.Tasks, store.TaskInput{IdempotencyKey: t.GetIdempotencyKey(), RepoURL: t.GetRepoUrl(), BaseBranch: t.GetBaseBranch(), Instruction: t.GetInstruction(), Deliver: deliver, RSI: rsi})
	}
	res, err := s.core.SubmitTasks(ctx, TenantFrom(ctx), in)
	if err != nil {
		return nil, s.fail(err)
	}
	// gRPC 没有像 HTTP 那样的"201 新建 / 200 重复请求"的区别，用 disposition 说明这次请求和之前的关系。
	disposition := pb.RequestDisposition_REQUEST_DISPOSITION_CREATED
	if res.Replayed {
		disposition = pb.RequestDisposition_REQUEST_DISPOSITION_ALREADY_EXISTS
	}
	return &pb.SubmitTasksResponse{BatchId: string(res.BatchID), Tasks: tasksToProto(res.Tasks), Disposition: disposition}, nil
}

func (s *Server) ListTasks(ctx context.Context, req *pb.ListTasksRequest) (*pb.ListTasksResponse, error) {
	page, err := s.core.ListTasks(ctx, TenantFrom(ctx), api.TaskQuery{
		PageSize: int(req.GetPageSize()), PageToken: store.ID(req.GetPageToken()), BatchID: store.ID(req.GetBatchId()), Status: taskStatusOf(req.GetStatus()),
	})
	if err != nil {
		return nil, s.fail(err)
	}
	return &pb.ListTasksResponse{Tasks: tasksToProto(page.Tasks), NextPageToken: string(page.NextPageToken)}, nil
}

func (s *Server) GetTask(ctx context.Context, req *pb.GetTaskRequest) (*pb.Task, error) {
	t, err := s.core.GetTask(ctx, TenantFrom(ctx), store.ID(req.GetTaskId()))
	if err != nil {
		return nil, s.fail(err)
	}
	return taskToProto(t), nil
}

func (s *Server) CancelTask(ctx context.Context, req *pb.CancelTaskRequest) (*pb.Task, error) {
	t, err := s.core.CancelTask(ctx, TenantFrom(ctx), store.ID(req.GetTaskId()))
	if err != nil {
		return nil, s.fail(err)
	}
	return taskToProto(t), nil
}

func (s *Server) GetTaskUsage(ctx context.Context, req *pb.GetTaskUsageRequest) (*pb.GetTaskUsageResponse, error) {
	u, err := s.core.TaskUsage(ctx, TenantFrom(ctx), store.ID(req.GetTaskId()))
	if err != nil {
		return nil, s.fail(err)
	}
	out := &pb.GetTaskUsageResponse{Entries: make([]*pb.UsageEntry, 0, len(u.Entries)), Total: usageToProto(u.Total), Credits: u.Credits}
	for _, e := range u.Entries {
		out.Entries = append(out.Entries, usageEntryToProto(e))
	}
	return out, nil
}

func (s *Server) SendMessage(ctx context.Context, req *pb.SendMessageRequest) (*pb.SendMessageResponse, error) {
	sent, err := s.core.SendMessage(ctx, TenantFrom(ctx), store.ID(req.GetTaskId()),
		api.MessageInput{Instruction: req.GetInstruction(), IdempotencyKey: req.GetIdempotencyKey()})
	if err != nil {
		return nil, s.fail(err)
	}
	out := &pb.SendMessageResponse{}
	switch {
	case sent.Replayed:
		out.Disposition = pb.RequestDisposition_REQUEST_DISPOSITION_ALREADY_EXISTS
	default:
		out.Disposition = pb.RequestDisposition_REQUEST_DISPOSITION_CREATED
	}
	if sent.Task != nil {
		out.Destination = &pb.SendMessageResponse_Task{Task: taskToProto(*sent.Task)}
	} else if sent.Message != nil {
		out.Destination = &pb.SendMessageResponse_Message{Message: messageToProto(*sent.Message)}
	} else {
		return nil, s.fail(api.InternalError(errors.New("发消息的结果里既没有任务也没有消息")))
	}
	return out, nil
}

func (s *Server) GetSession(ctx context.Context, req *pb.GetSessionRequest) (*pb.GetSessionResponse, error) {
	v, err := s.core.GetSession(ctx, TenantFrom(ctx), store.ID(req.GetSessionId()))
	if err != nil {
		return nil, s.fail(err)
	}
	out := &pb.GetSessionResponse{
		SessionId:       string(v.ID),
		Tasks:           tasksToProto(v.Tasks),
		Messages:        make([]*pb.TranscriptMessage, 0, len(v.Messages)),
		PendingMessages: make([]*pb.SessionMessage, 0, len(v.PendingMessages)),
		CanContinue:     v.CanContinue,
	}
	for _, m := range v.Messages {
		out.Messages = append(out.Messages, transcriptToProto(m))
	}
	for _, m := range v.PendingMessages {
		out.PendingMessages = append(out.PendingMessages, messageToProto(m))
	}
	return out, nil
}

func (s *Server) ListBatches(ctx context.Context, req *pb.ListBatchesRequest) (*pb.ListBatchesResponse, error) {
	page, err := s.core.ListBatches(ctx, TenantFrom(ctx), api.BatchQuery{PageSize: int(req.GetPageSize()), PageToken: store.ID(req.GetPageToken())})
	if err != nil {
		return nil, s.fail(err)
	}
	out := &pb.ListBatchesResponse{Batches: make([]*pb.Batch, 0, len(page.Batches)), NextPageToken: string(page.NextPageToken)}
	for _, b := range page.Batches {
		out.Batches = append(out.Batches, batchToProto(b))
	}
	return out, nil
}

func (s *Server) GetBatch(ctx context.Context, req *pb.GetBatchRequest) (*pb.Batch, error) {
	b, err := s.core.GetBatch(ctx, TenantFrom(ctx), store.ID(req.GetBatchId()))
	if err != nil {
		return nil, s.fail(err)
	}
	return batchToProto(b), nil
}

func (s *Server) GetAccount(ctx context.Context, _ *pb.GetAccountRequest) (*pb.Account, error) {
	a, err := s.core.Account(ctx, TenantFrom(ctx))
	if err != nil {
		return nil, s.fail(err)
	}
	return &pb.Account{QuotaLimit: a.QuotaLimit, Used: a.Used, Available: a.Available}, nil
}

// 以下事件流。

// WatchEvents 按顺序发送一个任务的进度事件，见 api.Server.FollowEvents。
// 任务结束且事件全部发完之后，本次调用正常结束（调用方收到 OK）。
func (s *Server) WatchEvents(req *pb.WatchEventsRequest, stream pb.CodeYard_WatchEventsServer) error {
	ctx := stream.Context()
	if req.GetAfter() < 0 {
		return s.fail(api.ErrBadRequest("after 不能是负数"))
	}
	taskID := store.ID(req.GetTaskId())
	// 先确认这个任务属于当前租户，再开始跟随。
	if _, err := s.core.GetTask(ctx, TenantFrom(ctx), taskID); err != nil {
		return s.fail(err)
	}
	err := s.core.FollowEvents(ctx, taskID, int(req.GetAfter()), api.FollowOptions{
		Send: func(ev store.TaskEvent) error { return stream.Send(eventToProto(ev)) },
	})
	if err == nil {
		return nil
	}
	// 调用方断开或取消了调用：这是正常结束，按取消回报，不记为错误。
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	s.log.ErrorContext(ctx, "事件流中断", "task", taskID, "err", err)
	return s.fail(err)
}

// 以下管理服务。

func (s *Server) CreateTenant(ctx context.Context, req *pb.CreateTenantRequest) (*pb.CreateTenantResponse, error) {
	created, err := s.core.CreateTenant(ctx, req.GetName(), req.GetQuotaLimit())
	if err != nil {
		return nil, s.fail(err)
	}
	return &pb.CreateTenantResponse{
		Tenant: &pb.Tenant{Id: string(created.TenantID), Name: created.Name, QuotaLimit: created.QuotaLimit, Available: created.QuotaLimit, CreatedAt: timestamp(created.CreatedAt)},
		ApiKey: &pb.APIKeyWithSecret{
			Key:    &pb.APIKey{Id: string(created.APIKey.ID), TenantId: string(created.TenantID), Name: created.APIKey.Name, Prefix: created.APIKey.Prefix},
			Secret: created.APIKey.Secret,
		},
	}, nil
}

func (s *Server) GetTenant(ctx context.Context, req *pb.GetTenantRequest) (*pb.Tenant, error) {
	v, err := s.core.GetTenant(ctx, store.ID(req.GetTenantId()))
	if err != nil {
		return nil, s.fail(err)
	}
	return &pb.Tenant{
		Id: string(v.ID), Name: v.Name, QuotaLimit: v.QuotaLimit, Used: v.Used, Available: v.Available, CreatedAt: timestamp(v.CreatedAt),
	}, nil
}

func (s *Server) SetQuota(ctx context.Context, req *pb.SetQuotaRequest) (*pb.SetQuotaResponse, error) {
	limit, err := s.core.SetQuota(ctx, store.ID(req.GetTenantId()), req.GetQuotaLimit())
	if err != nil {
		return nil, s.fail(err)
	}
	return &pb.SetQuotaResponse{QuotaLimit: limit}, nil
}

func (s *Server) CreateAPIKey(ctx context.Context, req *pb.CreateAPIKeyRequest) (*pb.APIKeyWithSecret, error) {
	k, err := s.core.CreateKey(ctx, store.ID(req.GetTenantId()), req.GetName())
	if err != nil {
		return nil, s.fail(err)
	}
	return &pb.APIKeyWithSecret{
		Key: &pb.APIKey{Id: string(k.ID), TenantId: req.GetTenantId(), Name: k.Name, Prefix: k.Prefix}, Secret: k.Secret,
	}, nil
}

func (s *Server) ListAPIKeys(ctx context.Context, req *pb.ListAPIKeysRequest) (*pb.ListAPIKeysResponse, error) {
	keys, err := s.core.ListKeys(ctx, store.ID(req.GetTenantId()))
	if err != nil {
		return nil, s.fail(err)
	}
	out := &pb.ListAPIKeysResponse{Keys: make([]*pb.APIKey, 0, len(keys))}
	for _, k := range keys {
		out.Keys = append(out.Keys, keyToProto(k))
	}
	return out, nil
}

func (s *Server) RevokeAPIKey(ctx context.Context, req *pb.RevokeAPIKeyRequest) (*emptypb.Empty, error) {
	if err := s.core.RevokeKey(ctx, store.ID(req.GetTenantId()), store.ID(req.GetKeyId())); err != nil {
		return nil, s.fail(err)
	}
	return &emptypb.Empty{}, nil
}

func (s *Server) UpsertPrice(ctx context.Context, req *pb.UpsertPriceRequest) (*pb.Price, error) {
	p := req.GetPrice()
	v, err := s.core.UpsertPrice(ctx, api.PriceView{
		Model: p.GetModel(), PromptPerMillion: p.GetPromptPerMillion(), CachedPerMillion: p.GetCachedPerMillion(), CompletionPerMillion: p.GetCompletionPerMillion(),
	})
	if err != nil {
		return nil, s.fail(err)
	}
	return &pb.Price{Model: v.Model, PromptPerMillion: v.PromptPerMillion, CachedPerMillion: v.CachedPerMillion, CompletionPerMillion: v.CompletionPerMillion}, nil
}

// keyToProto 转换一把密钥的登记信息（不含密钥本身）。
func keyToProto(k api.KeyView) *pb.APIKey {
	return &pb.APIKey{
		Id: string(k.ID), TenantId: string(k.TenantID), Name: k.Name, Prefix: k.Prefix, Revoked: k.Revoked,
		CreatedAt: timestamp(k.CreatedAt), LastUsedAt: timestampOpt(k.LastUsedAt),
	}
}

// taskStatusOf 把协议里的任务状态翻译成存储里的状态。未指定表示不过滤。
func taskStatusOf(st pb.TaskStatus) store.TaskStatus {
	switch st {
	case pb.TaskStatus_TASK_STATUS_QUEUED, pb.TaskStatus_TASK_STATUS_RUNNING, pb.TaskStatus_TASK_STATUS_SUCCEEDED,
		pb.TaskStatus_TASK_STATUS_FAILED, pb.TaskStatus_TASK_STATUS_CANCELLED:
		return store.TaskStatus(strings.ToLower(strings.TrimPrefix(st.String(), "TASK_STATUS_")))
	}
	return ""
}
