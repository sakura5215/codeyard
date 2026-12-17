package grpcapi

// 本文件在 api 包的数据结构与协议缓冲消息之间转换。两种接口返回的是同一份数据，
// 这里只做格式转换，不做任何判断。

import (
	"encoding/json"
	"time"

	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/sakura5215/codeyard/gen/codeyard/v1"
	"github.com/sakura5215/codeyard/internal/api"
	"github.com/sakura5215/codeyard/internal/events"
	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/store"
)

func timestamp(t time.Time) *timestamppb.Timestamp {
	return timestamppb.New(t)
}

func timestampOpt(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

// structOf 把一段 JSON 对象转换成协议缓冲里的通用结构。内容为空或不是 JSON 对象时返回 nil。
func structOf(raw []byte) *structpb.Struct {
	if len(raw) == 0 {
		return nil
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil || m == nil {
		return nil
	}
	s, err := structpb.NewStruct(m)
	if err != nil {
		return nil
	}
	return s
}

func usageToProto(u store.Usage) *pb.Usage {
	return &pb.Usage{PromptTokens: u.PromptTokens, CompletionTokens: u.CompletionTokens, CachedTokens: u.CachedTokens, ReasoningTokens: u.ReasoningTokens}
}

// 任务状态、结束方式、原因在存储里是文字，在协议里是枚举。不认识的取值保持"未指定"。
var (
	outcomeKinds = map[string]pb.OutcomeKind{
		"completed": pb.OutcomeKind_OUTCOME_KIND_COMPLETED,
		"stopped":   pb.OutcomeKind_OUTCOME_KIND_STOPPED,
		"failed":    pb.OutcomeKind_OUTCOME_KIND_FAILED,
		"cancelled": pb.OutcomeKind_OUTCOME_KIND_CANCELLED,
	}
	outcomeReasons = map[string]pb.OutcomeReason{
		"quota_exhausted": pb.OutcomeReason_OUTCOME_REASON_QUOTA_EXHAUSTED,
		"max_turns":       pb.OutcomeReason_OUTCOME_REASON_MAX_TURNS,
		"timeout":         pb.OutcomeReason_OUTCOME_REASON_TIMEOUT,
		"error":           pb.OutcomeReason_OUTCOME_REASON_ERROR,
	}
	taskStatuses = map[store.TaskStatus]pb.TaskStatus{
		store.StatusQueued:    pb.TaskStatus_TASK_STATUS_QUEUED,
		store.StatusRunning:   pb.TaskStatus_TASK_STATUS_RUNNING,
		store.StatusSucceeded: pb.TaskStatus_TASK_STATUS_SUCCEEDED,
		store.StatusFailed:    pb.TaskStatus_TASK_STATUS_FAILED,
		store.StatusCancelled: pb.TaskStatus_TASK_STATUS_CANCELLED,
	}
	usageKinds = map[store.UsageKind]pb.UsageKind{
		store.UsageModel:      pb.UsageKind_USAGE_KIND_MODEL,
		store.UsageCompaction: pb.UsageKind_USAGE_KIND_COMPACTION,
	}
	messageStatuses = map[store.MessageStatus]pb.MessageStatus{
		store.MessagePending:   pb.MessageStatus_MESSAGE_STATUS_PENDING,
		store.MessageDelivered: pb.MessageStatus_MESSAGE_STATUS_DELIVERED,
	}
)

// taskToProto 转换一个任务。
func taskToProto(t api.TaskView) *pb.Task {
	out := &pb.Task{
		Id: string(t.ID), SessionId: string(t.SessionID), BatchId: string(t.BatchID), IdempotencyKey: t.IdempotencyKey,
		Status: taskStatuses[t.Status], RepoUrl: t.RepoURL, BaseBranch: t.BaseBranch, Instruction: t.Instruction, Model: t.Model,
		Attempts: int32(t.Attempts), CancelRequested: t.CancelRequested, MaxRuntimeSeconds: int32(t.MaxRuntimeSeconds),
		Deliver: t.Deliver, Rsi: t.RSI,
		LastError: t.LastError, Usage: usageToProto(t.Usage),
		CreatedAt: timestamp(t.CreatedAt), StartedAt: timestampOpt(t.StartedAt), FinishedAt: timestampOpt(t.FinishedAt), UpdatedAt: timestamp(t.UpdatedAt),
	}
	if len(t.Result) > 0 {
		// 执行结果是由 worker 写入的 JSON 对象；它里面出现协议不支持的值类型时，结果不带内容，其余字段照常返回。
		if s, err := structpb.NewStruct(map[string]any(t.Result)); err == nil {
			out.Result = s
		}
	}
	if t.Outcome != nil {
		out.Outcome = &pb.Outcome{
			Kind: outcomeKinds[t.Outcome.Kind], Reason: outcomeReasons[t.Outcome.ReasonCode], Message: t.Outcome.Reason, CanContinue: t.Outcome.CanContinue,
		}
	}
	return out
}

func tasksToProto(ts []api.TaskView) []*pb.Task {
	out := make([]*pb.Task, 0, len(ts))
	for _, t := range ts {
		out = append(out, taskToProto(t))
	}
	return out
}

func batchToProto(b api.BatchView) *pb.Batch {
	return &pb.Batch{
		Id: string(b.ID), Instruction: b.Instruction, Model: b.Model, SandboxImage: b.SandboxImage,
		MaxRuntimeSeconds: int32(b.MaxRuntimeSeconds), AllowSubagents: b.AllowSubagents, CreatedAt: timestamp(b.CreatedAt),
		Counts: &pb.StatusCounts{
			Queued: int32(b.Counts.Queued), Running: int32(b.Counts.Running), Succeeded: int32(b.Counts.Succeeded),
			Failed: int32(b.Counts.Failed), Cancelled: int32(b.Counts.Cancelled),
		},
	}
}

func messageToProto(m api.MessageView) *pb.SessionMessage {
	return &pb.SessionMessage{
		Id: string(m.ID), SessionId: string(m.SessionID), Content: m.Content, Status: messageStatuses[m.Status], CreatedAt: timestamp(m.CreatedAt),
	}
}

func usageEntryToProto(e api.UsageEntryView) *pb.UsageEntry {
	return &pb.UsageEntry{
		Id: e.ID, EventId: e.EventID, TaskId: string(e.TaskID), TenantId: string(e.TenantID), Turn: int32(e.Turn), Kind: usageKinds[e.Kind],
		Agent: e.Agent, Model: e.Model, Usage: usageToProto(e.Usage), Credits: e.Credits, OccurredAt: timestamp(e.OccurredAt), CreatedAt: timestamp(e.CreatedAt),
	}
}

// transcriptToProto 转换一条对话记录。工具参数是一个 JSON 对象时放在 arguments 里，
// 不是对象时（比如回复被截断）把原始文字放在 arguments_json 里。
func transcriptToProto(m session.Message) *pb.TranscriptMessage {
	out := &pb.TranscriptMessage{
		Seq: m.Seq, At: timestamp(m.At), Role: transcriptRoles[m.Role], Content: m.Content, ToolCallId: m.ToolCallID, Name: m.Name,
		Interrupted: m.Interrupted, Truncated: m.Truncated, Skipped: m.Skipped, Agent: m.Agent,
	}
	for _, call := range m.ToolCalls {
		c := &pb.ToolCall{Id: call.ID, Name: call.Name}
		if s := structOf(call.Args); s != nil {
			c.Arguments = s
		} else if len(call.Args) > 0 {
			c.ArgumentsJson = string(call.Args)
		}
		out.ToolCalls = append(out.ToolCalls, c)
	}
	return out
}

var transcriptRoles = map[string]pb.TranscriptRole{
	"user":         pb.TranscriptRole_TRANSCRIPT_ROLE_USER,
	"assistant":    pb.TranscriptRole_TRANSCRIPT_ROLE_ASSISTANT,
	"tool":         pb.TranscriptRole_TRANSCRIPT_ROLE_TOOL,
	"notice":       pb.TranscriptRole_TRANSCRIPT_ROLE_NOTICE,
	"summary":      pb.TranscriptRole_TRANSCRIPT_ROLE_SUMMARY,
	"agent_task":   pb.TranscriptRole_TRANSCRIPT_ROLE_AGENT_TASK,
	"agent_report": pb.TranscriptRole_TRANSCRIPT_ROLE_AGENT_REPORT,
}

// eventToProto 把数据库里的一条进度事件转换成协议缓冲消息。
//
// 每种事件的内容按它的结构解析；解析不了、或者事件种类是这份协议不认识的（平台升级后新增的种类），
// 原始内容放在 raw_payload 里，种类名照常给出，调用方不会因此丢事件。
func eventToProto(ev store.TaskEvent) *pb.Event {
	out := &pb.Event{TaskId: string(ev.TaskID), Seq: int64(ev.Seq), Type: ev.Type, At: timestamp(ev.At)}
	payload := ev.Payload
	out.Agent, out.AgentName = events.Event{Payload: payload}.AgentOf()
	decode := func(v any) error {
		if len(payload) == 0 {
			return nil
		}
		return json.Unmarshal(payload, v)
	}
	switch events.Type(ev.Type) {
	case events.TypeTurnStarted:
		var p events.TurnStartedPayload
		if err := decode(&p); err == nil {
			out.Payload = &pb.Event_TurnStarted{TurnStarted: &pb.TurnStarted{Turn: int32(p.Turn)}}
		}
	case events.TypeTextDelta:
		var p events.TextDeltaPayload
		if err := decode(&p); err == nil {
			out.Payload = &pb.Event_TextDelta{TextDelta: &pb.TextDelta{Turn: int32(p.Turn), Delta: p.Delta}}
		}
	case events.TypeToolCalled:
		var p events.ToolCalledPayload
		if err := decode(&p); err == nil {
			out.Payload = &pb.Event_ToolCalled{ToolCalled: &pb.ToolCalled{
				Turn: int32(p.Turn), CallId: p.Call, Name: p.Name, Arguments: structOf(p.Args),
			}}
		}
	case events.TypeToolFinished:
		var p events.ToolFinishedPayload
		if err := decode(&p); err == nil {
			out.Payload = &pb.Event_ToolFinished{ToolFinished: &pb.ToolFinished{
				Turn: int32(p.Turn), CallId: p.CallID, Output: p.Output, Truncated: p.Truncated, Error: p.Err, Denied: p.Denied,
				TookSeconds: p.Took.Seconds(),
			}}
		}
	case events.TypeTurnCompleted:
		var p events.TurnCompletedPayload
		if err := decode(&p); err == nil {
			out.Payload = &pb.Event_TurnCompleted{TurnCompleted: &pb.TurnCompleted{Turn: int32(p.Turn)}}
		}
	case events.TypeCompacted:
		var p events.CompactedPayload
		if err := decode(&p); err == nil {
			c := &pb.Compacted{Turn: int32(p.Turn), BeforeTokens: int32(p.BeforeTokens), AfterTokens: int32(p.AfterTokens)}
			if p.Cost != nil {
				c.Cost = &pb.Usage{PromptTokens: p.Cost.PromptTokens, CompletionTokens: p.Cost.CompletionTokens,
					CachedTokens: p.Cost.CachedTokens, ReasoningTokens: p.Cost.ReasoningTokens}
			}
			out.Payload = &pb.Event_Compacted{Compacted: c}
		}
	case events.TypeCreditsCharged:
		var p events.CreditsChargedPayload
		if err := decode(&p); err == nil {
			out.Payload = &pb.Event_CreditsCharged{CreditsCharged: &pb.CreditsCharged{
				Turn: int32(p.Turn), Kind: usageKindOf(p.Kind), Credits: p.Credits, Charged: p.Charged, Available: p.Available,
			}}
		}
	case events.TypeMessageDelivered:
		var p events.MessageDeliveredPayload
		if err := decode(&p); err == nil {
			out.Payload = &pb.Event_UserMessageDelivered{UserMessageDelivered: &pb.UserMessageDelivered{MessageId: p.MessageID, Turn: int32(p.Turn)}}
		}
	case events.TypeRunFinished:
		var p events.RunFinishedPayload
		if err := decode(&p); err == nil {
			out.Payload = &pb.Event_RunFinished{RunFinished: &pb.RunFinished{Turns: int32(p.Turns), Output: p.Output}}
		}
	case events.TypeRunStopped:
		var p events.RunStoppedPayload
		if err := decode(&p); err == nil {
			out.Payload = &pb.Event_RunStopped{RunStopped: &pb.RunStopped{
				Turns: int32(p.Turns), Reason: outcomeReasons[p.ReasonCode], Message: p.Reason, CanContinue: p.CanContinue,
			}}
		}
	case events.TypeRunFailed:
		var p events.RunFailedPayload
		if err := decode(&p); err == nil {
			out.Payload = &pb.Event_RunFailed{RunFailed: &pb.RunFailed{Turns: int32(p.Turns), Error: p.Error, CanContinue: p.CanContinue}}
		}
	case events.TypeRunCancelled:
		var p events.RunCancelledPayload
		if err := decode(&p); err == nil {
			out.Payload = &pb.Event_RunCancelled{RunCancelled: &pb.RunCancelled{Turns: int32(p.Turns), CanContinue: p.CanContinue}}
		}
	case events.TypeAgentReport:
		var p events.AgentReportPayload
		if err := decode(&p); err == nil {
			out.Payload = &pb.Event_AgentReport{AgentReport: &pb.AgentReport{Turn: int32(p.Turn), Agent: p.Agent, AgentName: p.AgentName, Status: p.Status}}
		}
	case events.TypeRunDistilled:
		var p events.RunDistilledPayload
		if err := decode(&p); err == nil {
			out.Payload = &pb.Event_RunDistilled{RunDistilled: &pb.RunDistilled{
				Status: p.Status, Skill: p.Skill, Error: p.Error,
			}}
		}
	case events.TypeRunDelivered:
		var p events.RunDeliveredPayload
		if err := decode(&p); err == nil {
			out.Payload = &pb.Event_RunDelivered{RunDelivered: &pb.RunDelivered{
				Status: p.Status, Branch: p.Branch, Commit: p.Commit, PrUrl: p.PRURL, Error: p.Error,
			}}
		}
	}
	if out.Payload == nil {
		out.Payload = &pb.Event_RawPayload{RawPayload: structOf(payload)}
	}
	return out
}

func usageKindOf(kind string) pb.UsageKind {
	switch store.UsageKind(kind) {
	case store.UsageModel:
		return pb.UsageKind_USAGE_KIND_MODEL
	case store.UsageCompaction:
		return pb.UsageKind_USAGE_KIND_COMPACTION
	}
	return pb.UsageKind_USAGE_KIND_UNSPECIFIED
}
