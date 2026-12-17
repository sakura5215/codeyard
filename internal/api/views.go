package api

// 本文件是接入层返回给调用方的数据。它们与传输方式无关：HTTP 接口直接输出为 JSON，
// gRPC 接口再转换成协议缓冲消息。两种接口的字段一一对应，含义相同。

import (
	"encoding/json"
	"time"

	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/store"
)

// TaskView 是任务的对外表示。
type TaskView struct {
	ID store.ID `json:"id"`
	// SessionID 是任务所属的会话，查询会话和在会话里继续都用它。
	SessionID         store.ID         `json:"session_id"`
	BatchID           store.ID         `json:"batch_id"`
	IdempotencyKey    string           `json:"idempotency_key,omitempty"`
	Status            store.TaskStatus `json:"status"`
	RepoURL           string           `json:"repo_url"`
	BaseBranch        string           `json:"base_branch,omitempty"`
	Instruction       string           `json:"instruction"`
	Model             string           `json:"model"`
	// Deliver 为 false 时表示这个任务成功结束后不交付（不推送分支、不创建合并请求）。
	Deliver           bool             `json:"deliver"`
	// RSI 为 false 时表示这个任务成功结束后不提炼技能。
	RSI               bool             `json:"rsi"`
	Attempts          int              `json:"attempts"`
	CancelRequested   bool             `json:"cancel_requested"`
	MaxRuntimeSeconds int              `json:"max_runtime_seconds"`
	// Result 是任务的执行结果，由 worker 写入，结构不固定。
	Result     Object       `json:"result,omitempty"`
	LastError  string       `json:"last_error,omitempty"`
	Usage      store.Usage  `json:"usage"`
	CreatedAt  time.Time    `json:"created_at"`
	StartedAt  *time.Time   `json:"started_at,omitempty"`
	FinishedAt *time.Time   `json:"finished_at,omitempty"`
	UpdatedAt  time.Time    `json:"updated_at"`
	Outcome    *outcomeView `json:"outcome,omitempty"`
}

// Object 是结构不固定的内容。
type Object map[string]any

// decodeObject 把一段 JSON 对象解析成映射。不是对象或解析不了时返回 nil。
func decodeObject(raw string) Object {
	if raw == "" {
		return nil
	}
	var m Object
	if err := json.Unmarshal([]byte(raw), &m); err != nil || m == nil {
		return nil
	}
	return m
}

func taskToView(t store.Task) TaskView {
	sessionID := t.SessionID
	if sessionID == "" {
		sessionID = t.ID
	}
	return TaskView{
		ID: t.ID, SessionID: sessionID, BatchID: t.BatchID, IdempotencyKey: t.IdempotencyKey, Status: t.Status, RepoURL: t.RepoURL,
		BaseBranch: t.BaseBranch, Instruction: t.Instruction, Model: t.Model, Attempts: t.Attempts,
		Deliver: t.Deliver,
		RSI:     t.RSI,
		CancelRequested: t.CancelRequested, MaxRuntimeSeconds: t.MaxRuntimeSeconds, Result: decodeObject(t.Result),
		LastError: t.LastError, Usage: t.Usage, CreatedAt: t.CreatedAt,
		StartedAt: t.StartedAt, FinishedAt: t.FinishedAt, UpdatedAt: t.UpdatedAt, Outcome: outcomeOf(t),
	}
}

func tasksToViews(tasks []store.Task) []TaskView {
	out := make([]TaskView, 0, len(tasks))
	for _, t := range tasks {
		out = append(out, taskToView(t))
	}
	return out
}

// StatusCountsView 是一个批次里各种状态的任务数。批次不单独存状态，每次查询时按任务表统计。
type StatusCountsView struct {
	Queued    int `json:"queued"`
	Running   int `json:"running"`
	Succeeded int `json:"succeeded"`
	Failed    int `json:"failed"`
	Cancelled int `json:"cancelled"`
}

func statusCounts(counts map[store.TaskStatus]int) StatusCountsView {
	return StatusCountsView{
		Queued: counts[store.StatusQueued], Running: counts[store.StatusRunning], Succeeded: counts[store.StatusSucceeded],
		Failed: counts[store.StatusFailed], Cancelled: counts[store.StatusCancelled],
	}
}

// BatchView 是批次的对外表示。
type BatchView struct {
	ID                store.ID `json:"id"`
	Instruction       string   `json:"instruction"`
	Model             string   `json:"model"`
	SandboxImage      string   `json:"sandbox_image"`
	MaxRuntimeSeconds int      `json:"max_runtime_seconds"`
	// AllowSubagents 为 false 时这个批次里的任务只由一个智能体完成，模型不能派出子智能体。
	AllowSubagents bool             `json:"allow_subagents"`
	CreatedAt      time.Time        `json:"created_at"`
	Counts         StatusCountsView `json:"counts"`
}

// AccountView 是租户的额度账户。可用额度 = 额度上限 - 已用。
type AccountView struct {
	QuotaLimit int64 `json:"quota_limit"`
	Used       int64 `json:"used"`
	Available  int64 `json:"available"`
}

func accountView(a store.Account) AccountView {
	return AccountView{QuotaLimit: a.Limit, Used: a.Used, Available: a.Available}
}

// SubmitResult 是提交任务的结果。
type SubmitResult struct {
	BatchID store.ID   `json:"batch_id"`
	Tasks   []TaskView `json:"tasks"`
	// Replayed 为 true 表示这是重复请求（幂等键已经用过），返回的是第一次请求创建的任务。
	Replayed bool `json:"-"`
}

// TaskQuery 是列出任务时的筛选和分页条件。
type TaskQuery struct {
	// PageSize 是最多返回的任务数。不合法时（小于 1 或大于 500）按 100 处理。
	PageSize int
	// PageToken 是上一页回答里的 NextPageToken，为空时从最新的任务开始。
	PageToken store.ID
	// BatchID 不为空时只列出这个批次的任务。
	BatchID store.ID
	// Status 不为空时只列出这种状态的任务。
	Status store.TaskStatus
}

// TaskPage 是一页任务。
type TaskPage struct {
	Tasks []TaskView
	// NextPageToken 不为空时表示还有更早的任务，把它作为下一次请求的 PageToken。
	NextPageToken store.ID
}

// BatchQuery 是列出批次时的分页条件，含义与 TaskQuery 相同。
type BatchQuery struct {
	PageSize  int
	PageToken store.ID
}

// BatchPage 是一页批次。
type BatchPage struct {
	Batches       []BatchView
	NextPageToken store.ID
}

// pageLimit 返回分页时实际使用的条数，与存储层的规则一致。
func pageLimit(n int) int {
	if n <= 0 || n > 500 {
		return 100
	}
	return n
}

// UsageView 是一个任务的用量明细。
type UsageView struct {
	Entries []UsageEntryView `json:"entries"`
	Total   store.Usage      `json:"total"`
	// Credits 是这些用量一共折算的积分。
	Credits int64 `json:"credits"`
}

// UsageEntryView 是一次模型请求的用量。
type UsageEntryView struct {
	ID       int64           `json:"id"`
	EventID  string          `json:"event_id"`
	TaskID   store.ID        `json:"task_id"`
	TenantID store.ID        `json:"tenant_id"`
	Turn     int             `json:"turn"`
	Kind     store.UsageKind `json:"kind"`
	// Agent 是发出这次请求的子智能体的标识；主智能体的请求为空。
	Agent      string      `json:"agent,omitempty"`
	Model      string      `json:"model"`
	Usage      store.Usage `json:"usage"`
	Credits    int64       `json:"credits"`
	OccurredAt time.Time   `json:"occurred_at"`
	CreatedAt  time.Time   `json:"created_at"`
}

// MessageView 是用户在会话里发来的一条消息。
type MessageView struct {
	ID        store.ID            `json:"id"`
	SessionID store.ID            `json:"session_id"`
	Content   string              `json:"content"`
	Status    store.MessageStatus `json:"status"`
	CreatedAt time.Time           `json:"created_at"`
}

// MessageInput 是用户在会话里说的一句话。
type MessageInput struct {
	// Instruction 是用户这次说的话。会话空闲时可以省略，此时任务是"接着上一次的结果继续。"；
	// 会话忙时不能省略。
	Instruction string
	// IdempotencyKey 的含义和提交任务时相同：同一个租户用同一个键请求多次，只会被处理一次。可以省略。
	IdempotencyKey string
}

// SentView 是一句话的去向。
type SentView struct {
	// Task 不为空表示会话空闲，这句话成了一个新任务的指令。
	Task *TaskView
	// Message 不为空表示会话忙，这句话在排队。
	Message *MessageView
	// Replayed 为 true 表示这是重复请求（幂等键已经用过），返回的是第一次请求的结果。
	Replayed bool
}

// SessionView 是一个会话。
type SessionView struct {
	ID store.ID `json:"id"`
	// Tasks 是会话里的全部任务，按先后排列。
	Tasks []TaskView `json:"tasks"`
	// Messages 是到此刻为止的对话记录。平台没有配置对话记录目录时为空。
	Messages []session.Message `json:"messages"`
	// PendingMessages 是还没交给模型的用户消息。
	PendingMessages []MessageView `json:"pending_messages"`
	// CanContinue 表示会话里没有在排队或运行的任务，此时发消息会成为一个新任务。
	CanContinue bool `json:"can_continue"`
}

// TenantView 是租户和它的额度账户。
type TenantView struct {
	ID         store.ID  `json:"id"`
	Name       string    `json:"name"`
	QuotaLimit int64     `json:"quota_limit"`
	Used       int64     `json:"used"`
	Available  int64     `json:"available"`
	CreatedAt  time.Time `json:"created_at"`
}

// CreatedTenantView 是开通租户的结果，带顺手发放的第一把密钥。
type CreatedTenantView struct {
	TenantID   store.ID  `json:"tenant_id"`
	Name       string    `json:"name"`
	QuotaLimit int64     `json:"quota_limit"`
	CreatedAt  time.Time `json:"created_at"`
	// APIKey 是开通时发的密钥。密钥只在这次回答里出现一次，之后无法再查到。
	APIKey KeyWithSecretView `json:"api_key"`
}

// KeyWithSecretView 是新发的一把密钥。
type KeyWithSecretView struct {
	ID     store.ID `json:"id"`
	Secret string   `json:"secret"`
	Prefix string   `json:"prefix"`
	Name   string   `json:"name,omitempty"`
}

// KeyView 是一把密钥的登记信息，不包含密钥本身。
type KeyView struct {
	ID         store.ID   `json:"id"`
	TenantID   store.ID   `json:"tenant_id"`
	Name       string     `json:"name"`
	Prefix     string     `json:"prefix"`
	Revoked    bool       `json:"revoked"`
	CreatedAt  time.Time  `json:"created_at"`
	LastUsedAt *time.Time `json:"last_used_at,omitempty"`
}

// PriceView 是一个模型的单价：每百万个 token 折算多少积分。
type PriceView struct {
	Model                string `json:"model"`
	PromptPerMillion     int64  `json:"prompt_per_million"`
	CachedPerMillion     int64  `json:"cached_per_million"`
	CompletionPerMillion int64  `json:"completion_per_million"`
}

func priceView(p store.Price) PriceView {
	return PriceView{Model: p.Model, PromptPerMillion: p.PromptPerMillion, CachedPerMillion: p.CachedPerMillion, CompletionPerMillion: p.CompletionPerMillion}
}
