package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// TaskStatus 是任务的状态。
type TaskStatus string

const (
	// StatusQueued 表示任务已受理，等待 worker 领取。
	StatusQueued TaskStatus = "queued"
	// StatusRunning 表示有 worker 正在执行它。
	StatusRunning TaskStatus = "running"
	// StatusSucceeded 表示任务成功结束。
	StatusSucceeded TaskStatus = "succeeded"
	// StatusFailed 表示任务失败：模型出错、超过轮数上限、超过最长运行时间且重试次数用完等。
	StatusFailed TaskStatus = "failed"
	// StatusCancelled 表示任务被取消。排队中和运行中的任务都可以被取消。
	StatusCancelled TaskStatus = "cancelled"
)

// AllStatuses 列出全部状态。
var AllStatuses = []TaskStatus{StatusQueued, StatusRunning, StatusSucceeded, StatusFailed, StatusCancelled}

// Valid 判断状态取值是否合法。
func (st TaskStatus) Valid() bool {
	switch st {
	case StatusQueued, StatusRunning, StatusSucceeded, StatusFailed, StatusCancelled:
		return true
	}
	return false
}

// Terminal 判断状态是否已经结束：结束之后不会再变化。
func (st TaskStatus) Terminal() bool {
	return st == StatusSucceeded || st == StatusFailed || st == StatusCancelled
}

// Usage 是一组 token 用量。
type Usage struct {
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
	CachedTokens     int64 `json:"cached_tokens"`
	ReasoningTokens  int64 `json:"reasoning_tokens"`
}

// Add 累加另一组用量。
func (u *Usage) Add(other Usage) {
	u.PromptTokens += other.PromptTokens
	u.CompletionTokens += other.CompletionTokens
	u.CachedTokens += other.CachedTokens
	u.ReasoningTokens += other.ReasoningTokens
}

// Task 是一个编码任务。任务表是任务状态的唯一真相源：消息队列里的任务消息只是通知，
// worker 一切以这张表为准。
type Task struct {
	ID ID
	// SessionID 是任务所属的会话：会话里第一个任务的 SessionID 就是它自己的标识。
	// 同一会话里的任务共用一份对话记录和一个工作区。
	SessionID         ID
	TenantID          ID
	BatchID           ID
	IdempotencyKey    string // 为空表示提交时没有给幂等键
	RepoURL           string
	BaseBranch        string
	Instruction       string
	Status            TaskStatus
	WorkerID          string
	CancelRequested   bool
	Attempts          int
	MaxRuntimeSeconds int
	Model             string
	// Deliver 为 true 表示任务成功结束后由平台推送交付分支并创建合并请求。
	Deliver bool
	// RSI 为 true 表示任务成功结束后由独立反思调用把解法提炼成技能（candidate）。
	RSI bool
	Result  string // 结果 JSON 文本
	LastError string
	Usage     Usage
	CreatedAt time.Time
	StartedAt *time.Time
	FinishedAt *time.Time
	UpdatedAt time.Time
}

// TaskInput 是提交任务时由调用方填写的部分，其余字段由批次决定。
type TaskInput struct {
	// IdempotencyKey 由调用方指定，同一个租户内用同一个键提交多次只会创建一个任务。可以为空。
	IdempotencyKey string
	RepoURL        string
	BaseBranch     string
	// Instruction 为空时使用批次的共用指令。
	Instruction string
	// SessionID 为空表示新开一个会话；不为空表示这个任务属于那个会话（接着上一次的结果继续）。
	// 只有 CreateFollowUp 会设置它。
	SessionID ID
	// Deliver 为空表示默认交付（推送交付分支并创建合并请求）；为 false 表示这次只改文件不交付。
	Deliver *bool
	// RSI 为空表示默认提炼（成功后反思总结成技能）；为 false 表示这次不提炼。
	RSI *bool
}

// CreateBatchWithTasks 在同一个事务里新建批次和它的任务，任务状态为排队中。
// 每个任务各自是一个新会话的第一个任务。
//
// 提交时不预扣额度：额度在任务运行过程中按步扣减（见 Charge）。
// 撞上幂等键时返回 ErrDuplicate，调用方用 GetTaskByKey 取回已存在的任务。
func (s *Store) CreateBatchWithTasks(ctx context.Context, b Batch, inputs []TaskInput) (Batch, []Task, error) {
	if len(inputs) == 0 {
		return b, nil, errors.New("store: 批次里至少要有一个任务")
	}
	var err error
	if b.ID == "" {
		if b.ID, err = NewID(); err != nil {
			return b, nil, err
		}
	}
	now := s.now()
	b.CreatedAt = now
	tasks := make([]Task, 0, len(inputs))
	for _, in := range inputs {
		id, err := NewID()
		if err != nil {
			return b, nil, err
		}
		instruction := in.Instruction
		if instruction == "" {
			instruction = b.Instruction
		}
		tasks = append(tasks, Task{
			ID: id, TenantID: b.TenantID, BatchID: b.ID, IdempotencyKey: in.IdempotencyKey,
			RepoURL: in.RepoURL, BaseBranch: in.BaseBranch, Instruction: instruction,
			Status: StatusQueued, MaxRuntimeSeconds: b.MaxRuntimeSeconds, Model: b.Model,
			Deliver: in.Deliver == nil || *in.Deliver,
			RSI:     in.RSI == nil || *in.RSI,
			CreatedAt: now, UpdatedAt: now, SessionID: id,
		})
	}
	if err := s.insertBatchTasks(ctx, b, tasks); err != nil {
		return b, nil, err
	}
	return b, tasks, nil
}

// insertBatchTasks 在一个事务里写入批次和它的全部任务。
func (s *Store) insertBatchTasks(ctx context.Context, b Batch, tasks []Task) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := s.insertBatchTasksTx(ctx, tx, b, tasks); err != nil {
		return err
	}
	return tx.Commit()
}

// insertBatchTasksTx 在给定的事务里写入批次和它的全部任务。
func (s *Store) insertBatchTasksTx(ctx context.Context, tx *sql.Tx, b Batch, tasks []Task) error {
	now := b.CreatedAt
	if _, err := tx.ExecContext(ctx, `INSERT INTO batches (id, tenant_id, instruction, model, sandbox_image, max_runtime_seconds, allow_subagents, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, b.ID, b.TenantID, b.Instruction, b.Model, b.SandboxImage, b.MaxRuntimeSeconds, b.AllowSubagents, now); err != nil {
		return translate(err)
	}
	stmt, err := tx.PrepareContext(ctx, `INSERT INTO tasks (id, tenant_id, batch_id, session_id, idempotency_key, repo_url, base_branch, instruction,
		status, worker_id, cancel_requested, attempts, max_runtime_seconds, model, deliver, rsi, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'queued', '', 0, 0, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return translate(err)
	}
	defer stmt.Close()
	for _, t := range tasks {
		var key any
		if t.IdempotencyKey != "" {
			key = t.IdempotencyKey
		}
		if _, err := stmt.ExecContext(ctx, t.ID, t.TenantID, t.BatchID, t.SessionID, key, t.RepoURL, t.BaseBranch, t.Instruction,
			t.MaxRuntimeSeconds, t.Model, t.Deliver, t.RSI, now, now); err != nil {
			return translate(err)
		}
	}
	return nil
}

// sessionColumn 是读取任务时算出会话标识的表达式：旧数据没有填会话标识时，任务自己就是会话的第一个任务。
const sessionColumn = `COALESCE(NULLIF(session_id, ''), id)`

const taskColumns = `id, ` + sessionColumn + `, tenant_id, batch_id, COALESCE(idempotency_key, ''), repo_url, base_branch, instruction, status, worker_id,
	cancel_requested, attempts, max_runtime_seconds, model, deliver, rsi, COALESCE(result, ''), COALESCE(last_error, ''),
	prompt_tokens, completion_tokens, cached_tokens, reasoning_tokens,
	created_at, started_at, finished_at, updated_at`

// scanTask 把一行结果读成 Task。
func scanTask(sc interface{ Scan(dest ...any) error }) (Task, error) {
	var t Task
	var status string
	var cancel, deliver, rsi int
	var started, finished sql.NullTime
	err := sc.Scan(&t.ID, &t.SessionID, &t.TenantID, &t.BatchID, &t.IdempotencyKey, &t.RepoURL, &t.BaseBranch, &t.Instruction, &status, &t.WorkerID,
		&cancel, &t.Attempts, &t.MaxRuntimeSeconds, &t.Model, &deliver, &rsi, &t.Result, &t.LastError,
		&t.Usage.PromptTokens, &t.Usage.CompletionTokens, &t.Usage.CachedTokens, &t.Usage.ReasoningTokens,
		&t.CreatedAt, &started, &finished, &t.UpdatedAt)
	if err != nil {
		return t, translate(err)
	}
	t.Status = TaskStatus(status)
	t.CancelRequested = cancel != 0
	t.Deliver = deliver != 0
	t.RSI = rsi != 0
	if started.Valid {
		st := started.Time
		t.StartedAt = &st
	}
	if finished.Valid {
		fn := finished.Time
		t.FinishedAt = &fn
	}
	return t, nil
}

// GetTask 按标识读取任务。
func (s *Store) GetTask(ctx context.Context, id ID) (Task, error) {
	t, err := scanTask(s.db.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM tasks WHERE id = ?`, id))
	return t, err
}

// GetTaskByKey 按幂等键读取任务，找不到时返回 ErrNotFound。
func (s *Store) GetTaskByKey(ctx context.Context, tenantID ID, key string) (Task, error) {
	t, err := scanTask(s.db.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM tasks WHERE tenant_id = ? AND idempotency_key = ?`, tenantID, key))
	return t, err
}

// ClaimTask 让一个 worker 领取任务：状态从排队中改为运行中，记下 worker 的标识，领取次数加一。
//
// 整个领取是一条带条件的更新。消息队列把同一条任务消息投递两次时，第二个 worker 的更新
// 不会命中任何一行，返回 false，它就知道这个任务已经有人在做，直接跳过。
func (s *Store) ClaimTask(ctx context.Context, id ID, workerID string) (Task, bool, error) {
	now := s.now()
	res, err := s.db.ExecContext(ctx, `UPDATE tasks SET status = 'running', worker_id = ?, attempts = attempts + 1,
		started_at = COALESCE(started_at, ?), updated_at = ? WHERE id = ? AND status = 'queued'`, workerID, now, now, id)
	if err != nil {
		return Task{}, false, translate(err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return Task{}, false, err
	}
	if n == 0 {
		t, err := s.GetTask(ctx, id)
		return t, false, err
	}
	t, err := s.GetTask(ctx, id)
	return t, true, err
}

// Touch 更新任务的更新时间，表示 worker 还在处理它。
// 卡死检测按更新时间判断：运行中的任务太久没有更新，说明执行它的 worker 已经不在了。
func (s *Store) Touch(ctx context.Context, id ID) error {
	res, err := s.db.ExecContext(ctx, `UPDATE tasks SET updated_at = ? WHERE id = ?`, s.now(), id)
	if err != nil {
		return translate(err)
	}
	return s.requireRow(res)
}

// CancelTask 请求取消任务。
//
// 排队中的任务直接变成已取消；运行中的任务只设置取消标记，由 worker 在下一轮检查时停下。
// 返回 false 表示任务已经结束（成功、失败或已取消），这次没有改动。
func (s *Store) CancelTask(ctx context.Context, id ID) (bool, error) {
	now := s.now()
	// MySQL 的 SET 子句从左到右生效，后面的表达式看到的是前面已经改过的值，
	// 所以先按旧状态算出结束时间，再改状态。
	res, err := s.db.ExecContext(ctx, `UPDATE tasks SET cancel_requested = 1, updated_at = ?,
		finished_at = IF(status = 'queued', ?, finished_at),
		status = IF(status = 'queued', 'cancelled', status)
		WHERE id = ? AND status IN ('queued', 'running')`, now, now, id)
	if err != nil {
		return false, translate(err)
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// FinishParams 是结束任务时要写入的内容。
type FinishParams struct {
	TaskID    ID
	WorkerID  string
	Status    TaskStatus // 只能是成功、失败、已取消
	Result    any        // 结果，会被转成 JSON 存入；为 nil 时不写入结果
	LastError string
	Usage     Usage
}

// FinishTask 写入任务的最终状态。
//
// 只对"由这个 worker 执行、状态是运行中"的任务生效。返回 false 表示任务已经不归这个 worker 管：
// 它可能已经结束，或者因为超时被卡死检测放回了队列、交给别的 worker 重试，
// 这时这个 worker 手里的结果已经过期，不能覆盖任务的当前状态。
func (s *Store) FinishTask(ctx context.Context, p FinishParams) (bool, error) {
	if !p.Status.Terminal() {
		return false, fmt.Errorf("store: 结束任务时状态只能是成功、失败或已取消，实际是 %s", p.Status)
	}
	var result any
	if p.Result != nil {
		raw, err := json.Marshal(p.Result)
		if err != nil {
			return false, fmt.Errorf("store: 序列化任务结果: %w", err)
		}
		result = raw
	}
	now := s.now()
	res, err := s.db.ExecContext(ctx, `UPDATE tasks SET status = ?, result = COALESCE(?, result), last_error = ?, finished_at = ?, updated_at = ?,
		prompt_tokens = ?, completion_tokens = ?, cached_tokens = ?, reasoning_tokens = ?
		WHERE id = ? AND status = 'running' AND worker_id = ?`,
		p.Status, result, p.LastError, now, now, p.Usage.PromptTokens, p.Usage.CompletionTokens, p.Usage.CachedTokens, p.Usage.ReasoningTokens,
		p.TaskID, p.WorkerID)
	if err != nil {
		return false, translate(err)
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// RequeueStuck 找出长时间没有更新的运行中任务并处理。
//
// worker 进程崩溃后，它手里的任务会一直停在运行中。这些任务超过 idleFor 没有更新，就认为
// 执行它的 worker 已经不在了：领取次数还没到 maxAttempts 的放回队列重试，达到上限的标为失败。
// 返回放回队列的任务（调用方要为它们补发任务通知）和标为失败的数量。
func (s *Store) RequeueStuck(ctx context.Context, idleFor time.Duration, maxAttempts int) (requeued []ID, failed int64, err error) {
	cutoff := s.now().Add(-idleFor)
	const reason = "执行它的 worker 失去联系，任务被判定为中断"
	// 先记下要放回队列的任务，再改状态：改完之后就查不出"哪些是刚放回去的"了。
	rows, err := s.db.QueryContext(ctx, `SELECT id FROM tasks WHERE status = 'running' AND updated_at < ? AND attempts < ?`, cutoff, maxAttempts)
	if err != nil {
		return nil, 0, translate(err)
	}
	for rows.Next() {
		var id ID
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, 0, err
		}
		requeued = append(requeued, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, 0, err
	}
	rows.Close()
	res, err := s.db.ExecContext(ctx, `UPDATE tasks SET status = 'queued', worker_id = '', last_error = ?, updated_at = ?
		WHERE status = 'running' AND updated_at < ? AND attempts < ?`, reason, s.now(), cutoff, maxAttempts)
	if err != nil {
		return nil, 0, translate(err)
	}
	if _, err = res.RowsAffected(); err != nil {
		return nil, 0, err
	}
	res, err = s.db.ExecContext(ctx, `UPDATE tasks SET status = 'failed', worker_id = '', last_error = ?, finished_at = ?, updated_at = ?
		WHERE status = 'running' AND updated_at < ?`, reason+"，且重试次数已用完", s.now(), s.now(), cutoff)
	if err != nil {
		return requeued, 0, translate(err)
	}
	failed, err = res.RowsAffected()
	return requeued, failed, err
}

// TaskFilter 是列出任务时的筛选条件，零值表示不限制。
type TaskFilter struct {
	TenantID ID
	BatchID  ID
	Status   TaskStatus
	// Before 只列出标识比它小的任务，用于翻页；为空表示从最新的开始。
	Before ID
	Limit  int
}

// ListTasks 按创建时间从新到旧列出任务。任务标识按时间递增，所以按标识倒序就是按创建时间倒序。
func (s *Store) ListTasks(ctx context.Context, f TaskFilter) ([]Task, error) {
	where := "WHERE 1 = 1"
	var args []any
	if f.TenantID != "" {
		where += " AND tenant_id = ?"
		args = append(args, f.TenantID)
	}
	if f.BatchID != "" {
		where += " AND batch_id = ?"
		args = append(args, f.BatchID)
	}
	if f.Status != "" {
		where += " AND status = ?"
		args = append(args, f.Status)
	}
	before := f.Before
	if before == "" {
		before = maxID
	}
	args = append(args, before, normLimit(f.Limit))
	rows, err := s.db.QueryContext(ctx, `SELECT `+taskColumns+` FROM tasks `+where+` AND id < ? ORDER BY id DESC LIMIT ?`, args...)
	if err != nil {
		return nil, translate(err)
	}
	defer rows.Close()
	var out []Task
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, translate(rows.Err())
}

// CountByStatus 统计一个批次里各种状态的任务数，批次的状态由此得出。
func (s *Store) CountByStatus(ctx context.Context, batchID ID) (map[TaskStatus]int, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT status, COUNT(*) FROM tasks WHERE batch_id = ? GROUP BY status`, batchID)
	if err != nil {
		return nil, translate(err)
	}
	defer rows.Close()
	out := map[TaskStatus]int{}
	for rows.Next() {
		var status TaskStatus
		var n int
		if err := rows.Scan(&status, &n); err != nil {
			return nil, err
		}
		out[status] = n
	}
	return out, translate(rows.Err())
}
