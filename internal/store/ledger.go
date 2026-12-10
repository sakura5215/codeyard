package store

import (
	"context"
	"fmt"
	"time"
)

// UsageKind 说明一次用量来自哪类请求。
type UsageKind string

const (
	// UsageModel 是模型的一次正常回复。
	UsageModel UsageKind = "model"
	// UsageCompaction 是压缩对话时生成摘要的那次请求。
	UsageCompaction UsageKind = "compaction"
)

// UsageEventID 按任务、类型、子智能体和轮数拼出用量事件的标识。
//
// 一个智能体的某一轮只会产生一次这种类型的用量，所以这个标识是确定的：
// 消息队列把同一个事件投递两次时，账本靠它的唯一索引只写入一次。
// 子智能体的轮数和主智能体各自从 1 数起，所以 agent 不为空时标识里带上它，两边的用量才不会撞在一起。
// agent 为空时标识和没有子智能体时完全一样。
func UsageEventID(taskID ID, kind UsageKind, turn int, agent ...string) string {
	code := "m"
	if kind == UsageCompaction {
		code = "c"
	}
	who := ""
	for _, a := range agent {
		if a != "" {
			who = a + ":"
		}
	}
	return fmt.Sprintf("%s:%s:%s%d", taskID, code, who, turn)
}

// UsageEntry 是用量账本里的一行。
type UsageEntry struct {
	ID       int64
	EventID  string
	TaskID   ID
	TenantID ID
	Turn     int
	Kind     UsageKind
	// Agent 是发出这次请求的子智能体的标识；主智能体的请求为空。
	Agent      string
	Model      string
	Usage      Usage
	Credits    int64
	OccurredAt time.Time
	CreatedAt  time.Time
}

// Price 是一个模型的单价：每百万个 token 折算多少积分。
type Price struct {
	Model                string
	PromptPerMillion     int64
	CachedPerMillion     int64
	CompletionPerMillion int64
}

// Cost 按单价把用量折算成积分，结果向上取整。
//
// 分开计算再求和，而不是先求和再一次计算，是为了让每一笔账都能单独复算：
// 账本里任何一行，拿它的 token 数乘单价都能得到当时记下的积分。
func (p Price) Cost(u Usage) int64 {
	cached := min(max(u.CachedTokens, 0), max(u.PromptTokens, 0))
	uncached := max(u.PromptTokens-cached, 0)
	total := ceilDiv(uncached*p.PromptPerMillion, 1_000_000) +
		ceilDiv(cached*p.CachedPerMillion, 1_000_000) +
		ceilDiv(max(u.CompletionTokens, 0)*p.CompletionPerMillion, 1_000_000)
	return total
}

func ceilDiv(a, b int64) int64 {
	if a <= 0 {
		return 0
	}
	return (a + b - 1) / b
}

// UpsertPrice 写入或更新一个模型的单价。
func (s *Store) UpsertPrice(ctx context.Context, p Price) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO model_prices (model, prompt_per_million, cached_per_million, completion_per_million, updated_at)
		VALUES (?, ?, ?, ?, ?) ON DUPLICATE KEY UPDATE prompt_per_million = VALUES(prompt_per_million),
		cached_per_million = VALUES(cached_per_million), completion_per_million = VALUES(completion_per_million), updated_at = ?`,
		p.Model, p.PromptPerMillion, p.CachedPerMillion, p.CompletionPerMillion, s.now(), s.now())
	return translate(err)
}

// Price 读取一个模型的单价。
func (s *Store) Price(ctx context.Context, model string) (Price, error) {
	var p Price
	p.Model = model
	err := translate(s.db.QueryRowContext(ctx, `SELECT prompt_per_million, cached_per_million, completion_per_million
		FROM model_prices WHERE model = ?`, model).Scan(&p.PromptPerMillion, &p.CachedPerMillion, &p.CompletionPerMillion))
	return p, err
}

// AppendUsage 把一批用量写进账本，返回实际写入的行数。
//
// 事件标识已经存在的行会被跳过，这是账本挡住重复投递的地方。整批在同一个事务里写入。
func (s *Store) AppendUsage(ctx context.Context, entries []UsageEntry) (int64, error) {
	if len(entries) == 0 {
		return 0, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx, `INSERT IGNORE INTO usage_ledger
		(event_id, task_id, tenant_id, turn, kind, agent, model, prompt_tokens, completion_tokens, cached_tokens, reasoning_tokens, credits, occurred_at, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return 0, translate(err)
	}
	defer stmt.Close()
	now := s.now()
	var inserted int64
	for _, e := range entries {
		res, err := stmt.ExecContext(ctx, e.EventID, e.TaskID, e.TenantID, e.Turn, e.Kind, e.Agent, e.Model,
			e.Usage.PromptTokens, e.Usage.CompletionTokens, e.Usage.CachedTokens, e.Usage.ReasoningTokens, e.Credits, e.OccurredAt, now)
		if err != nil {
			return 0, translate(err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return 0, err
		}
		inserted += n
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return inserted, nil
}

// ListUsage 按写入顺序列出一个任务的全部用量明细。
func (s *Store) ListUsage(ctx context.Context, taskID ID) ([]UsageEntry, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, event_id, task_id, tenant_id, turn, kind, agent, model, prompt_tokens, completion_tokens,
		cached_tokens, reasoning_tokens, credits, occurred_at, created_at FROM usage_ledger WHERE task_id = ? ORDER BY id`, taskID)
	if err != nil {
		return nil, translate(err)
	}
	defer rows.Close()
	var out []UsageEntry
	for rows.Next() {
		var e UsageEntry
		if err := rows.Scan(&e.ID, &e.EventID, &e.TaskID, &e.TenantID, &e.Turn, &e.Kind, &e.Agent, &e.Model, &e.Usage.PromptTokens,
			&e.Usage.CompletionTokens, &e.Usage.CachedTokens, &e.Usage.ReasoningTokens, &e.Credits, &e.OccurredAt, &e.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, translate(rows.Err())
}

// SumUsage 汇总一个任务的全部用量和积分，对账时和任务表上的汇总数比较。
func (s *Store) SumUsage(ctx context.Context, taskID ID) (Usage, int64, error) {
	var u Usage
	var credits int64
	err := translate(s.db.QueryRowContext(ctx, `SELECT COALESCE(SUM(prompt_tokens), 0), COALESCE(SUM(completion_tokens), 0),
		COALESCE(SUM(cached_tokens), 0), COALESCE(SUM(reasoning_tokens), 0), COALESCE(SUM(credits), 0)
		FROM usage_ledger WHERE task_id = ?`, taskID).
		Scan(&u.PromptTokens, &u.CompletionTokens, &u.CachedTokens, &u.ReasoningTokens, &credits))
	return u, credits, err
}

// TenantUsageSince 汇总一个租户在某段时间内消费的 token 和积分，用于账单和额度预警。
func (s *Store) TenantUsageSince(ctx context.Context, tenantID ID, since time.Time) (Usage, int64, error) {
	var u Usage
	var credits int64
	err := translate(s.db.QueryRowContext(ctx, `SELECT COALESCE(SUM(prompt_tokens), 0), COALESCE(SUM(completion_tokens), 0),
		COALESCE(SUM(cached_tokens), 0), COALESCE(SUM(reasoning_tokens), 0), COALESCE(SUM(credits), 0)
		FROM usage_ledger WHERE tenant_id = ? AND created_at >= ?`, tenantID, since).
		Scan(&u.PromptTokens, &u.CompletionTokens, &u.CachedTokens, &u.ReasoningTokens, &credits))
	return u, credits, err
}
