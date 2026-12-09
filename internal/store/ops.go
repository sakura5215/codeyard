package store

import (
	"context"
	"time"
)

// 本文件是三个进程共用的查询：找出没人通知的排队任务、账本与账户对不上的租户。
// 它们都只读或按条件更新，多个进程同时执行也不会出错。

// ListStaleQueued 列出排队中、但已经有一段时间没有更新的任务。
//
// 任务写入后要发一条任务通知，worker 收到通知才会来领取。通知发送失败、或者进程在发送之前
// 退出时，任务会一直停在队列里没人处理。定期找出这些任务补发通知，任务就不会丢。
// 刚写入的任务不会被列出来（它的更新时间很新），所以不会和正常的发送撞上。
func (s *Store) ListStaleQueued(ctx context.Context, idleFor time.Duration, limit int) ([]Task, error) {
	limit = normLimit(limit)
	rows, err := s.db.QueryContext(ctx, `SELECT `+taskColumns+` FROM tasks
		WHERE status = 'queued' AND updated_at < ? ORDER BY updated_at LIMIT ?`, s.now().Add(-idleFor), limit)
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

// CreditGap 是一个账本与账户对不上的租户。
type CreditGap struct {
	TenantID      ID
	LedgerCredits int64 // 账本里各笔用量的积分之和
	Used          int64 // 账户里已经扣掉的积分
}

// ListLedgerBelowAccount 列出"账本积分少于账户已用额度"的租户。
//
// 扣减额度由 worker 在每次模型请求之后直接写入账户；账本由计费进程消费用量事件写入。
// 同一笔用量在两处的积分相同，而额度用尽时账户实际扣掉的只会更少，所以正常情况下账本积分
// 不会少于账户已用额度。少了说明有用量事件在消息队列里丢失，账户扣了、账本却没有那一笔。
func (s *Store) ListLedgerBelowAccount(ctx context.Context) ([]CreditGap, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, ledger, used FROM (
		SELECT t.id AS id, COALESCE(l.credits, 0) AS ledger, a.used AS used
		FROM tenants t
		JOIN tenant_accounts a ON a.tenant_id = t.id
		LEFT JOIN (SELECT tenant_id, SUM(credits) AS credits FROM usage_ledger GROUP BY tenant_id) l ON l.tenant_id = t.id
	) x WHERE x.ledger < x.used`)
	if err != nil {
		return nil, translate(err)
	}
	defer rows.Close()
	var out []CreditGap
	for rows.Next() {
		var g CreditGap
		if err := rows.Scan(&g.TenantID, &g.LedgerCredits, &g.Used); err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, translate(rows.Err())
}

// LastEventSeq 返回一个任务已经存下的最大事件序号，没有事件时返回 0。
//
// 任务中断后恢复运行时，事件序号从 1 重新开始编号。存入之前要加上这个数，
// 否则新事件会和旧事件撞号，被当成重复事件丢掉。
func (s *Store) LastEventSeq(ctx context.Context, taskID ID) (int, error) {
	var seq int
	err := translate(s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM task_events WHERE task_id = ?`, taskID).Scan(&seq))
	return seq, err
}

// ActiveTasks 返回全平台还在排队和正在运行的任务数。
//
// 这两个数合起来就是需要执行器处理的任务量：按它决定要几个执行器（每个执行器同时执行固定数量的任务）。
func (s *Store) ActiveTasks(ctx context.Context) (queued, running int, err error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT status, COUNT(*) FROM tasks WHERE status IN (?, ?) GROUP BY status`, StatusQueued, StatusRunning)
	if err != nil {
		return 0, 0, translate(err)
	}
	defer rows.Close()
	for rows.Next() {
		var status TaskStatus
		var n int
		if err := rows.Scan(&status, &n); err != nil {
			return 0, 0, translate(err)
		}
		switch status {
		case StatusQueued:
			queued = n
		case StatusRunning:
			running = n
		}
	}
	return queued, running, translate(rows.Err())
}
