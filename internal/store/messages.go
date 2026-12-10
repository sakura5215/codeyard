package store

// 本文件是会话的消息队列：用户在任务还在进行时发来的消息先放在这里，不丢失。
//
// 用户在会话里发一句话时有两种去向，由"会话里此刻有没有任务在排队或运行"决定：
//   - 没有：这句话就是一个新任务的指令，马上开始运行（和用户在任务结束后说"继续"是同一条路）。
//   - 有：这句话排队。正在运行的任务在下一轮请求模型之前把它加进对话；
//     如果任务先结束了，这句话成为一个新任务的指令。
//
// "判断会话忙不忙"和"写入"必须在同一把会话锁下完成（见 lockSessionTx）。发消息的一方和
// 结束任务的一方都可能把排队的消息变成新任务：先拿到锁的一方处理，后拿到锁的一方看到
// 会话里已经有了排队中的任务，就不再处理。不论谁先谁后，每条消息都恰好被处理一次。

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
)

// MessageStatus 是会话消息的状态。
type MessageStatus string

const (
	// MessagePending 表示消息还没有交给模型。
	MessagePending MessageStatus = "pending"
	// MessageDelivered 表示消息已经交给模型。
	MessageDelivered MessageStatus = "delivered"
)

// MaxPendingMessages 是一个会话里最多能排多少条还没交给模型的消息。
//
// 模型处理一条消息要花时间，用户连续发来很多条时模型来不及看。超过这个数时拒绝新的消息，
// 让用户知道先发的还没被看到，而不是一直收下来、让用户以为都生效了。
const MaxPendingMessages = 32

// ErrInboxFull 表示会话里等待处理的消息已经到了上限。
var ErrInboxFull = errors.New("store: 这个会话里等待处理的消息太多，等模型处理完再发")

// Message 是用户在会话里发来的一条消息。
type Message struct {
	ID              ID
	SessionID       ID
	TenantID        ID
	Content         string
	Status          MessageStatus
	IdempotencyKey  string // 为空表示发送时没有给幂等键
	DeliveredTaskID ID     // 这条消息交给了哪个任务，还没交付时为空
	CreatedAt       time.Time
	DeliveredAt     *time.Time
}

// Sent 是发消息的结果：这句话要么成了新任务的指令，要么在排队。
type Sent struct {
	// Task 不为空表示会话空闲，这句话成了一个新任务的指令。
	Task *Task
	// Message 不为空表示会话忙，这句话在排队。
	Message *Message
}

// SendMessage 是用户在一个会话里发一句话。prev 是会话里的任意一个任务。
//
// 会话空闲时这句话成为新任务的指令（没有写内容时是"接着上一次的结果继续。"）；
// 会话忙时这句话排队，此时它必须有内容：没有内容的"继续"对一个还在运行的任务没有意义，返回 ErrSessionBusy。
// 同一个幂等键重复发送时，返回第一次发送的结果，不重复创建。
func (s *Store) SendMessage(ctx context.Context, prev Task, in TaskInput) (Sent, error) {
	if prev.SessionID == "" {
		prev.SessionID = prev.ID
	}
	prevBatch, err := s.GetBatch(ctx, prev.BatchID)
	if err != nil {
		return Sent{}, err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Sent{}, err
	}
	defer tx.Rollback()
	if err := s.lockSessionTx(ctx, tx, prev.SessionID); err != nil {
		return Sent{}, err
	}
	// 幂等：这个键可能已经变成过一个任务，也可能是一条还在排队的消息。
	if in.IdempotencyKey != "" {
		if sent, found, err := s.sentByKeyTx(ctx, tx, prev.TenantID, in.IdempotencyKey); err != nil || found {
			return sent, err
		}
	}
	busy, err := s.sessionBusyTx(ctx, tx, prev.SessionID)
	if err != nil {
		return Sent{}, err
	}
	if !busy {
		b, task, err := s.followUp(prev, prevBatch, in)
		if err != nil {
			return Sent{}, err
		}
		if err := s.insertBatchTasksTx(ctx, tx, b, []Task{task}); err != nil {
			return Sent{}, err
		}
		if err := tx.Commit(); err != nil {
			return Sent{}, err
		}
		return Sent{Task: &task}, nil
	}
	if in.Instruction == "" {
		return Sent{}, ErrSessionBusy
	}
	var queued int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM session_messages WHERE session_id = ? AND status = 'pending'`, prev.SessionID).Scan(&queued); err != nil {
		return Sent{}, translate(err)
	}
	if queued >= MaxPendingMessages {
		return Sent{}, ErrInboxFull
	}
	msg := Message{
		SessionID: prev.SessionID, TenantID: prev.TenantID, Content: in.Instruction, Status: MessagePending,
		IdempotencyKey: in.IdempotencyKey, CreatedAt: s.now(),
	}
	if msg.ID, err = NewID(); err != nil {
		return Sent{}, err
	}
	var key any
	if msg.IdempotencyKey != "" {
		key = msg.IdempotencyKey
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO session_messages (id, session_id, tenant_id, content, status, idempotency_key, created_at)
		VALUES (?, ?, ?, ?, 'pending', ?, ?)`, msg.ID, msg.SessionID, msg.TenantID, msg.Content, key, msg.CreatedAt); err != nil {
		return Sent{}, translate(err)
	}
	if err := tx.Commit(); err != nil {
		return Sent{}, err
	}
	return Sent{Message: &msg}, nil
}

// sentByKeyTx 按幂等键找出第一次发送的结果：先找任务，再找排队的消息。调用方已经锁住会话。
func (s *Store) sentByKeyTx(ctx context.Context, tx *sql.Tx, tenant ID, key string) (Sent, bool, error) {
	var taskID ID
	err := translate(tx.QueryRowContext(ctx, `SELECT id FROM tasks WHERE tenant_id = ? AND idempotency_key = ?`, tenant, key).Scan(&taskID))
	if err == nil {
		t, err := scanTask(tx.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM tasks WHERE id = ?`, taskID))
		if err != nil {
			return Sent{}, false, err
		}
		return Sent{Task: &t}, true, nil
	}
	if !IsNotFound(err) {
		return Sent{}, false, err
	}
	m, err := scanMessage(tx.QueryRowContext(ctx, `SELECT `+messageColumns+` FROM session_messages WHERE tenant_id = ? AND idempotency_key = ?`, tenant, key))
	if err == nil {
		return Sent{Message: &m}, true, nil
	}
	if !IsNotFound(err) {
		return Sent{}, false, err
	}
	return Sent{}, false, nil
}

// FindSentByKey 按幂等键找出第一次发送的结果：这句话已经变成过一个任务，或者是一条排队的消息。
// 没有找到时 found 为 false。
func (s *Store) FindSentByKey(ctx context.Context, tenant ID, key string) (Sent, bool, error) {
	if t, err := s.GetTaskByKey(ctx, tenant, key); err == nil {
		return Sent{Task: &t}, true, nil
	} else if !IsNotFound(err) {
		return Sent{}, false, err
	}
	m, err := scanMessage(s.db.QueryRowContext(ctx, `SELECT `+messageColumns+` FROM session_messages WHERE tenant_id = ? AND idempotency_key = ?`, tenant, key))
	if err == nil {
		return Sent{Message: &m}, true, nil
	}
	if !IsNotFound(err) {
		return Sent{}, false, err
	}
	return Sent{}, false, nil
}

const messageColumns = `id, session_id, tenant_id, content, status, COALESCE(idempotency_key, ''), delivered_task_id, created_at, delivered_at`

func scanMessage(sc interface{ Scan(dest ...any) error }) (Message, error) {
	var m Message
	err := sc.Scan(&m.ID, &m.SessionID, &m.TenantID, &m.Content, &m.Status, &m.IdempotencyKey, &m.DeliveredTaskID, &m.CreatedAt, &m.DeliveredAt)
	if err != nil {
		return Message{}, translate(err)
	}
	return m, nil
}

// ListPendingMessages 列出一个会话里还没交给模型的消息，按发来的先后排列。
func (s *Store) ListPendingMessages(ctx context.Context, sessionID ID) ([]Message, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+messageColumns+` FROM session_messages
		WHERE session_id = ? AND status = 'pending' ORDER BY id`, sessionID)
	if err != nil {
		return nil, translate(err)
	}
	defer rows.Close()
	var out []Message
	for rows.Next() {
		m, err := scanMessage(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, translate(rows.Err())
}

// GetMessage 按标识读取一条消息，找不到时返回 ErrNotFound。
func (s *Store) GetMessage(ctx context.Context, id ID) (Message, error) {
	m, err := scanMessage(s.db.QueryRowContext(ctx, `SELECT `+messageColumns+` FROM session_messages WHERE id = ?`, id))
	if err != nil {
		return Message{}, translate(err)
	}
	return m, nil
}

// MarkMessagesDelivered 把这些消息记为"已经交给模型"：模型是在任务 taskID 里看到它们的。
// 已经交付过的消息不会被改动。
func (s *Store) MarkMessagesDelivered(ctx context.Context, sessionID, taskID ID, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	args := make([]any, 0, len(ids)+2)
	args = append(args, taskID, s.now(), sessionID)
	for _, id := range ids {
		args = append(args, id)
	}
	q := `UPDATE session_messages SET status = 'delivered', delivered_task_id = ?, delivered_at = ?
		WHERE session_id = ? AND status = 'pending' AND id IN (` + placeholders(len(ids)) + `)`
	if _, err := s.db.ExecContext(ctx, q, args...); err != nil {
		return translate(err)
	}
	return nil
}

// PromotePending 把空闲会话里排队的消息变成任务，返回新建的任务。
//
// 一个会话没有排队或运行中的任务、却有还没交给模型的消息时，最早的那条消息成为一个新任务的指令。
// 出现这种情况是因为任务先结束了（比如它给出了最终回答，或者因为额度不够停下），而消息到得比任务的
// 最后一次读取晚。剩下的消息继续排队，新任务运行时再交给模型。
//
// 结束任务的 worker 在写入任务结果之后调用它；定期修补也调用它，这样 worker 在这两步之间崩溃时，
// 排队的消息最多等一轮修补的时间就会被处理。多个 worker 同时调用不会重复建任务：
// 先建任务的一方让会话变成"忙"，其他调用方看到之后跳过这个会话。
// limit 是一次最多处理多少个会话。
func (s *Store) PromotePending(ctx context.Context, limit int) ([]Task, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT DISTINCT session_id FROM session_messages WHERE status = 'pending' LIMIT ?`, limit)
	if err != nil {
		return nil, translate(err)
	}
	var sessions []ID
	for rows.Next() {
		var id ID
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		sessions = append(sessions, id)
	}
	if err := translate(rows.Err()); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	var out []Task
	for _, sessionID := range sessions {
		task, err := s.promoteOne(ctx, sessionID)
		if err != nil {
			return out, err
		}
		if task != nil {
			out = append(out, *task)
		}
	}
	return out, nil
}

// promoteOne 处理一个会话。没有需要处理的时返回 nil。
func (s *Store) promoteOne(ctx context.Context, sessionID ID) (*Task, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if err := s.lockSessionTx(ctx, tx, sessionID); err != nil {
		if IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if busy, err := s.sessionBusyTx(ctx, tx, sessionID); err != nil {
		return nil, err
	} else if busy {
		return nil, nil
	}
	msg, err := scanMessage(tx.QueryRowContext(ctx, `SELECT `+messageColumns+` FROM session_messages
		WHERE session_id = ? AND status = 'pending' ORDER BY id LIMIT 1 FOR UPDATE`, sessionID))
	if err != nil {
		if IsNotFound(err) {
			return nil, nil
		}
		return nil, translate(err)
	}
	// 新任务的模型、仓库、分支沿用会话里最近的一个任务。
	prev, err := scanTask(tx.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM tasks WHERE `+sessionColumn+` = ? ORDER BY id DESC LIMIT 1`, sessionID))
	if err != nil {
		return nil, translate(err)
	}
	var prevBatch Batch
	if err := tx.QueryRowContext(ctx, `SELECT id, tenant_id, instruction, model, sandbox_image, max_runtime_seconds, allow_subagents, created_at
		FROM batches WHERE id = ?`, prev.BatchID).
		Scan(&prevBatch.ID, &prevBatch.TenantID, &prevBatch.Instruction, &prevBatch.Model, &prevBatch.SandboxImage, &prevBatch.MaxRuntimeSeconds, &prevBatch.AllowSubagents, &prevBatch.CreatedAt); err != nil {
		return nil, translate(err)
	}
	b, task, err := s.followUp(prev, prevBatch, TaskInput{Instruction: msg.Content, IdempotencyKey: msg.IdempotencyKey})
	if err != nil {
		return nil, err
	}
	if err := s.insertBatchTasksTx(ctx, tx, b, []Task{task}); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE session_messages SET status = 'delivered', delivered_task_id = ?, delivered_at = ? WHERE id = ?`,
		task.ID, s.now(), msg.ID); err != nil {
		return nil, translate(err)
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &task, nil
}

// PruneDeliveredMessages 删除早就交付过的消息。它们的内容已经在会话日志里，这里只是队列的记录。
func (s *Store) PruneDeliveredMessages(ctx context.Context, olderThan time.Duration) (int64, error) {
	res, err := s.db.ExecContext(ctx, `DELETE FROM session_messages WHERE status = 'delivered' AND delivered_at < ?`, s.now().Add(-olderThan))
	if err != nil {
		return 0, translate(err)
	}
	return res.RowsAffected()
}

// placeholders 生成 n 个用逗号隔开的占位符。
func placeholders(n int) string {
	return strings.TrimSuffix(strings.Repeat("?,", n), ",")
}
