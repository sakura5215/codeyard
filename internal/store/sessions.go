package store

// 本文件是会话相关的读写：在已有会话里接一个新的任务，以及查询会话里的任务和最近活动时间。
//
// 一个会话由会话里第一个任务代表：会话的标识就是它的标识，它所在的那一行同时充当会话的锁。

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// ErrSessionBusy 表示会话里还有任务在排队或运行，不能接新任务。
var ErrSessionBusy = errors.New("store: 会话里还有任务没有结束")

// ContinueInstruction 是接着上一次的结果继续、而调用方没有写新要求时使用的任务指令。
const ContinueInstruction = "接着上一次的结果继续。"

// CreateFollowUp 在一个已有会话里接一个新的任务：它和会话里的上一个任务共用对话记录和工作区，
// 模型会在已经做完的部分之后接着做。新任务所属批次的模型、镜像和最长运行时间沿用上一个任务的批次。
//
// 同一会话里的任务必须一个做完再做下一个：两个任务同时改同一个工作区、同时往同一份对话记录里写，数据会乱。
// 所以这里先锁住会话（第一个任务所在的那一行），再确认会话里没有排队中或运行中的任务，然后才写入。
// 两个请求同时要接续时，后来的那个等前者提交之后会看到它刚写入的排队中的任务，被拒绝。
//
// 撞上幂等键时返回 ErrDuplicate，调用方用 GetTaskByKey 取回已存在的任务。
func (s *Store) CreateFollowUp(ctx context.Context, prev Task, in TaskInput) (Batch, Task, error) {
	prevBatch, err := s.GetBatch(ctx, prev.BatchID)
	if err != nil {
		return Batch{}, Task{}, err
	}
	b, task, err := s.followUp(prev, prevBatch, in)
	if err != nil {
		return Batch{}, Task{}, err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Batch{}, Task{}, err
	}
	defer tx.Rollback()
	if err := s.lockSessionTx(ctx, tx, prev.SessionID); err != nil {
		return Batch{}, Task{}, err
	}
	if busy, err := s.sessionBusyTx(ctx, tx, prev.SessionID); err != nil {
		return Batch{}, Task{}, err
	} else if busy {
		return Batch{}, Task{}, ErrSessionBusy
	}
	if err := s.insertBatchTasksTx(ctx, tx, b, []Task{task}); err != nil {
		return Batch{}, Task{}, err
	}
	if err := tx.Commit(); err != nil {
		return Batch{}, Task{}, err
	}
	return b, task, nil
}

// followUp 构造一个属于会话 prev.SessionID 的新任务：模型、仓库、分支、最长运行时间都沿用上一个任务。
// 它只构造，不写入；调用方在锁住会话之后决定写不写。
func (s *Store) followUp(prev Task, prevBatch Batch, in TaskInput) (Batch, Task, error) {
	if prev.SessionID == "" {
		prev.SessionID = prev.ID
	}
	instruction := in.Instruction
	if instruction == "" {
		instruction = ContinueInstruction
	}
	var b Batch
	var err error
	if b.ID, err = NewID(); err != nil {
		return Batch{}, Task{}, err
	}
	b = Batch{
		ID: b.ID, TenantID: prev.TenantID, Instruction: instruction, Model: prev.Model,
		SandboxImage: prevBatch.SandboxImage, MaxRuntimeSeconds: prev.MaxRuntimeSeconds, AllowSubagents: prevBatch.AllowSubagents, CreatedAt: s.now(),
	}
	var id ID
	if id, err = NewID(); err != nil {
		return Batch{}, Task{}, err
	}
	return b, Task{
		ID: id, SessionID: prev.SessionID, TenantID: prev.TenantID, BatchID: b.ID, IdempotencyKey: in.IdempotencyKey,
		RepoURL: prev.RepoURL, BaseBranch: prev.BaseBranch, Instruction: instruction,
		Status: StatusQueued, MaxRuntimeSeconds: b.MaxRuntimeSeconds, Model: b.Model,
		// 接续任务的交付默认沿用：调用方没给（nil）时按默认开启处理。
		Deliver:   in.Deliver == nil || *in.Deliver,
		CreatedAt: b.CreatedAt, UpdatedAt: b.CreatedAt,
	}, nil
}

// lockSessionTx 锁住会话：同一会话里"决定接不接新任务、消息排不排队"的操作在这里排队，一次只处理一个。
// 判断和写入必须在同一把锁下完成，否则会出现两头都以为对方会处理、结果消息没人处理的情况。
func (s *Store) lockSessionTx(ctx context.Context, tx *sql.Tx, sessionID ID) error {
	var locked ID
	if err := tx.QueryRowContext(ctx, `SELECT id FROM tasks WHERE id = ? FOR UPDATE`, sessionID).Scan(&locked); err != nil {
		return translate(err)
	}
	return nil
}

// sessionBusyTx 判断会话里有没有排队中或运行中的任务。调用方已经锁住会话。
func (s *Store) sessionBusyTx(ctx context.Context, tx *sql.Tx, sessionID ID) (bool, error) {
	var busy int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM tasks WHERE `+sessionColumn+` = ? AND status IN ('queued', 'running')`, sessionID).Scan(&busy); err != nil {
		return false, translate(err)
	}
	return busy > 0, nil
}

// ListSessionTasks 按先后顺序列出一个会话里的全部任务。
func (s *Store) ListSessionTasks(ctx context.Context, sessionID ID) ([]Task, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+taskColumns+` FROM tasks WHERE `+sessionColumn+` = ? ORDER BY id`, sessionID)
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

// SessionLastActive 返回会话最近一次有动静的时间：会话里各个任务的更新时间中最晚的那个。
// 找不到这个会话时返回 ErrNotFound。
//
// 工作区在任务结束后要保留一段时间，供之后的任务接着用；隔了多久没有人再来，就按这个时间判断。
func (s *Store) SessionLastActive(ctx context.Context, sessionID ID) (time.Time, error) {
	var last sql.NullTime
	if err := s.db.QueryRowContext(ctx, `SELECT MAX(updated_at) FROM tasks WHERE `+sessionColumn+` = ?`, sessionID).Scan(&last); err != nil {
		return time.Time{}, translate(err)
	}
	if !last.Valid {
		return time.Time{}, ErrNotFound
	}
	return last.Time, nil
}
