package store

// 本文件保存会话日志：一个会话里的全部记录，按序号排列。
//
// 会话日志是断点恢复的唯一依据，所以每条记录写入之后才允许继续往下做（比如去请求模型）。
// 一条记录一次插入，由数据库保证写入后不会丢失，作用等同于原来逐条写文件并刷盘。

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/sakura5215/codeyard/internal/harness/session"
)

// ErrSessionLogTaken 表示要写的这个序号已经被别的记录占用。
// 同一个会话同时只应该有一个执行器在写，出现这种情况说明有另一个执行器还在往这个会话里写
// （比如失联之后又被别的执行器接手的那个）。
var ErrSessionLogTaken = errors.New("store: 会话日志的这个序号已经被占用")

// Log 返回一个会话的日志存储。sessionID 是会话里第一个任务的标识。
func (s *Store) Log(sessionID string) session.Store {
	return sessionLog{s: s, id: sessionID}
}

// sessionLog 把一个会话的日志存在 session_records 表里，实现 session.Store。
type sessionLog struct {
	s  *Store
	id string
}

// Append 写入一条记录。返回时这条记录已经由数据库可靠地保存。
//
// 撞上已经存在的序号时分两种情况：内容完全相同，说明上一次写入其实已经成功、只是回答没收到，按成功处理；
// 内容不同，说明有别的执行器在写这个会话，返回 ErrSessionLogTaken，调用方应停止运行。
func (l sessionLog) Append(ctx context.Context, e session.Entry) error {
	_, err := l.s.db.ExecContext(ctx,
		`INSERT INTO session_records (session_id, seq, at, kind, agent, payload) VALUES (?, ?, ?, ?, ?, ?)`,
		l.id, e.Seq, e.At, string(e.Kind), e.Agent, []byte(e.Payload))
	if err == nil {
		return nil
	}
	if !errors.Is(translate(err), ErrDuplicate) {
		return fmt.Errorf("store: 写入会话日志: %w", err)
	}
	var kind, agent string
	var payload []byte
	err = l.s.db.QueryRowContext(ctx,
		`SELECT kind, agent, payload FROM session_records WHERE session_id = ? AND seq = ?`, l.id, e.Seq).
		Scan(&kind, &agent, &payload)
	if err != nil {
		return fmt.Errorf("store: 读取已存在的会话日志记录: %w", err)
	}
	if kind == string(e.Kind) && agent == e.Agent && bytes.Equal(payload, e.Payload) {
		return nil
	}
	return fmt.Errorf("%w: 会话 %s 第 %d 条", ErrSessionLogTaken, l.id, e.Seq)
}

// Entries 返回这个会话的全部记录，按序号排列。还没有记录时返回空列表。
func (l sessionLog) Entries(ctx context.Context) ([]session.Entry, error) {
	rows, err := l.s.db.QueryContext(ctx,
		`SELECT seq, at, kind, agent, payload FROM session_records WHERE session_id = ? ORDER BY seq`, l.id)
	if err != nil {
		return nil, fmt.Errorf("store: 读取会话日志: %w", err)
	}
	defer rows.Close()
	var out []session.Entry
	for rows.Next() {
		var e session.Entry
		var kind, agent string
		if err := rows.Scan(&e.Seq, &e.At, &kind, &agent, &e.Payload); err != nil {
			return nil, fmt.Errorf("store: 读取会话日志: %w", err)
		}
		e.Kind, e.Agent = session.Kind(kind), agent
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: 读取会话日志: %w", err)
	}
	return out, nil
}
