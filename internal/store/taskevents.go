package store

import (
	"context"
	"encoding/json"
	"strconv"
	"time"
)

// TaskEvent 是一个任务的进度事件在数据库里的短期缓存。
//
// 进度事件的主通道是 Kafka。这里再存一份，是因为 Kafka 按分区读取，不适合"把某一个任务
// 从第几号事件开始的几条拿出来"这样的查询；页面断线重连后补发事件时需要的正是这种查询。
// 数据保留一天左右，由 DeleteEventsBefore 定期清理。
type TaskEvent struct {
	TaskID  ID
	Seq     int
	Type    string
	Payload json.RawMessage
	At      time.Time
}

// AppendEvents 写入一批进度事件，返回实际写入的行数。
//
// 任务内的事件序号唯一，所以重复写入的同一序号会被跳过：消息队列重复投递、
// 或者同一个事件被写了两次，都不会在缓存里出现两条。
func (s *Store) AppendEvents(ctx context.Context, evs []TaskEvent) (int64, error) {
	if len(evs) == 0 {
		return 0, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx, `INSERT IGNORE INTO task_events (task_id, seq, type, payload, at) VALUES (?, ?, ?, ?, ?)`)
	if err != nil {
		return 0, translate(err)
	}
	defer stmt.Close()
	var inserted int64
	for _, e := range evs {
		if !json.Valid(e.Payload) {
			return 0, &InvalidPayloadError{TaskID: e.TaskID, Seq: e.Seq}
		}
		res, err := stmt.ExecContext(ctx, e.TaskID, e.Seq, e.Type, e.Payload, e.At)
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

// InvalidPayloadError 表示事件内容不是合法的 JSON。
type InvalidPayloadError struct {
	TaskID ID
	Seq    int
}

func (e *InvalidPayloadError) Error() string {
	return "store: 任务 " + string(e.TaskID) + " 的第 " + strconv.Itoa(e.Seq) + " 号事件不是合法的 JSON"
}

// ReplayEvents 按序号从小到大读出一个任务在 afterSeq 之后的事件，最多 limit 条。
func (s *Store) ReplayEvents(ctx context.Context, taskID ID, afterSeq, limit int) ([]TaskEvent, error) {
	limit = normLimit(limit)
	rows, err := s.db.QueryContext(ctx, `SELECT task_id, seq, type, payload, at FROM task_events
		WHERE task_id = ? AND seq > ? ORDER BY seq LIMIT ?`, taskID, afterSeq, limit)
	if err != nil {
		return nil, translate(err)
	}
	defer rows.Close()
	var out []TaskEvent
	for rows.Next() {
		var e TaskEvent
		if err := rows.Scan(&e.TaskID, &e.Seq, &e.Type, &e.Payload, &e.At); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, translate(rows.Err())
}

// DeleteEventsBefore 删除 before 之前的事件，一次最多删 limit 条，返回删掉的行数。
//
// 限制每次删除的行数，是为了不让一次删除长时间占着表：清理任务反复调用，直到返回 0 为止。
func (s *Store) DeleteEventsBefore(ctx context.Context, before time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = 5000
	}
	res, err := s.db.ExecContext(ctx, `DELETE FROM task_events WHERE at < ? LIMIT ?`, before, limit)
	if err != nil {
		return 0, translate(err)
	}
	return res.RowsAffected()
}
