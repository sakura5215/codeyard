package session

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
)

// MemStore 把会话日志保存在内存里，进程退出后不保留。用于测试和演示，
// 平台运行时用的是数据库里的实现（store.SessionLog）。
type MemStore struct {
	mu   sync.Mutex
	logs map[string][]Entry
}

// NewMemStore 创建一个空的内存存储，可以保存多个会话的日志。
func NewMemStore() *MemStore {
	return &MemStore{logs: map[string][]Entry{}}
}

// Log 返回其中一个会话的日志存储。
func (m *MemStore) Log(sessionID string) Store {
	return memSession{m: m, id: sessionID}
}

type memSession struct {
	m  *MemStore
	id string
}

func (s memSession) Append(ctx context.Context, e Entry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	log := s.m.logs[s.id]
	if len(log) > 0 && log[len(log)-1].Seq >= e.Seq {
		return fmt.Errorf("会话 %s 的第 %d 条记录已经存在", s.id, e.Seq)
	}
	// 留一份副本：调用方之后修改 Entry 里的内容不影响已经保存的记录。
	e.Payload = append(json.RawMessage(nil), e.Payload...)
	s.m.logs[s.id] = append(log, e)
	return nil
}

func (s memSession) Entries(ctx context.Context) ([]Entry, error) {
	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	return append([]Entry(nil), s.m.logs[s.id]...), nil
}

// NewMemLog 在一个新的内存存储里打开一个会话的日志。
func NewMemLog(sessionID string) *Log {
	l, err := Open(context.Background(), NewMemStore().Log(sessionID))
	if err != nil {
		panic(err) // 内存存储不会读失败
	}
	return l
}
