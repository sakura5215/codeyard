package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/sakura5215/codeyard/internal/harness/session"
)

// fileSessionStore 把会话日志写成一个 JSONL 文件（每行一条记录）。
//
// direct 模式不经过平台，也就没有 MySQL：日志留在结果目录的 sessions/ 下，
// 既给 session.Analyze 提供数据，也留档事后查看。写入后立刻刷盘，与数据库实现同样可靠。
type fileSessionStore struct {
	path string
	mu   sync.Mutex
	file *os.File
}

func newFileSessionStore(path string) (*fileSessionStore, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &fileSessionStore{path: path, file: f}, nil
}

// Append 写入一条记录并刷到磁盘后才返回。
func (s *fileSessionStore) Append(_ context.Context, e session.Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, err := json.Marshal(e)
	if err != nil {
		return err
	}
	if _, err := s.file.Write(append(raw, '\n')); err != nil {
		return err
	}
	return s.file.Sync()
}

// Entries 读出文件里的全部记录。
func (s *fileSessionStore) Entries(_ context.Context) ([]session.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.file.Sync(); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(s.path)
	if err != nil {
		return nil, err
	}
	var entries []session.Entry
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var e session.Entry
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			return nil, fmt.Errorf("解析会话日志 %s: %w", s.path, err)
		}
		entries = append(entries, e)
	}
	return entries, nil
}
