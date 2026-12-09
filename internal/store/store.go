// Package store 是 CodeYard 的数据表读写，底层是 MySQL。
//
// 两条规则：
//   - 状态只有一份。任务状态只在 tasks 表里，批次状态按任务表统计，不单独存。
//   - 事实只追加。用量账本和事件缓存只插入不修改，重复数据靠唯一索引挡住。
//
// 这里直接写 SQL，不使用对象关系映射框架：台账里最关键的操作是带条件的更新
// （抢占任务、扣减额度且不超过上限），这些操作要能逐条对照着 SQL 讲清楚。
package store

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"time"
)

// ErrNotFound 表示要读的那一行不存在。
var ErrNotFound = errors.New("store: 记录不存在")

// ErrDuplicate 表示插入时撞上了唯一索引，比如重复的幂等键。
var ErrDuplicate = errors.New("store: 记录已存在")

//go:embed migrations/*.sql
var migrationsFS embed.FS

// migrateLock 是迁移时使用的数据库命名锁，保证同一时刻只有一个进程在升级表结构。
const migrateLock = "codeyard_migrate"

// Store 封装数据库连接。所有方法都可以并发调用。
type Store struct {
	db  *sql.DB
	now func() time.Time
}

// Open 连接数据库并把表结构升级到最新版本。
//
// dsn 形如 root:password@tcp(127.0.0.1:3306)/codeyard?parseTime=true&charset=utf8mb4&loc=Local
func Open(ctx context.Context, dsn string) (*Store, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("store: 打开数据库: %w", err)
	}
	// 每个进程的连接数不用多：worker 的长任务不占着连接，每次读写只用一瞬间。
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(8)
	db.SetConnMaxLifetime(30 * time.Minute)
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("store: 连接数据库: %w", err)
	}
	s := &Store{db: db, now: time.Now}
	if err := s.migrate(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

// Close 释放连接。
func (s *Store) Close() error { return s.db.Close() }

// Ping 检查数据库是否可用，供健康检查使用。
func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

// migrate 按版本号顺序执行还没执行过的迁移文件。
//
// 三个进程启动时可能同时执行迁移，所以先用数据库的命名锁保证同一时刻只有一个在迁移。
func (s *Store) migrate(ctx context.Context) error {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("store: 取数据库连接: %w", err)
	}
	defer conn.Close()
	// 锁属于这条连接，连接断开时自动释放。最多等 20 秒，超时说明别的进程的迁移出了问题。
	var locked int
	lockCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := conn.QueryRowContext(lockCtx, "SELECT GET_LOCK(?, 20)", migrateLock).Scan(&locked); err != nil {
		return fmt.Errorf("store: 获取迁移锁: %w", err)
	}
	if locked != 1 {
		return errors.New("store: 等待迁移锁超时")
	}
	defer conn.ExecContext(context.Background(), "SELECT RELEASE_LOCK(?)", migrateLock)

	if _, err := conn.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version INT NOT NULL PRIMARY KEY,
		name VARCHAR(128) NOT NULL,
		applied_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
	) ENGINE=InnoDB`); err != nil {
		return fmt.Errorf("store: 创建迁移记录表: %w", err)
	}
	var current int
	if err := conn.QueryRowContext(ctx, "SELECT COALESCE(MAX(version), 0) FROM schema_migrations").Scan(&current); err != nil {
		return fmt.Errorf("store: 读取迁移版本: %w", err)
	}

	files, err := fs.ReadDir(migrationsFS, "migrations")
	if err != nil {
		return fmt.Errorf("store: 读取迁移文件: %w", err)
	}
	type migration struct {
		version int
		name    string
		path    string
	}
	var pending []migration
	for _, f := range files {
		parts := strings.SplitN(f.Name(), "_", 2)
		if len(parts) != 2 || !strings.HasSuffix(parts[1], ".sql") {
			continue
		}
		v, err := strconv.Atoi(parts[0])
		if err != nil || v <= current {
			continue
		}
		pending = append(pending, migration{version: v, name: strings.TrimSuffix(parts[1], ".sql"), path: "migrations/" + f.Name()})
	}
	sort.Slice(pending, func(i, j int) bool { return pending[i].version < pending[j].version })
	if len(pending) == 0 {
		return nil
	}
	for _, m := range pending {
		raw, err := migrationsFS.ReadFile(m.path)
		if err != nil {
			return fmt.Errorf("store: 读取 %s: %w", m.path, err)
		}
		for _, stmt := range splitStatements(string(raw)) {
			if _, err := conn.ExecContext(ctx, stmt); err != nil {
				return fmt.Errorf("store: 执行迁移 %s: %w", m.name, err)
			}
		}
		// MySQL 的建表语句会隐式提交事务，所以这里不包事务：每条建表语句都带 IF NOT EXISTS，
		// 中途失败后重试可以从断点继续。
		if _, err := conn.ExecContext(ctx, "INSERT INTO schema_migrations (version, name) VALUES (?, ?)", m.version, m.name); err != nil {
			return fmt.Errorf("store: 记录迁移 %s: %w", m.name, err)
		}
		slog.InfoContext(ctx, "已执行数据库迁移", "version", m.version, "name", m.name)
	}
	return nil
}

// splitStatements 把迁移文件按分号拆成一条条语句，去掉注释行。
func splitStatements(sqlText string) []string {
	var stmts []string
	var cur []string
	for _, line := range strings.Split(sqlText, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") || trimmed == "" {
			continue
		}
		cur = append(cur, line)
		if strings.HasSuffix(trimmed, ";") {
			stmts = append(stmts, strings.Join(cur, "\n"))
			cur = nil
		}
	}
	if len(cur) > 0 {
		stmts = append(stmts, strings.Join(cur, "\n"))
	}
	return stmts
}
