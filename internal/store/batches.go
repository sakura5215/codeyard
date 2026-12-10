package store

import (
	"context"
	"time"
)

// Batch 是一次批量提交：批次里的任务共用指令、模型、沙箱镜像和最长运行时间。
//
// 批次不存状态。它的进度每次查询时按任务表统计（见 CountByStatus），这样状态只有任务表一份。
type Batch struct {
	ID                ID
	TenantID          ID
	Instruction       string
	Model             string
	SandboxImage      string
	MaxRuntimeSeconds int
	// AllowSubagents 为 false 时模型不能派出子智能体，任务只由一个智能体完成。
	AllowSubagents bool
	CreatedAt      time.Time
}

// CreateBatch 新建批次。
func (s *Store) CreateBatch(ctx context.Context, b Batch) (Batch, error) {
	if b.ID == "" {
		id, err := NewID()
		if err != nil {
			return b, err
		}
		b.ID = id
	}
	b.CreatedAt = s.now()
	_, err := s.db.ExecContext(ctx, `INSERT INTO batches (id, tenant_id, instruction, model, sandbox_image, max_runtime_seconds, allow_subagents, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, b.ID, b.TenantID, b.Instruction, b.Model, b.SandboxImage, b.MaxRuntimeSeconds, b.AllowSubagents, b.CreatedAt)
	if err != nil {
		return b, translate(err)
	}
	return b, nil
}

// GetBatch 按标识读取批次。
func (s *Store) GetBatch(ctx context.Context, id ID) (Batch, error) {
	var b Batch
	err := translate(s.db.QueryRowContext(ctx, `SELECT id, tenant_id, instruction, model, sandbox_image, max_runtime_seconds, allow_subagents, created_at
		FROM batches WHERE id = ?`, id).
		Scan(&b.ID, &b.TenantID, &b.Instruction, &b.Model, &b.SandboxImage, &b.MaxRuntimeSeconds, &b.AllowSubagents, &b.CreatedAt))
	return b, err
}

// ListBatches 按创建时间从新到旧列出一个租户的批次。before 之前创建的批次，传空表示从最新的开始。
func (s *Store) ListBatches(ctx context.Context, tenantID ID, before ID, limit int) ([]Batch, error) {
	limit = normLimit(limit)
	// 第一次查询时 before 为空，用最大的标识代替，条件 id < 它对任何记录都成立。
	if before == "" {
		before = maxID
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id, tenant_id, instruction, model, sandbox_image, max_runtime_seconds, allow_subagents, created_at
		FROM batches WHERE tenant_id = ? AND id < ? ORDER BY id DESC LIMIT ?`, tenantID, before, limit)
	if err != nil {
		return nil, translate(err)
	}
	defer rows.Close()
	var out []Batch
	for rows.Next() {
		var b Batch
		if err := rows.Scan(&b.ID, &b.TenantID, &b.Instruction, &b.Model, &b.SandboxImage, &b.MaxRuntimeSeconds, &b.AllowSubagents, &b.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, translate(rows.Err())
}

func normLimit(limit int) int {
	if limit <= 0 || limit > 500 {
		return 100
	}
	return limit
}

// maxID 大于任何可能出现的标识：字符表里 Z 的取值最大。
const maxID ID = "ZZZZZZZZZZZZZZZZZZZZZZZZZZ"
