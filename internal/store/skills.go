package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// SkillStatus 是技能的状态。candidate 是反思调用产出的草稿，晋升门（规则门+人审）通过后成为 active；
// active 的技能会被检索注入；archived 是归档（curator 数据保留，不参与注入）；rejected 是晋升门驳回的草稿。
type SkillStatus string

const (
	SkillCandidate SkillStatus = "candidate"
	SkillActive    SkillStatus = "active"
	SkillArchived  SkillStatus = "archived"
	SkillRejected  SkillStatus = "rejected"
)

// Skill 是一条可复用技能：一类任务应该怎么做（程序性记忆），区别于"发生了什么"的会话日志。
type Skill struct {
	ID               ID
	TenantID         ID
	Name             string
	Description      string // 一句话说明，检索索引与模型判断"是否相关"都靠它
	Body             string // Markdown，固定四段：何时使用 / 步骤 / 陷阱 / 验证
	Tags             string // 逗号分隔，参与全文检索
	Status           SkillStatus
	ProvenanceTaskID ID // 来源任务；任何技能都能追溯到它从哪次任务提炼出来
	UseCount         int
	LastUsedAt       *time.Time
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

// SkillInput 是创建技能（candidate）时的输入。
type SkillInput struct {
	TenantID         ID
	Name             string
	Description      string
	Body             string
	Tags             string
	ProvenanceTaskID ID
}

const skillColumns = `id, tenant_id, name, description, body, tags, status, provenance_task_id, use_count, last_used_at, created_at, updated_at`

func scanSkill(sc interface{ Scan(dest ...any) error }) (Skill, error) {
	var s Skill
	var status string
	var lastUsed sql.NullTime
	err := sc.Scan(&s.ID, &s.TenantID, &s.Name, &s.Description, &s.Body, &s.Tags, &status, &s.ProvenanceTaskID,
		&s.UseCount, &lastUsed, &s.CreatedAt, &s.UpdatedAt)
	if err != nil {
		return s, translate(err)
	}
	s.Status = SkillStatus(status)
	if lastUsed.Valid {
		s.LastUsedAt = &lastUsed.Time
	}
	return s, nil
}

// CreateSkill 把反思调用产出的技能草稿存成 candidate。
// 同一租户里名字必须唯一：重名说明已有类似技能，调用方应当走修订而不是新建。
func (s *Store) CreateSkill(ctx context.Context, in SkillInput) (Skill, error) {
	id, err := NewID()
	if err != nil {
		return Skill{}, err
	}
	now := time.Now()
	if _, err := s.db.ExecContext(ctx, `INSERT INTO skills (id, tenant_id, name, description, body, tags, status, provenance_task_id, use_count, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, 'candidate', ?, 0, ?, ?)`,
		id, in.TenantID, in.Name, in.Description, in.Body, in.Tags, in.ProvenanceTaskID, now, now); err != nil {
		if errors.Is(translate(err), ErrDuplicate) {
			return Skill{}, fmt.Errorf("store: 技能名 %q 已存在", in.Name)
		}
		return Skill{}, translate(err)
	}
	return s.GetSkill(ctx, in.TenantID, id)
}

// GetSkill 读取一条技能。
func (s *Store) GetSkill(ctx context.Context, tenantID, id ID) (Skill, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+skillColumns+` FROM skills WHERE tenant_id = ? AND id = ?`, tenantID, id)
	return scanSkill(row)
}

// ListSkills 按状态列出技能；status 为空表示全部。
func (s *Store) ListSkills(ctx context.Context, tenantID ID, status SkillStatus) ([]Skill, error) {
	q := `SELECT ` + skillColumns + ` FROM skills WHERE tenant_id = ?`
	args := []any{tenantID}
	if status != "" {
		q += ` AND status = ?`
		args = append(args, status)
	}
	q += ` ORDER BY created_at DESC`
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, translate(err)
	}
	defer rows.Close()
	var out []Skill
	for rows.Next() {
		sk, err := scanSkill(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, sk)
	}
	return out, rows.Err()
}

// skillTransitions 是技能状态机允许的跳转。
var skillTransitions = map[SkillStatus]map[SkillStatus]bool{
	SkillCandidate: {SkillActive: true, SkillRejected: true},
	SkillActive:    {SkillArchived: true},
	SkillArchived:  {SkillActive: true},
}

// SetSkillStatus 是晋升门：candidate → active（放行）或 → rejected（拒绝）；
// active → archived 下线（archived 还能重新启用）。其余跳转一律拒绝，避免草稿绕过晋升门直接复活。
func (s *Store) SetSkillStatus(ctx context.Context, tenantID, id ID, next SkillStatus) error {
	cur, err := s.GetSkill(ctx, tenantID, id)
	if err != nil {
		return err
	}
	if !skillTransitions[cur.Status][next] {
		return fmt.Errorf("store: 技能状态不允许从 %s 变为 %s", cur.Status, next)
	}
	_, err = s.db.ExecContext(ctx, `UPDATE skills SET status = ?, updated_at = ? WHERE tenant_id = ? AND id = ?`,
		next, time.Now(), tenantID, id)
	return translate(err)
}

// SearchSkills 用全文检索找与 query 相关的 active 技能，按相关度降序取前 limit 条。
// 检索范围是名字、一句话说明、标签和正文；正文命中说明任务与技能做的是同类事情。
func (s *Store) SearchSkills(ctx context.Context, tenantID ID, query string, limit int) ([]Skill, error) {
	query = strings.TrimSpace(query)
	if query == "" || limit <= 0 {
		return nil, nil
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+skillColumns+` FROM skills
		WHERE tenant_id = ? AND status = 'active'
		ORDER BY MATCH(name, description, tags, body) AGAINST(? IN NATURAL LANGUAGE MODE) DESC, use_count DESC
		LIMIT ?`, tenantID, query, limit)
	if err != nil {
		return nil, translate(err)
	}
	defer rows.Close()
	var out []Skill
	for rows.Next() {
		sk, err := scanSkill(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, sk)
	}
	return out, rows.Err()
}

// RecordSkillUse 记一次技能被某任务使用：留痕进 skill_usage，计数和最近使用时间进 skills。
// 两张表分开：留痕逐次不丢（晋升门与评测裁决的归因依据），计数是热数据方便直接读。
func (s *Store) RecordSkillUse(ctx context.Context, tenantID, skillID, taskID ID) error {
	if _, err := s.db.ExecContext(ctx, `INSERT INTO skill_usage (skill_id, task_id, used_at) VALUES (?, ?, ?)`,
		skillID, taskID, time.Now()); err != nil {
		return translate(err)
	}
	_, err := s.db.ExecContext(ctx, `UPDATE skills SET use_count = use_count + 1, last_used_at = ? WHERE id = ?`,
		time.Now(), skillID)
	return translate(err)
}

// SkillUsage 统计一个租户里技能的使用次数，供管理端展示。
func (s *Store) SkillUsage(ctx context.Context, tenantID ID) (map[ID]int, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT skill_id, COUNT(*) FROM skill_usage u
		JOIN skills s ON s.id = u.skill_id WHERE s.tenant_id = ? GROUP BY skill_id`, tenantID)
	if err != nil {
		return nil, translate(err)
	}
	defer rows.Close()
	out := map[ID]int{}
	for rows.Next() {
		var id ID
		var n int
		if err := rows.Scan(&id, &n); err != nil {
			return nil, translate(err)
		}
		out[id] = n
	}
	return out, rows.Err()
}
