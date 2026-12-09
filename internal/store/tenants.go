package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// Tenant 是一个使用方，额度按租户计算。
type Tenant struct {
	ID         ID
	Name       string
	QuotaLimit int64
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// Account 是租户的额度账户。可用额度 = 额度上限 - 已用。
//
// 额度按步扣减：每次模型请求结束后按实际用量扣一次。花费超过剩余额度时只扣到额度上限为止，
// 所以已用额度不会超过上限，可用额度不会是负数。
type Account struct {
	TenantID  ID
	Limit     int64
	Used      int64
	Available int64
	UpdatedAt time.Time
}

// CreateTenant 新建租户，同时开一个额度账户。
func (s *Store) CreateTenant(ctx context.Context, t Tenant) error {
	if t.ID == "" {
		id, err := NewID()
		if err != nil {
			return err
		}
		t.ID = id
	}
	now := s.now()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO tenants (id, name, quota_limit, created_at, updated_at) VALUES (?, ?, ?, ?, ?)`,
		t.ID, t.Name, t.QuotaLimit, now, now)
	if err != nil {
		return translate(err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO tenant_accounts (tenant_id, used, updated_at) VALUES (?, 0, ?)`, t.ID, now); err != nil {
		return translate(err)
	}
	return tx.Commit()
}

// GetTenant 按标识读取租户。
func (s *Store) GetTenant(ctx context.Context, id ID) (Tenant, error) {
	var t Tenant
	err := translate(s.db.QueryRowContext(ctx, `SELECT id, name, quota_limit, created_at, updated_at FROM tenants WHERE id = ?`, id).
		Scan(&t.ID, &t.Name, &t.QuotaLimit, &t.CreatedAt, &t.UpdatedAt))
	return t, err
}

// GetTenantByName 按名称读取租户。
func (s *Store) GetTenantByName(ctx context.Context, name string) (Tenant, error) {
	var t Tenant
	err := translate(s.db.QueryRowContext(ctx, `SELECT id, name, quota_limit, created_at, updated_at FROM tenants WHERE name = ?`, name).
		Scan(&t.ID, &t.Name, &t.QuotaLimit, &t.CreatedAt, &t.UpdatedAt))
	return t, err
}

// SetQuota 修改租户的额度上限。
//
// 新上限不能低于已经用掉的额度，否则可用额度会变成负数。返回 ErrQuotaBelowUsed 表示这种情况。
func (s *Store) SetQuota(ctx context.Context, id ID, limit int64) error {
	now := s.now()
	res, err := s.db.ExecContext(ctx, `UPDATE tenants t JOIN tenant_accounts a ON a.tenant_id = t.id
		SET t.quota_limit = ?, t.updated_at = ?, a.updated_at = ?
		WHERE t.id = ? AND a.used <= ?`, limit, now, now, id, limit)
	if err != nil {
		return translate(err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		// 没有改动：要么租户不存在，要么新上限低于已用额度。
		var used int64
		if err := translate(s.db.QueryRowContext(ctx, `SELECT used FROM tenant_accounts WHERE tenant_id = ?`, id).Scan(&used)); err != nil {
			return err
		}
		if used > limit {
			return ErrQuotaBelowUsed
		}
	}
	return nil
}

// ErrQuotaBelowUsed 表示要把额度上限调到比已用额度还低。
var ErrQuotaBelowUsed = errors.New("store: 额度上限不能低于已经用掉的额度")

// Account 读取租户的额度账户。
func (s *Store) Account(ctx context.Context, tenantID ID) (Account, error) {
	var a Account
	a.TenantID = tenantID
	err := translate(s.db.QueryRowContext(ctx, `SELECT t.quota_limit, a.used, a.updated_at
		FROM tenant_accounts a JOIN tenants t ON t.id = a.tenant_id WHERE a.tenant_id = ?`, tenantID).
		Scan(&a.Limit, &a.Used, &a.UpdatedAt))
	a.Available = a.Limit - a.Used
	return a, err
}

// Charge 按一次模型请求的实际花费扣减额度，返回扣减后的账户和实际扣掉的积分。
//
// 已用额度最多涨到额度上限：花费超过剩余额度时只扣到上限为止，多出的部分不再扣，
// 所以返回的账户里可用额度不会是负数，实际扣掉的积分可能比花费少。
// 扣减在一个事务里完成，先锁住账户行再计算：同一租户的多个任务同时扣减时，
// 后到的那个看到的是前一个扣减之后的余额。
func (s *Store) Charge(ctx context.Context, tenantID ID, credits int64) (after Account, charged int64, err error) {
	if credits <= 0 {
		after, err = s.Account(ctx, tenantID)
		return after, 0, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Account{}, 0, err
	}
	defer tx.Rollback()
	var used, limit int64
	if err := tx.QueryRowContext(ctx, `SELECT t.quota_limit FROM tenants t WHERE t.id = ?`, tenantID).Scan(&limit); err != nil {
		return Account{}, 0, translate(err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT used FROM tenant_accounts WHERE tenant_id = ? FOR UPDATE`, tenantID).Scan(&used); err != nil {
		return Account{}, 0, translate(err)
	}
	target := min(used+credits, limit)
	if target != used {
		if _, err := tx.ExecContext(ctx, `UPDATE tenant_accounts SET used = ?, updated_at = ? WHERE tenant_id = ?`, target, s.now(), tenantID); err != nil {
			return Account{}, 0, translate(err)
		}
	}
	if err := tx.Commit(); err != nil {
		return Account{}, 0, err
	}
	return Account{TenantID: tenantID, Limit: limit, Used: target, Available: limit - target}, target - used, nil
}

// requireRow 把"没有更新到任何一行"转成 ErrNotFound。
func (s *Store) requireRow(res sql.Result) error {
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// IsNotFound 判断错误是不是"记录不存在"。
func IsNotFound(err error) bool { return errors.Is(err, ErrNotFound) }

// IsDuplicate 判断错误是不是"记录已存在"。
func IsDuplicate(err error) bool { return errors.Is(err, ErrDuplicate) }
