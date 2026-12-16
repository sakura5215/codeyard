package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"time"
)

// APIKey 是接入层的一把调用凭据。调用方在请求头里带上密钥，网关据此确定租户。
type APIKey struct {
	ID         ID
	TenantID   ID
	Name       string
	Prefix     string
	Revoked    bool
	CreatedAt  time.Time
	LastUsedAt *time.Time
}

// APIKeySecret 是创建密钥时返回的内容。Secret 只在创建时返回这一次，之后无法再查到。
type APIKeySecret struct {
	APIKey
	Secret string
}

// ErrBadKey 表示密钥不存在或已吊销。两种情况给同一个错误，不透露密钥是否存在。
var ErrBadKey = fmt.Errorf("store: 密钥无效")

// hashKey 计算密钥的哈希值。
func hashKey(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])
}

// CreateAPIKey 为租户生成一把新密钥。
func (s *Store) CreateAPIKey(ctx context.Context, tenantID ID, name string) (APIKeySecret, error) {
	var out APIKeySecret
	id, err := NewID()
	if err != nil {
		return out, err
	}
	raw := make([]byte, 24)
	if _, err := rand.Read(raw); err != nil {
		return out, fmt.Errorf("store: 生成密钥: %w", err)
	}
	secret := "cy_" + base64.RawURLEncoding.EncodeToString(raw)
	now := s.now()
	out = APIKeySecret{Secret: secret, APIKey: APIKey{
		ID: id, TenantID: tenantID, Name: name, Prefix: secret[:10], CreatedAt: now,
	}}
	_, err = s.db.ExecContext(ctx, `INSERT INTO api_keys (id, tenant_id, name, key_hash, prefix, revoked, created_at)
		VALUES (?, ?, ?, ?, ?, 0, ?)`, id, tenantID, name, hashKey(secret), out.Prefix, now)
	if err != nil {
		return APIKeySecret{}, translate(err)
	}
	return out, nil
}

// TenantForKey 按密钥找到租户。密钥不存在或已吊销时返回 ErrBadKey。
func (s *Store) TenantForKey(ctx context.Context, secret string) (ID, error) {
	var tenantID ID
	var revoked int
	err := translate(s.db.QueryRowContext(ctx, `SELECT tenant_id, revoked FROM api_keys WHERE key_hash = ?`, hashKey(secret)).
		Scan(&tenantID, &revoked))
	if err != nil {
		if IsNotFound(err) {
			return "", ErrBadKey
		}
		return "", err
	}
	if revoked != 0 {
		return "", ErrBadKey
	}
	return tenantID, nil
}

// TouchAPIKey 更新密钥的最近使用时间。失败不影响请求。
func (s *Store) TouchAPIKey(ctx context.Context, secret string) {
	_, _ = s.db.ExecContext(ctx, `UPDATE api_keys SET last_used_at = ? WHERE key_hash = ?`, s.now(), hashKey(secret))
}

// ListAPIKeys 列出租户的全部密钥，不含密钥本身。
func (s *Store) ListAPIKeys(ctx context.Context, tenantID ID) ([]APIKey, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, tenant_id, name, prefix, revoked, created_at, last_used_at
		FROM api_keys WHERE tenant_id = ? ORDER BY created_at, id`, tenantID)
	if err != nil {
		return nil, translate(err)
	}
	defer rows.Close()
	var out []APIKey
	for rows.Next() {
		var k APIKey
		var revoked int
		var last sql.NullTime
		if err := rows.Scan(&k.ID, &k.TenantID, &k.Name, &k.Prefix, &revoked, &k.CreatedAt, &last); err != nil {
			return nil, err
		}
		k.Revoked = revoked != 0
		if last.Valid {
			t := last.Time
			k.LastUsedAt = &t
		}
		out = append(out, k)
	}
	return out, translate(rows.Err())
}

// RevokeAPIKey 吊销一把密钥，并返回它的哈希（调用方用它清除缓存条目）。
// 返回 false 表示密钥不存在、已吊销或不属于这个租户。
func (s *Store) RevokeAPIKey(ctx context.Context, tenantID, keyID ID) (string, bool, error) {
	var hash string
	if err := translate(s.db.QueryRowContext(ctx, `SELECT key_hash FROM api_keys WHERE id = ? AND tenant_id = ? AND revoked = 0`, keyID, tenantID).
		Scan(&hash)); err != nil {
		if IsNotFound(err) {
			return "", false, nil
		}
		return "", false, err
	}
	res, err := s.db.ExecContext(ctx, `UPDATE api_keys SET revoked = 1 WHERE id = ? AND tenant_id = ?`, keyID, tenantID)
	if err != nil {
		return "", false, translate(err)
	}
	n, err := res.RowsAffected()
	return hash, n == 1, err
}
