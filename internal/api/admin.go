package api

import (
	"context"
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/sakura5215/codeyard/internal/store"
)

// 本文件是管理接口：开通租户、发放和吊销密钥、调整额度、设置模型单价。
//
// 前半部分是 HTTP 接口，全部要求请求头 X-Admin-Token 与接入层配置的管理口令一致；
// 后半部分是业务，gRPC 的管理服务也调用它。

func (s *Server) createTenant(c *gin.Context) {
	var req struct {
		Name       string `json:"name"`
		QuotaLimit int64  `json:"quota_limit"`
	}
	if err := c.ShouldBindJSON(&req); err != nil || req.Name == "" {
		respondError(c, ErrBadRequest("请提供租户名 name 和额度上限 quota_limit"))
		return
	}
	created, err := s.CreateTenant(c.Request.Context(), req.Name, req.QuotaLimit)
	if err != nil {
		respondError(c, err)
		return
	}
	c.JSON(http.StatusCreated, created)
}

func (s *Server) getTenant(c *gin.Context) {
	v, err := s.GetTenant(c.Request.Context(), store.ID(c.Param("id")))
	if err != nil {
		respondError(c, err)
		return
	}
	c.JSON(http.StatusOK, v)
}

func (s *Server) setQuota(c *gin.Context) {
	var req struct {
		QuotaLimit int64 `json:"quota_limit"`
	}
	if err := c.ShouldBindJSON(&req); err != nil || req.QuotaLimit < 0 {
		respondError(c, ErrBadRequest("请提供不小于 0 的额度上限 quota_limit"))
		return
	}
	if _, err := s.SetQuota(c.Request.Context(), store.ID(c.Param("id")), req.QuotaLimit); err != nil {
		respondError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"quota_limit": req.QuotaLimit})
}

func (s *Server) createKey(c *gin.Context) {
	var req struct {
		Name string `json:"name"`
	}
	_ = c.ShouldBindJSON(&req)
	key, err := s.CreateKey(c.Request.Context(), store.ID(c.Param("id")), req.Name)
	if err != nil {
		respondError(c, err)
		return
	}
	c.JSON(http.StatusCreated, key)
}

func (s *Server) listKeys(c *gin.Context) {
	keys, err := s.ListKeys(c.Request.Context(), store.ID(c.Param("id")))
	if err != nil {
		respondError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"keys": keys})
}

func (s *Server) revokeKey(c *gin.Context) {
	if err := s.RevokeKey(c.Request.Context(), store.ID(c.Param("id")), store.ID(c.Param("key"))); err != nil {
		respondError(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

func (s *Server) upsertPrice(c *gin.Context) {
	var req struct {
		Model                string `json:"model"`
		PromptPerMillion     int64  `json:"prompt_per_million"`
		CachedPerMillion     int64  `json:"cached_per_million"`
		CompletionPerMillion int64  `json:"completion_per_million"`
	}
	if err := c.ShouldBindJSON(&req); err != nil || req.Model == "" {
		respondError(c, ErrBadRequest("请提供模型名 model 和三项单价（每百万 token 的积分）"))
		return
	}
	if req.PromptPerMillion < 0 || req.CachedPerMillion < 0 || req.CompletionPerMillion < 0 {
		respondError(c, ErrBadRequest("单价不能为负"))
		return
	}
	v, err := s.UpsertPrice(c.Request.Context(), PriceView{Model: req.Model, PromptPerMillion: req.PromptPerMillion, CachedPerMillion: req.CachedPerMillion, CompletionPerMillion: req.CompletionPerMillion})
	if err != nil {
		respondError(c, err)
		return
	}
	c.JSON(http.StatusOK, v)
}

// 以下是管理接口的业务。

// CreateTenant 开通租户，同时开一个额度账户，并顺手发一把密钥。
func (s *Server) CreateTenant(ctx context.Context, name string, quotaLimit int64) (CreatedTenantView, error) {
	if name == "" {
		return CreatedTenantView{}, ErrBadRequest("请提供租户名 name 和额度上限 quota_limit")
	}
	err := s.st.CreateTenant(ctx, store.Tenant{Name: name, QuotaLimit: quotaLimit})
	if err != nil {
		if store.IsDuplicate(err) {
			return CreatedTenantView{}, ErrConflict("租户名已存在")
		}
		return CreatedTenantView{}, InternalError(err)
	}
	tenant, err := s.st.GetTenantByName(ctx, name)
	if err != nil {
		return CreatedTenantView{}, InternalError(err)
	}
	// 开通时顺手发一把密钥，调用方拿到就能用。密钥只在这次回答里出现一次。
	key, err := s.st.CreateAPIKey(ctx, tenant.ID, "default")
	if err != nil {
		return CreatedTenantView{}, InternalError(err)
	}
	return CreatedTenantView{
		TenantID: tenant.ID, Name: tenant.Name, QuotaLimit: tenant.QuotaLimit, CreatedAt: tenant.CreatedAt,
		APIKey: KeyWithSecretView{ID: key.ID, Secret: key.Secret, Prefix: key.Prefix, Name: key.Name},
	}, nil
}

// GetTenant 返回租户和它的额度账户。
func (s *Server) GetTenant(ctx context.Context, tenantID store.ID) (TenantView, error) {
	tenant, err := s.st.GetTenant(ctx, tenantID)
	if err != nil {
		if store.IsNotFound(err) {
			return TenantView{}, ErrNotFound("租户不存在")
		}
		return TenantView{}, InternalError(err)
	}
	acc, err := s.st.Account(ctx, tenant.ID)
	if err != nil {
		return TenantView{}, InternalError(err)
	}
	return TenantView{
		ID: tenant.ID, Name: tenant.Name, QuotaLimit: tenant.QuotaLimit, Used: acc.Used, Available: acc.Available, CreatedAt: tenant.CreatedAt,
	}, nil
}

// SetQuota 调整租户的额度上限。上限不能低于已经用掉的额度。
func (s *Server) SetQuota(ctx context.Context, tenantID store.ID, quotaLimit int64) (int64, error) {
	if quotaLimit < 0 {
		return 0, ErrBadRequest("请提供不小于 0 的额度上限 quota_limit")
	}
	if err := s.st.SetQuota(ctx, tenantID, quotaLimit); err != nil {
		if errors.Is(err, store.ErrQuotaBelowUsed) {
			return 0, ErrQuotaBelowUsed("额度上限不能低于已经用掉的额度")
		}
		if store.IsNotFound(err) {
			return 0, ErrNotFound("租户不存在")
		}
		return 0, InternalError(err)
	}
	// 额度上限变了，让账户的缓存副本失效（R3）。
	s.rc.ForgetAccount(ctx, tenantID)
	return quotaLimit, nil
}

// CreateKey 为租户再发一把密钥。密钥只在这次返回里出现一次，之后无法再查到。
func (s *Server) CreateKey(ctx context.Context, tenantID store.ID, name string) (KeyWithSecretView, error) {
	if _, err := s.st.GetTenant(ctx, tenantID); err != nil {
		if store.IsNotFound(err) {
			return KeyWithSecretView{}, ErrNotFound("租户不存在")
		}
		return KeyWithSecretView{}, InternalError(err)
	}
	key, err := s.st.CreateAPIKey(ctx, tenantID, name)
	if err != nil {
		return KeyWithSecretView{}, InternalError(err)
	}
	return KeyWithSecretView{ID: key.ID, Secret: key.Secret, Prefix: key.Prefix, Name: key.Name}, nil
}

// ListKeys 列出租户的密钥，不包含密钥本身。
func (s *Server) ListKeys(ctx context.Context, tenantID store.ID) ([]KeyView, error) {
	keys, err := s.st.ListAPIKeys(ctx, tenantID)
	if err != nil {
		return nil, InternalError(err)
	}
	out := make([]KeyView, 0, len(keys))
	for _, k := range keys {
		out = append(out, KeyView{
			ID: k.ID, TenantID: k.TenantID, Name: k.Name, Prefix: k.Prefix, Revoked: k.Revoked, CreatedAt: k.CreatedAt, LastUsedAt: k.LastUsedAt,
		})
	}
	return out, nil
}

// RevokeKey 吊销一把密钥。吊销先写数据库，再删 Redis 里的密钥映射（R3）；
// 各进程内的 10 秒缓存到期之后对全平台生效。
func (s *Server) RevokeKey(ctx context.Context, tenantID, keyID store.ID) error {
	hash, ok, err := s.st.RevokeAPIKey(ctx, tenantID, keyID)
	if err != nil {
		return InternalError(err)
	}
	if !ok {
		return ErrNotFound("密钥不存在或已经吊销")
	}
	s.keys.drop(hash)
	s.rc.ForgetKey(ctx, hash)
	return nil
}

// UpsertPrice 设置一个模型的单价：每百万个 token 折算多少积分。已经设置过的会被覆盖。
func (s *Server) UpsertPrice(ctx context.Context, p PriceView) (PriceView, error) {
	if p.Model == "" {
		return PriceView{}, ErrBadRequest("请提供模型名 model 和三项单价（每百万 token 的积分）")
	}
	if p.PromptPerMillion < 0 || p.CachedPerMillion < 0 || p.CompletionPerMillion < 0 {
		return PriceView{}, ErrBadRequest("单价不能为负")
	}
	sp := store.Price{Model: p.Model, PromptPerMillion: p.PromptPerMillion, CachedPerMillion: p.CachedPerMillion, CompletionPerMillion: p.CompletionPerMillion}
	if err := s.st.UpsertPrice(ctx, sp); err != nil {
		return PriceView{}, InternalError(err)
	}
	return priceView(sp), nil
}
