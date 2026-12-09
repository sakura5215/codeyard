package api

import (
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/sakura5215/codeyard/internal/store"
)

// 管理接口：开通租户、发放和吊销密钥、调整额度、设置模型单价。
// 全部管理接口都要求请求头 X-Admin-Token 与接入层配置的管理口令一致。

func (s *Server) createTenant(c *gin.Context) {
	var req struct {
		Name       string `json:"name"`
		QuotaLimit int64  `json:"quota_limit"`
	}
	if err := c.ShouldBindJSON(&req); err != nil || req.Name == "" {
		badRequest(c, "请提供租户名 name 和额度上限 quota_limit")
		return
	}
	err := s.st.CreateTenant(c.Request.Context(), store.Tenant{Name: req.Name, QuotaLimit: req.QuotaLimit})
	if err != nil {
		if store.IsDuplicate(err) {
			abort(c, 409, "conflict", "租户名已存在")
			return
		}
		internalError(c, err)
		return
	}
	tenant, err := s.st.GetTenantByName(c.Request.Context(), req.Name)
	if err != nil {
		internalError(c, err)
		return
	}
	// 开通时顺手发一把密钥，调用方拿到就能用。密钥只在这次响应里出现一次。
	key, err := s.st.CreateAPIKey(c.Request.Context(), tenant.ID, "default")
	if err != nil {
		internalError(c, err)
		return
	}
	c.JSON(http.StatusCreated, gin.H{"tenant_id": tenant.ID, "name": tenant.Name, "quota_limit": tenant.QuotaLimit,
		"api_key": gin.H{"id": key.ID, "secret": key.Secret, "prefix": key.Prefix}})
}

func (s *Server) getTenant(c *gin.Context) {
	tenant, err := s.st.GetTenant(c.Request.Context(), store.ID(c.Param("id")))
	if err != nil {
		s.storeError(c, err)
		return
	}
	acc, err := s.st.Account(c.Request.Context(), tenant.ID)
	if err != nil {
		internalError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"id": tenant.ID, "name": tenant.Name, "quota_limit": tenant.QuotaLimit,
		"used": acc.Used, "available": acc.Available, "created_at": tenant.CreatedAt})
}

func (s *Server) setQuota(c *gin.Context) {
	var req struct {
		QuotaLimit int64 `json:"quota_limit"`
	}
	if err := c.ShouldBindJSON(&req); err != nil || req.QuotaLimit < 0 {
		badRequest(c, "请提供不小于 0 的额度上限 quota_limit")
		return
	}
	if err := s.st.SetQuota(c.Request.Context(), store.ID(c.Param("id")), req.QuotaLimit); err != nil {
		if errors.Is(err, store.ErrQuotaBelowUsed) {
			abort(c, http.StatusConflict, "quota_below_used", "额度上限不能低于已经用掉的额度")
			return
		}
		s.storeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"quota_limit": req.QuotaLimit})
}

func (s *Server) createKey(c *gin.Context) {
	var req struct {
		Name string `json:"name"`
	}
	_ = c.ShouldBindJSON(&req)
	tenantID := store.ID(c.Param("id"))
	if _, err := s.st.GetTenant(c.Request.Context(), tenantID); err != nil {
		s.storeError(c, err)
		return
	}
	key, err := s.st.CreateAPIKey(c.Request.Context(), tenantID, req.Name)
	if err != nil {
		internalError(c, err)
		return
	}
	c.JSON(http.StatusCreated, gin.H{"id": key.ID, "secret": key.Secret, "prefix": key.Prefix, "name": key.Name})
}

func (s *Server) listKeys(c *gin.Context) {
	keys, err := s.st.ListAPIKeys(c.Request.Context(), store.ID(c.Param("id")))
	if err != nil {
		internalError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"keys": keys})
}

func (s *Server) revokeKey(c *gin.Context) {
	ok, err := s.st.RevokeAPIKey(c.Request.Context(), store.ID(c.Param("id")), store.ID(c.Param("key")))
	if err != nil {
		internalError(c, err)
		return
	}
	if !ok {
		abort(c, 404, "not_found", "密钥不存在或已经吊销")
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
		badRequest(c, "请提供模型名 model 和三项单价（每百万 token 的积分）")
		return
	}
	if req.PromptPerMillion < 0 || req.CachedPerMillion < 0 || req.CompletionPerMillion < 0 {
		badRequest(c, "单价不能为负")
		return
	}
	p := store.Price{Model: req.Model, PromptPerMillion: req.PromptPerMillion, CachedPerMillion: req.CachedPerMillion, CompletionPerMillion: req.CompletionPerMillion}
	if err := s.st.UpsertPrice(c.Request.Context(), p); err != nil {
		internalError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"model": p.Model, "prompt_per_million": p.PromptPerMillion,
		"cached_per_million": p.CachedPerMillion, "completion_per_million": p.CompletionPerMillion})
}
