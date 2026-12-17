package api

import (
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/sakura5215/codeyard/internal/store"
)

// SkillView 是技能在 API 里的样子。
type SkillView struct {
	ID               string           `json:"id"`
	Name             string           `json:"name"`
	Description      string           `json:"description"`
	// Body 是技能正文（何时使用/步骤/陷阱/验证四段）。列表里也直接给出：技能数量以几十计，不值得为省这点流量做两层视图。
	Body             string           `json:"body,omitempty"`
	Tags             string           `json:"tags,omitempty"`
	Status           store.SkillStatus `json:"status"`
	ProvenanceTaskID string           `json:"provenance_task_id,omitempty"`
	UseCount         int              `json:"use_count"`
	CreatedAt        time.Time        `json:"created_at"`
	UpdatedAt        time.Time        `json:"updated_at"`
}

func skillView(s store.Skill) SkillView {
	return SkillView{
		ID: string(s.ID), Name: s.Name, Description: s.Description, Body: s.Body, Tags: s.Tags,
		Status: s.Status, ProvenanceTaskID: string(s.ProvenanceTaskID), UseCount: s.UseCount,
		CreatedAt: s.CreatedAt, UpdatedAt: s.UpdatedAt,
	}
}

// listSkills 按状态列出技能；status 缺省时列出全部。
func (s *Server) listSkills(c *gin.Context) {
	var status store.SkillStatus
	if q := c.Query("status"); q != "" {
		status = store.SkillStatus(q)
		switch status {
		case store.SkillCandidate, store.SkillActive, store.SkillArchived, store.SkillRejected:
		default:
			respondError(c, ErrBadRequest("status 只能是 candidate、active、archived 或 rejected"))
			return
		}
	}
	skills, err := s.st.ListSkills(c.Request.Context(), currentTenant(c), status)
	if err != nil {
		respondError(c, err)
		return
	}
	out := make([]SkillView, 0, len(skills))
	for _, sk := range skills {
		out = append(out, skillView(sk))
	}
	c.JSON(http.StatusOK, gin.H{"skills": out})
}

// getSkill 读一条技能。
func (s *Server) getSkill(c *gin.Context) {
	sk, err := s.st.GetSkill(c.Request.Context(), currentTenant(c), store.ID(c.Param("id")))
	if err != nil {
		respondError(c, err)
		return
	}
	c.JSON(http.StatusOK, skillView(sk))
}

// skillAction 是晋升门的人审入口，四个动作对应技能状态机的四条边：
// promote（candidate→active，此后会被检索注入）、reject（驳回草稿）、
// archive（active→archived 下线）、restore（archived→active 重新启用）。
func (s *Server) skillAction(next store.SkillStatus) gin.HandlerFunc {
	return func(c *gin.Context) {
		if err := s.st.SetSkillStatus(c.Request.Context(), currentTenant(c), store.ID(c.Param("id")), next); err != nil {
			respondError(c, err)
			return
		}
		sk, err := s.st.GetSkill(c.Request.Context(), currentTenant(c), store.ID(c.Param("id")))
		if err != nil {
			respondError(c, err)
			return
		}
		c.JSON(http.StatusOK, skillView(sk))
	}
}
