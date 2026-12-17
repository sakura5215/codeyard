package api

// 本文件是 HTTP 接口里与任务、批次、额度有关的部分：把请求翻译成业务调用，再把结果翻译成 HTTP 回答。
// 业务本身在 service.go。

import (
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"github.com/sakura5215/codeyard/internal/store"
)

// submitRequest 是提交任务的请求体。
type submitRequest struct {
	Batch struct {
		Instruction       string `json:"instruction"`
		Model             string `json:"model"`
		SandboxImage      string `json:"sandbox_image"`
		MaxRuntimeSeconds int    `json:"max_runtime_seconds"`
		// AllowSubagents 为 nil 时表示允许。
		AllowSubagents *bool `json:"allow_subagents"`
	} `json:"batch"`
	Tasks []struct {
		IdempotencyKey string `json:"idempotency_key"`
		RepoURL        string `json:"repo_url"`
		BaseBranch     string `json:"base_branch"`
		Instruction    string `json:"instruction"`
		// Deliver 为 nil 时表示默认交付（成功结束后推送交付分支并创建合并请求）；false 表示只改文件不交付。
		Deliver *bool `json:"deliver"`
		// RSI 为 nil 时表示默认提炼（成功结束后反思总结成技能草稿）；false 表示这次不提炼。
		RSI *bool `json:"rsi"`
	} `json:"tasks"`
}

func (s *Server) submitTasks(c *gin.Context) {
	var req submitRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		respondError(c, ErrBadRequest("请求体不是合法的 JSON"))
		return
	}
	in := SubmitInput{BatchInstruction: req.Batch.Instruction, Model: req.Batch.Model, SandboxImage: req.Batch.SandboxImage, MaxRuntimeSeconds: req.Batch.MaxRuntimeSeconds, AllowSubagents: req.Batch.AllowSubagents}
	for _, t := range req.Tasks {
		in.Tasks = append(in.Tasks, store.TaskInput{IdempotencyKey: t.IdempotencyKey, RepoURL: t.RepoURL, BaseBranch: t.BaseBranch, Instruction: t.Instruction, Deliver: t.Deliver, RSI: t.RSI})
	}
	res, err := s.SubmitTasks(c.Request.Context(), currentTenant(c), in)
	if err != nil {
		respondError(c, err)
		return
	}
	// 第一次受理返回 201；重复请求返回第一次创建的任务，用 200。
	status := http.StatusCreated
	if res.Replayed {
		status = http.StatusOK
	}
	c.JSON(status, res)
}

func (s *Server) listTasks(c *gin.Context) {
	q := c.Request.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	page, err := s.ListTasks(c.Request.Context(), currentTenant(c), TaskQuery{
		PageSize: limit, PageToken: store.ID(q.Get("before")), BatchID: store.ID(q.Get("batch_id")), Status: store.TaskStatus(q.Get("status")),
	})
	if err != nil {
		respondError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"tasks": page.Tasks, "next_before": page.NextPageToken})
}

func (s *Server) getTask(c *gin.Context) {
	t, err := s.GetTask(c.Request.Context(), currentTenant(c), store.ID(c.Param("id")))
	if err != nil {
		respondError(c, err)
		return
	}
	c.JSON(http.StatusOK, t)
}

func (s *Server) cancelTask(c *gin.Context) {
	t, err := s.CancelTask(c.Request.Context(), currentTenant(c), store.ID(c.Param("id")))
	if err != nil {
		respondError(c, err)
		return
	}
	c.JSON(http.StatusOK, t)
}

func (s *Server) taskUsage(c *gin.Context) {
	u, err := s.TaskUsage(c.Request.Context(), currentTenant(c), store.ID(c.Param("id")))
	if err != nil {
		respondError(c, err)
		return
	}
	c.JSON(http.StatusOK, u)
}

func (s *Server) listBatches(c *gin.Context) {
	limit, _ := strconv.Atoi(c.Query("limit"))
	page, err := s.ListBatches(c.Request.Context(), currentTenant(c), BatchQuery{PageSize: limit, PageToken: store.ID(c.Query("before"))})
	if err != nil {
		respondError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"batches": page.Batches, "next_before": page.NextPageToken})
}

func (s *Server) getBatch(c *gin.Context) {
	b, err := s.GetBatch(c.Request.Context(), currentTenant(c), store.ID(c.Param("id")))
	if err != nil {
		respondError(c, err)
		return
	}
	c.JSON(http.StatusOK, b)
}

func (s *Server) account(c *gin.Context) {
	a, err := s.Account(c.Request.Context(), currentTenant(c))
	if err != nil {
		respondError(c, err)
		return
	}
	c.JSON(http.StatusOK, a)
}
