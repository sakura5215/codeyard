package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/sakura5215/codeyard/internal/store"
)

// submitRequest 是提交任务的请求体。
//
// 一次请求提交一个批次，批次里的任务共用指令、模型、镜像和最长运行时间。
// 只有一个任务时，也可以把它的字段直接放在 tasks 里。
type submitRequest struct {
	Batch struct {
		// Instruction 是批次共用的指令，任务自己没有写指令时使用它。
		Instruction string `json:"instruction"`
		Model       string `json:"model"`
		// SandboxImage 为空时使用接入层的默认镜像。
		SandboxImage      string `json:"sandbox_image"`
		MaxRuntimeSeconds int    `json:"max_runtime_seconds"`
	} `json:"batch"`
	Tasks []submitTask `json:"tasks"`
}

type submitTask struct {
	// IdempotencyKey 由调用方指定：同一个租户用同一个键提交多次，只会创建一个任务，后几次都返回第一个任务。
	// 可以省略。
	IdempotencyKey string `json:"idempotency_key"`
	// RepoURL 是任务要处理的代码仓库地址，为空时在一个空目录里工作。
	RepoURL     string `json:"repo_url"`
	BaseBranch  string `json:"base_branch"`
	Instruction string `json:"instruction"`
}

func (s *Server) submitTasks(c *gin.Context) {
	tenant := currentTenant(c)
	var req submitRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		badRequest(c, "请求体不是合法的 JSON")
		return
	}
	if len(req.Tasks) == 0 {
		badRequest(c, "至少要提交一个任务")
		return
	}
	if len(req.Tasks) > maxTasksPerBatch {
		badRequest(c, "一个批次最多 "+strconv.Itoa(maxTasksPerBatch)+" 个任务")
		return
	}
	batch := req.Batch
	batch.Instruction = strings.TrimSpace(batch.Instruction)
	if len(batch.Instruction) > maxInstructionBytes {
		badRequest(c, "批次指令过长")
		return
	}
	if batch.Model == "" {
		batch.Model = s.cfg.DefaultModel
	}
	if batch.SandboxImage == "" {
		batch.SandboxImage = s.cfg.DefaultSandboxImage
	}
	if batch.MaxRuntimeSeconds == 0 {
		batch.MaxRuntimeSeconds = s.cfg.DefaultMaxRuntimeSec
	}
	if batch.MaxRuntimeSeconds < 0 || batch.MaxRuntimeSeconds > maxRuntimeCeiling {
		badRequest(c, "max_runtime_seconds 必须在 1 到 86400 之间")
		return
	}
	if batch.Model == "" {
		internalError(c, errors.New("没有配置默认模型，请求里也没有指定模型"))
		return
	}
	inputs := make([]store.TaskInput, 0, len(req.Tasks))
	seen := map[string]bool{}
	for i, t := range req.Tasks {
		if len(t.Instruction) > maxInstructionBytes {
			badRequest(c, "第 "+strconv.Itoa(i+1)+" 个任务的指令过长")
			return
		}
		if len(t.RepoURL) > maxRepoURLBytes {
			badRequest(c, "第 "+strconv.Itoa(i+1)+" 个任务的仓库地址过长")
			return
		}
		if len(t.IdempotencyKey) > maxKeyBytes {
			badRequest(c, "第 "+strconv.Itoa(i+1)+" 个任务的幂等键过长")
			return
		}
		if t.IdempotencyKey != "" {
			if seen[t.IdempotencyKey] {
				badRequest(c, "同一个请求里的幂等键不能重复")
				return
			}
			seen[t.IdempotencyKey] = true
		}
		if strings.TrimSpace(t.Instruction) == "" && strings.TrimSpace(batch.Instruction) == "" {
			badRequest(c, "第 "+strconv.Itoa(i+1)+" 个任务没有指令（任务和批次都没有写）")
			return
		}
		inputs = append(inputs, store.TaskInput{IdempotencyKey: t.IdempotencyKey, RepoURL: t.RepoURL, BaseBranch: t.BaseBranch, Instruction: t.Instruction})
	}

	// 幂等：同一个幂等键已经创建过任务时，直接返回那个任务，不再创建。
	if len(inputs) == 1 && inputs[0].IdempotencyKey != "" {
		existing, err := s.st.GetTaskByKey(c.Request.Context(), tenant, inputs[0].IdempotencyKey)
		if err == nil {
			c.JSON(http.StatusOK, submitResponse{BatchID: existing.BatchID, Tasks: []taskView{taskToView(existing)}})
			return
		}
		if !store.IsNotFound(err) {
			internalError(c, err)
			return
		}
	}

	// 额度用尽的租户不再受理新任务：受理了也发不出第一次模型请求。
	// 这里只拦"可用额度为零"；还剩多少够不够跑完，由 worker 在每次请求模型之前检查。
	ctx := c.Request.Context()
	acc, err := s.st.Account(ctx, tenant)
	if err != nil {
		internalError(c, err)
		return
	}
	if acc.Available <= 0 {
		abort(c, http.StatusPaymentRequired, "insufficient_quota", "额度已用尽，无法提交任务")
		return
	}

	// 1. 写入批次和任务，状态为排队中。此时还没有人知道这些任务。
	b, tasks, err := s.st.CreateBatchWithTasks(ctx, store.Batch{
		TenantID: tenant, Instruction: batch.Instruction, Model: batch.Model,
		SandboxImage: batch.SandboxImage, MaxRuntimeSeconds: batch.MaxRuntimeSeconds,
	}, inputs)
	if err != nil {
		if store.IsDuplicate(err) {
			// 同一个幂等键的两个请求同时到达，另一个已经创建成功：返回它创建的任务。
			if len(inputs) == 1 && inputs[0].IdempotencyKey != "" {
				if existing, gerr := s.st.GetTaskByKey(ctx, tenant, inputs[0].IdempotencyKey); gerr == nil {
					c.JSON(http.StatusOK, submitResponse{BatchID: existing.BatchID, Tasks: []taskView{taskToView(existing)}})
					return
				}
			}
			abort(c, 409, "conflict", "幂等键已被使用")
			return
		}
		internalError(c, err)
		return
	}

	// 2. 发任务通知。发送失败不影响受理结果：任务已经在表里，定期修补会补发通知。
	for _, t := range tasks {
		if perr := s.publishTask(ctx, t.ID, tenant); perr != nil {
			s.log.ErrorContext(ctx, "发送任务通知失败，稍后补发", "task", t.ID, "err", perr)
		}
	}
	c.JSON(http.StatusCreated, submitResponse{BatchID: b.ID, Tasks: tasksToViews(tasks)})
}

type submitResponse struct {
	BatchID store.ID   `json:"batch_id"`
	Tasks   []taskView `json:"tasks"`
}

func (s *Server) listTasks(c *gin.Context) {
	q := c.Request.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	status := store.TaskStatus(q.Get("status"))
	if status != "" && !status.Valid() {
		badRequest(c, "status 取值无效")
		return
	}
	tasks, err := s.st.ListTasks(c.Request.Context(), store.TaskFilter{
		TenantID: currentTenant(c), BatchID: store.ID(q.Get("batch_id")), Status: status, Before: store.ID(q.Get("before")), Limit: limit,
	})
	if err != nil {
		internalError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"tasks": tasksToViews(tasks)})
}

func (s *Server) getTask(c *gin.Context) {
	t, ok := s.ownTask(c)
	if !ok {
		return
	}
	c.JSON(http.StatusOK, taskToView(t))
}

func (s *Server) cancelTask(c *gin.Context) {
	t, ok := s.ownTask(c)
	if !ok {
		return
	}
	changed, err := s.st.CancelTask(c.Request.Context(), t.ID)
	if err != nil {
		internalError(c, err)
		return
	}
	if !changed {
		abort(c, 409, "already_finished", "任务已经结束，不能取消")
		return
	}
	t, err = s.st.GetTask(c.Request.Context(), t.ID)
	if err != nil {
		internalError(c, err)
		return
	}
	c.JSON(http.StatusOK, taskToView(t))
}

func (s *Server) taskUsage(c *gin.Context) {
	t, ok := s.ownTask(c)
	if !ok {
		return
	}
	entries, err := s.st.ListUsage(c.Request.Context(), t.ID)
	if err != nil {
		internalError(c, err)
		return
	}
	total, credits, err := s.st.SumUsage(c.Request.Context(), t.ID)
	if err != nil {
		internalError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"entries": entries, "total": total, "credits": credits})
}

func (s *Server) listBatches(c *gin.Context) {
	q := c.Request.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	batches, err := s.st.ListBatches(c.Request.Context(), currentTenant(c), store.ID(q.Get("before")), limit)
	if err != nil {
		internalError(c, err)
		return
	}
	out := make([]gin.H, 0, len(batches))
	for _, b := range batches {
		counts, err := s.st.CountByStatus(c.Request.Context(), b.ID)
		if err != nil {
			internalError(c, err)
			return
		}
		out = append(out, gin.H{"id": b.ID, "instruction": b.Instruction, "model": b.Model, "sandbox_image": b.SandboxImage,
			"max_runtime_seconds": b.MaxRuntimeSeconds, "created_at": b.CreatedAt, "counts": statusCounts(counts)})
	}
	c.JSON(http.StatusOK, gin.H{"batches": out})
}

func (s *Server) getBatch(c *gin.Context) {
	b, err := s.st.GetBatch(c.Request.Context(), store.ID(c.Param("id")))
	if err != nil {
		s.storeError(c, err)
		return
	}
	if b.TenantID != currentTenant(c) {
		abort(c, 404, "not_found", "批次不存在")
		return
	}
	counts, err := s.st.CountByStatus(c.Request.Context(), b.ID)
	if err != nil {
		internalError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"id": b.ID, "instruction": b.Instruction, "model": b.Model, "sandbox_image": b.SandboxImage,
		"max_runtime_seconds": b.MaxRuntimeSeconds, "created_at": b.CreatedAt, "counts": statusCounts(counts)})
}

func (s *Server) account(c *gin.Context) {
	acc, err := s.st.Account(c.Request.Context(), currentTenant(c))
	if err != nil {
		s.storeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"quota_limit": acc.Limit, "used": acc.Used, "available": acc.Available})
}

// ownTask 读取路径里的任务，并确认它属于当前租户。别的租户的任务按"不存在"回答，
// 不透露它是否存在。
func (s *Server) ownTask(c *gin.Context) (store.Task, bool) {
	t, err := s.st.GetTask(c.Request.Context(), store.ID(c.Param("id")))
	if err != nil {
		if store.IsNotFound(err) {
			abort(c, 404, "not_found", "任务不存在")
			return store.Task{}, false
		}
		internalError(c, err)
		return store.Task{}, false
	}
	if t.TenantID != currentTenant(c) {
		abort(c, 404, "not_found", "任务不存在")
		return store.Task{}, false
	}
	return t, true
}

func (s *Server) storeError(c *gin.Context, err error) {
	if store.IsNotFound(err) {
		abort(c, 404, "not_found", "记录不存在")
		return
	}
	internalError(c, err)
}

func statusCounts(counts map[store.TaskStatus]int) gin.H {
	out := gin.H{}
	for _, st := range store.AllStatuses {
		out[string(st)] = counts[st]
	}
	return out
}

// taskView 是任务的对外表示。
type taskView struct {
	ID store.ID `json:"id"`
	// SessionID 是任务所属的会话，查询会话和在会话里继续都用它。
	SessionID         store.ID         `json:"session_id"`
	BatchID           store.ID         `json:"batch_id"`
	IdempotencyKey    string           `json:"idempotency_key,omitempty"`
	Status            store.TaskStatus `json:"status"`
	RepoURL           string           `json:"repo_url"`
	BaseBranch        string           `json:"base_branch,omitempty"`
	Instruction       string           `json:"instruction"`
	Model             string           `json:"model"`
	Attempts          int              `json:"attempts"`
	CancelRequested   bool             `json:"cancel_requested"`
	MaxRuntimeSeconds int              `json:"max_runtime_seconds"`
	Result            jsonMap          `json:"result,omitempty"`
	LastError         string           `json:"last_error,omitempty"`
	Usage             store.Usage      `json:"usage"`
	CreatedAt         time.Time        `json:"created_at"`
	StartedAt         *time.Time       `json:"started_at,omitempty"`
	FinishedAt        *time.Time       `json:"finished_at,omitempty"`
	UpdatedAt         time.Time        `json:"updated_at"`
	// Outcome 说明任务是怎么结束的，任务还没有结束时省略。
	Outcome *outcomeView `json:"outcome,omitempty"`
}

// jsonMap 是任务的执行结果。结果由 worker 写入，结构不固定，这里原样返回。
type jsonMap map[string]any

func taskToView(t store.Task) taskView {
	sessionID := t.SessionID
	if sessionID == "" {
		sessionID = t.ID
	}
	v := taskView{
		ID: t.ID, SessionID: sessionID, BatchID: t.BatchID, IdempotencyKey: t.IdempotencyKey, Status: t.Status, RepoURL: t.RepoURL,
		BaseBranch: t.BaseBranch, Instruction: t.Instruction, Model: t.Model, Attempts: t.Attempts,
		CancelRequested: t.CancelRequested, MaxRuntimeSeconds: t.MaxRuntimeSeconds, LastError: t.LastError,
		Usage: t.Usage, CreatedAt: t.CreatedAt,
		StartedAt: t.StartedAt, FinishedAt: t.FinishedAt, UpdatedAt: t.UpdatedAt,
	}
	if t.Result != "" {
		var m jsonMap
		if err := json.Unmarshal([]byte(t.Result), &m); err == nil {
			v.Result = m
		}
	}
	v.Outcome = outcomeOf(t)
	return v
}

func tasksToViews(tasks []store.Task) []taskView {
	out := make([]taskView, 0, len(tasks))
	for _, t := range tasks {
		out = append(out, taskToView(t))
	}
	return out
}
