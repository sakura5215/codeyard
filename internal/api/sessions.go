package api

// 本文件是 HTTP 接口里与"在会话里发消息"和"查询会话"有关的部分。业务本身在 service.go。

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/sakura5215/codeyard/internal/store"
)

// continueRequest 是在会话里发消息的请求体。
type continueRequest struct {
	// Instruction 是用户这次说的话。会话空闲时可以省略，此时任务是"接着上一次的结果继续。"；
	// 会话忙时不能省略：没有内容的"继续"对一个还在运行的任务没有意义。
	Instruction string `json:"instruction"`
	// IdempotencyKey 的含义和提交任务时相同：同一个租户用同一个键请求多次，只会被处理一次。
	IdempotencyKey string `json:"idempotency_key"`
}

// continueTask 在一个已有的会话里接用户的一句话。路径里的任务是会话里的任意一个任务。
//
// 返回值分三种：
//   - 201：会话空闲，这句话成了一个新任务的指令；
//   - 202：会话忙，这句话在排队，等正在运行的任务读取；
//   - 200：重复请求（同一个幂等键），返回第一次请求的结果。
func (s *Server) continueTask(c *gin.Context) {
	var req continueRequest
	if c.Request.ContentLength != 0 {
		if err := c.ShouldBindJSON(&req); err != nil {
			respondError(c, ErrBadRequest("请求体不是合法的 JSON"))
			return
		}
	}
	sent, err := s.SendMessage(c.Request.Context(), currentTenant(c), store.ID(c.Param("id")),
		MessageInput{Instruction: req.Instruction, IdempotencyKey: req.IdempotencyKey})
	if err != nil {
		respondError(c, err)
		return
	}
	status := http.StatusAccepted
	switch {
	case sent.Replayed:
		status = http.StatusOK
	case sent.Task != nil:
		status = http.StatusCreated
	}
	if sent.Task != nil {
		// 成了新任务的指令：回答的形状与提交任务相同。
		c.JSON(status, SubmitResult{BatchID: sent.Task.BatchID, Tasks: []TaskView{*sent.Task}, Replayed: sent.Replayed})
		return
	}
	// 在排队：回答会话标识和这条消息。
	c.JSON(status, gin.H{"session_id": sent.Message.SessionID, "message": sent.Message})
}

// getSession 返回一个会话。
func (s *Server) getSession(c *gin.Context) {
	v, err := s.GetSession(c.Request.Context(), currentTenant(c), store.ID(c.Param("id")))
	if err != nil {
		respondError(c, err)
		return
	}
	c.JSON(http.StatusOK, v)
}
