package api

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/store"
)

// 本文件是"在会话里发消息"的接口：用户在会话里说一句话，这句话不会被丢掉。
//
//   - 会话空闲（上一个任务已经结束，不管是做完了，还是因为额度用尽、超时、被取消等原因停下）：
//     这句话成为一个新任务的指令，新任务和原来的任务在同一个会话里，共用对话记录和工作区。
//   - 会话忙（有任务在排队或运行）：这句话排队，正在运行的任务在下一轮请求模型之前把它加进对话。
//     用户不需要等任务做完再发，也不需要事后重发。

// continueRequest 是在会话里发消息的请求体。
type continueRequest struct {
	// Instruction 是用户这次说的话。会话空闲时可以省略，此时任务是"接着上一次的结果继续。"；
	// 会话忙时不能省略：没有内容的"继续"对一个还在运行的任务没有意义。
	Instruction string `json:"instruction"`
	// IdempotencyKey 的含义和提交任务时相同：同一个租户用同一个键请求多次，只会被处理一次。
	IdempotencyKey string `json:"idempotency_key"`
}

// messageView 是一条排队的用户消息。
type messageView struct {
	ID        store.ID  `json:"id"`
	SessionID store.ID  `json:"session_id"`
	Content   string    `json:"content"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

// continueTask 在一个已有的会话里接用户的一句话。
//
// 路径里的任务是会话里的任意一个任务。只有用户主动发消息时才会开始新的任务：
// 额度恢复之后平台不会自己把停下的任务重新跑起来，因为用户可能已经另有打算。
//
// 返回值分三种：
//   - 201：会话空闲，这句话成了一个新任务的指令；
//   - 202：会话忙，这句话在排队，等正在运行的任务读取；
//   - 200：重复请求（同一个幂等键），返回第一次请求的结果。
//
// 不受理的情况：会话忙而这句话没有内容（409）、排队的消息已到上限（409）、
// 租户的可用额度为零（402，接了也发不出第一次模型请求）、请求不合法（400）。
func (s *Server) continueTask(c *gin.Context) {
	prev, ok := s.ownTask(c)
	if !ok {
		return
	}
	var req continueRequest
	if c.Request.ContentLength != 0 {
		if err := c.ShouldBindJSON(&req); err != nil {
			badRequest(c, "请求体不是合法的 JSON")
			return
		}
	}
	req.Instruction = strings.TrimSpace(req.Instruction)
	if len(req.Instruction) > maxInstructionBytes {
		badRequest(c, "指令过长")
		return
	}
	if len(req.IdempotencyKey) > maxKeyBytes {
		badRequest(c, "幂等键过长")
		return
	}
	ctx := c.Request.Context()
	tenant := currentTenant(c)
	// 重复请求不受额度影响：它不会再产生新的任务，直接返回第一次请求的结果。
	if req.IdempotencyKey != "" {
		if sent, found, err := s.st.FindSentByKey(ctx, tenant, req.IdempotencyKey); err != nil {
			internalError(c, err)
			return
		} else if found {
			s.respondSent(c, sent, true)
			return
		}
	}
	acc, err := s.st.Account(ctx, tenant)
	if err != nil {
		internalError(c, err)
		return
	}
	if acc.Available <= 0 {
		abort(c, http.StatusPaymentRequired, "insufficient_quota", "额度已用尽，无法继续任务")
		return
	}
	sent, err := s.st.SendMessage(ctx, prev, store.TaskInput{Instruction: req.Instruction, IdempotencyKey: req.IdempotencyKey})
	if err != nil {
		switch {
		case errors.Is(err, store.ErrSessionBusy):
			abort(c, 409, "session_busy", "这个会话里还有任务没有结束，等它结束之后再继续")
		case errors.Is(err, store.ErrInboxFull):
			abort(c, 409, "inbox_full", "这个会话里等待处理的消息太多，等模型处理完再发")
		default:
			internalError(c, err)
		}
		return
	}
	s.respondSent(c, sent, false)
}

// respondSent 按消息的去向回答。成了新任务的指令时返回任务，在排队时返回消息。
// 重复请求（replay 为 true）返回 200，第一次被受理时返回 201 或 202。
func (s *Server) respondSent(c *gin.Context, sent store.Sent, replay bool) {
	status := http.StatusAccepted
	if sent.Task != nil {
		// 会话空闲：这句话成了新任务的指令。发任务通知；发送失败不影响受理结果，
		// 任务已经在表里，定期修补会补发通知。重复请求不再发通知。
		if replay {
			status = http.StatusOK
		} else {
			if perr := s.publishTask(c.Request.Context(), sent.Task.ID, sent.Task.TenantID); perr != nil {
				s.log.ErrorContext(c.Request.Context(), "发送任务通知失败，稍后补发", "task", sent.Task.ID, "err", perr)
			}
			status = http.StatusCreated
		}
		c.JSON(status, submitResponse{BatchID: sent.Task.BatchID, Tasks: []taskView{taskToView(*sent.Task)}})
		return
	}
	// 会话忙：这句话在排队。不发任务通知：正在运行的任务自己会来读它。
	if replay {
		status = http.StatusOK
	}
	c.JSON(status, gin.H{
		"session_id": sent.Message.SessionID,
		"message": messageView{
			ID: sent.Message.ID, SessionID: sent.Message.SessionID, Content: sent.Message.Content,
			Status: string(sent.Message.Status), CreatedAt: sent.Message.CreatedAt,
		},
	})
}

// getSession 返回一个会话：它里面的全部任务，以及到此刻为止的对话记录。
//
// 调用方在用户接着上一次的结果继续之前，用它把之前的经过展示出来；新任务运行时再调用一次，
// 就能看到新增加到对话记录里的内容（模型每说完一句话、每执行完一个工具，记录就多一条）。
//
// 对话记录存放在 worker 写日志的目录里。接入层没有配置这个目录（或者多台机器之间没有共享它）时，
// 任务列表照常返回，messages 为 null。
func (s *Server) getSession(c *gin.Context) {
	ctx := c.Request.Context()
	id := store.ID(c.Param("id"))
	anchor, err := s.st.GetTask(ctx, id)
	if err != nil {
		s.storeError(c, err)
		return
	}
	if anchor.TenantID != currentTenant(c) {
		abort(c, 404, "not_found", "会话不存在")
		return
	}
	tasks, err := s.st.ListSessionTasks(ctx, anchor.SessionID)
	if err != nil {
		internalError(c, err)
		return
	}
	// 会话里没有在排队或运行的任务时，才能接新任务。
	busy := false
	for _, t := range tasks {
		if !t.Status.Terminal() {
			busy = true
		}
	}
	var messages []session.Message
	if s.cfg.SessionRoot != "" {
		if messages, err = session.ReadTranscript(s.cfg.SessionRoot, string(anchor.SessionID)); err != nil {
			internalError(c, err)
			return
		}
	}
	// 还没交给模型的用户消息：它们已经收到，正在运行的任务会在下一轮请求模型之前读取。
	pending, err := s.st.ListPendingMessages(ctx, anchor.SessionID)
	if err != nil {
		internalError(c, err)
		return
	}
	queued := make([]messageView, 0, len(pending))
	for _, m := range pending {
		queued = append(queued, messageView{
			ID: m.ID, SessionID: m.SessionID, Content: m.Content, Status: string(m.Status), CreatedAt: m.CreatedAt,
		})
	}
	c.JSON(http.StatusOK, gin.H{
		"id": anchor.SessionID, "tasks": tasksToViews(tasks), "messages": messages,
		"pending_messages": queued, "can_continue": !busy,
	})
}
