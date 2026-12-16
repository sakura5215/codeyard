// Package worker 是执行任务的进程。
//
// 一次任务的完整过程：
//
//	收到任务通知 → 领取任务（条件更新，重复的通知领不到） → 准备工作区
//	→ 打开会话日志（从头开始，或从上次中断的地方继续） → 运行 harness
//	→ 进度事件和用量事件发给消息队列 → 写入任务结果 → 清理工作区
//
// 两条底线：
//   - 任务状态只在任务表里。通知只是"有任务可以领了"，一切以任务表为准。
//   - worker 停止时不把任务标成取消。正在运行的任务保持运行中状态，
//     由卡死检测在确认 worker 失联之后把它放回队列，下一个 worker 从断点继续。
package worker

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/sakura5215/codeyard/internal/cache"
	"github.com/sakura5215/codeyard/internal/events"
	"github.com/sakura5215/codeyard/internal/harness/loop"
	"github.com/sakura5215/codeyard/internal/harness/sandbox"
	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/harness/tools"
	"github.com/sakura5215/codeyard/internal/llm"
	"github.com/sakura5215/codeyard/internal/queue"
	"github.com/sakura5215/codeyard/internal/store"
)

// Config 是 worker 的参数。
type Config struct {
	// ID 是这个 worker 的标识，写进它领取的任务，用来排查问题。为空时用"主机名-进程号"。
	ID string
	// KafkaBrokers 是消息队列的地址。
	KafkaBrokers []string
	// Concurrency 是同一时刻最多执行多少个任务。
	Concurrency int
	// TouchEvery 是任务运行期间更新任务时间的间隔。
	TouchEvery time.Duration
	// StuckAfter 是运行中的任务多久没有更新，就认为执行它的 worker 已经失联。
	StuckAfter time.Duration
	// RepairEvery 是卡死检测、补发通知的检查间隔。
	RepairEvery time.Duration
	// MaxAttempts 是一个任务最多被领取几次（含第一次）。
	MaxAttempts int
	// StaleQueuedAfter 是排队任务多久没人领取就补发通知。
	StaleQueuedAfter time.Duration
	// SweepEvery 是清理残留工作区的间隔。
	SweepEvery time.Duration
	// WorkspaceTTL 是任务结束后工作区保留多久。保留期间，同一会话之后的任务接着用里面的文件；
	// 过了这么久没有人再来，工作区被清理。为 0 时任务一结束就删除工作区。
	WorkspaceTTL time.Duration
	// ShutdownGrace 是停止时等待正在运行的任务的时间。超过这个时间还没结束的任务不再等待：
	// 它们保持运行中状态，稍后被卡死检测放回队列，由别的 worker 从断点继续。
	ShutdownGrace time.Duration

	// LLMBaseURL 是推理服务地址，形如 http://localhost:8000/v1。
	LLMBaseURL string
	LLMAPIKey  string
	// ContextWindow、MaxTurns、MaxOutputTokens、Toolset 是运行任务的参数，零值表示使用主循环的默认值。
	ContextWindow   int
	MaxTurns        int
	MaxOutputTokens int
	// MaxToolCallsPerTurn 是模型一条回复里最多保留并执行多少个工具调用，零值表示 16。
	MaxToolCallsPerTurn int
	Toolset             string
	// 子智能体的上限，零值表示使用主循环的默认值（同时 4 个、每个每次最多 30 轮、15 分钟）。
	MaxConcurrentAgents int
	MaxAgentTurns       int
	AgentRuntime        time.Duration
	// PriceTTL 是模型单价的缓存时间。
	PriceTTL time.Duration
}

func (c Config) withDefaults() Config {
	if c.ID == "" {
		host, _ := os.Hostname()
		c.ID = fmt.Sprintf("%s-%d", host, os.Getpid())
	}
	if c.Concurrency <= 0 {
		c.Concurrency = 4
	}
	if c.TouchEvery <= 0 {
		c.TouchEvery = 15 * time.Second
	}
	if c.StuckAfter <= 0 {
		c.StuckAfter = 90 * time.Second
	}
	if c.RepairEvery <= 0 {
		c.RepairEvery = 15 * time.Second
	}
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = 3
	}
	if c.StaleQueuedAfter <= 0 {
		c.StaleQueuedAfter = 30 * time.Second
	}
	if c.SweepEvery <= 0 {
		c.SweepEvery = 10 * time.Minute
	}
	if c.ShutdownGrace <= 0 {
		c.ShutdownGrace = 20 * time.Second
	}
	if c.WorkspaceTTL < 0 {
		c.WorkspaceTTL = 0
	}
	return c
}

// Provider 按模型名创建模型接入。每个任务用自己的模型，所以按任务来创建。
type Provider func(model string) llm.Provider

// Worker 执行任务。
type Worker struct {
	cfg      Config
	st       *store.Store
	prod     *queue.Producer
	backend  sandbox.Backend
	provider Provider
	log      *slog.Logger
	// prices 缓存模型单价，请求前的额度检查和请求后的扣减共用它。
	prices *store.PriceCache
	// rc 是共用的 Redis 缓存（R1–R4 的读侧）：余额读缓存、任务状态变更后失效。
	// 为 nil 时全部按未命中处理，行为与不接 Redis 时相同。
	rc *cache.Cache

	wg sync.WaitGroup
}

// UseCache 注入共享缓存层。必须在 Run 之前调用一次。
func (w *Worker) UseCache(rc *cache.Cache) {
	if rc == nil {
		rc = cache.New("", w.log)
	}
	w.rc = rc
}

// New 创建 worker。
func New(cfg Config, st *store.Store, prod *queue.Producer, backend sandbox.Backend, provider Provider, log *slog.Logger) *Worker {
	if log == nil {
		log = slog.Default()
	}
	cfg = cfg.withDefaults()
	if provider == nil {
		provider = func(model string) llm.Provider {
			return llm.WithRetry(llm.NewOpenAICompatible(model, cfg.LLMBaseURL, cfg.LLMAPIKey, llm.HTTPOptions{}), llm.RetryOptions{})
		}
	}
	return &Worker{cfg: cfg, st: st, prod: prod, backend: backend, provider: provider, log: log, prices: store.NewPriceCache(cfg.PriceTTL)}
}

// checkBudget 在每次请求模型之前预估这次请求的花费，和租户的剩余额度比较。
//
// 输入的 token 数在请求之前是未知的，只能按对话内容估算；输出按配置的上限估算。
// 预估偏大时任务可能比"刚好用完"早一点停下，这是为了不发出租户付不起的请求。
// 读不到单价或账户时不知道要花多少，不拦这次请求：用量入账后仍按实际花费扣减。
//
// 余额的读走 Redis 短期缓存（R3，10 秒）：多智能体时主智能体和几个子智能体一轮里
// 会读好几次。读到最多 10 秒前的余额是可接受的——扣减在数据库里把已用额度封顶，
// 可用额度不会是负数；每次扣减之后缓存都会失效（见 sink.go 的 chargeLocked）。
func (w *Worker) checkBudget(ctx context.Context, task store.Task, est loop.Estimate) error {
	price, found, err := w.prices.Get(ctx, w.st, task.Model)
	if err != nil {
		w.log.ErrorContext(ctx, "读取模型单价失败，无法检查额度", "task", task.ID, "model", task.Model, "err", err)
		return nil
	}
	if !found {
		return nil
	}
	cost := price.Cost(store.Usage{PromptTokens: int64(est.PromptTokens), CompletionTokens: int64(est.OutputTokens)})
	acc, found := w.rc.GetAccount(ctx, task.TenantID)
	if !found {
		acc, err = w.st.Account(ctx, task.TenantID)
		if err != nil {
			w.log.ErrorContext(ctx, "读取额度账户失败，无法检查额度", "task", task.ID, "err", err)
			return nil
		}
		w.rc.PutAccount(ctx, acc)
	}
	if acc.Available < cost {
		return fmt.Errorf("%w：这次请求预计花费 %d 积分，剩余 %d 积分", loop.ErrQuotaExhausted, cost, acc.Available)
	}
	return nil
}

// Run 开始领取并执行任务，一直运行到 ctx 被取消。
//
// 停止时的处理顺序：先停止领取新任务，再等待正在运行的任务（最多等 ShutdownGrace）。
// 还没结束的任务不会被标成失败或取消：它们的会话日志已经逐条落盘，
// 卡死检测确认这个 worker 失联后会把它们放回队列，由别的 worker 从断点继续。
func (w *Worker) Run(ctx context.Context) error {
	consumer, err := queue.NewConsumer(w.cfg.KafkaBrokers, "codeyard-workers", "codeyard-worker-"+w.cfg.ID)
	if err != nil {
		return err
	}
	defer consumer.Close()

	repairCtx, stopRepair := context.WithCancel(ctx)
	defer stopRepair()
	go w.repairLoop(repairCtx)

	done := make(chan struct{})
	go func() {
		w.wg.Wait()
		close(done)
	}()
	err = consumer.Run(ctx, []string{queue.TopicTasks}, queue.HandlerFunc(w.handle), queue.ConsumeOptions{
		MaxInFlight: w.cfg.Concurrency,
		Logger:      w.log,
	})
	// 消费已经停止，不再有新任务进来；等正在运行的任务结束。
	select {
	case <-done:
	case <-time.After(w.cfg.ShutdownGrace):
		w.log.Warn("停止时仍有任务在运行，它们保持运行中状态，稍后会被放回队列")
	}
	return err
}

// handle 处理一条任务通知。
//
// 任务通知只当通知用：先按任务标识去任务表领取，领取成功才执行。
// 通知被重复投递、或者任务已经被取消时，领取不会成功，直接跳过。
// 通知本身有问题（解析不了、任务不存在）时也只记日志，不让它卡住后面的通知。
func (w *Worker) handle(ctx context.Context, m queue.Message) error {
	msg, err := queue.DecodeTask(m.Value)
	if err != nil {
		w.log.ErrorContext(ctx, "任务通知无法解析，已跳过", "partition", m.Partition, "offset", m.Offset, "err", err)
		return nil
	}
	task, claimed, err := w.st.ClaimTask(ctx, msg.TaskID, w.cfg.ID)
	if err != nil {
		if store.IsNotFound(err) {
			w.log.WarnContext(ctx, "通知对应的任务不存在，已跳过", "task", msg.TaskID)
			return nil
		}
		w.log.ErrorContext(ctx, "领取任务失败", "task", msg.TaskID, "err", err)
		return nil
	}
	if !claimed {
		w.log.InfoContext(ctx, "任务不需要执行，已跳过", "task", msg.TaskID, "status", task.Status, "worker", task.WorkerID)
		return nil
	}
	// 状态从排队中变成运行中：让接入层缓存的旧状态失效（R2）。
	w.rc.ForgetTask(ctx, task.ID)
	w.log.InfoContext(ctx, "已领取任务", "task", task.ID, "attempt", task.Attempts, "instruction", brief(task.Instruction))

	// 任务在自己的上下文里运行，不跟随 worker 的停止而中断：中断一个执行到一半的任务再把它
	// 放回队列，不如让它先做完。超时由主循环按任务的最长运行时间控制。
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		w.run(context.Background(), task)
	}()
	return nil
}

// run 执行一个已经领取的任务，并写入最终状态。
func (w *Worker) run(ctx context.Context, task store.Task) {
	started := time.Now()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go w.keepAlive(ctx, task.ID)

	finish := w.execute(ctx, task)
	ok, err := w.st.FinishTask(ctx, finish)
	if err != nil {
		w.log.ErrorContext(ctx, "写入任务结果失败", "task", task.ID, "err", err)
		return
	}
	if !ok {
		// 任务已经不归这个 worker：可能因为超时被放回队列、交给了别的 worker 重试。
		// 这时手里的结果已经过期，不能覆盖任务的当前状态。
		w.log.WarnContext(ctx, "任务已不归本 worker，本次结果不写入", "task", task.ID, "status", finish.Status)
		return
	}
	// 任务结束了：让接入层缓存的旧状态失效（R2）。
	w.rc.ForgetTask(ctx, task.ID)
	w.log.InfoContext(ctx, "任务结束", "task", task.ID, "status", finish.Status, "turns", finish.Result.(runResult).Turns,
		"prompt_tokens", finish.Usage.PromptTokens, "completion_tokens", finish.Usage.CompletionTokens, "took", time.Since(started))
	// 任务先结束了，而用户在它运行期间发的消息到得比它最后一次读取晚：这些消息还在排队，
	// 现在会话空闲了，最早的那条成为一个新任务接着做。必须等任务状态写完之后再做这一步，
	// 否则会话看起来还是"忙"的。
	w.promotePending(ctx)
}

// keepAlive 在任务运行期间定期更新任务的更新时间。
//
// 卡死检测按更新时间判断 worker 是否还活着。模型请求或工具执行可能持续很久，
// 所以更新由这个独立的循环来做，不依赖主循环的进度。
func (w *Worker) keepAlive(ctx context.Context, id store.ID) {
	ticker := time.NewTicker(w.cfg.TouchEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := w.st.Touch(ctx, id); err != nil {
				w.log.ErrorContext(ctx, "更新任务时间失败，连续失败会让任务被误判为中断", "task", id, "err", err)
			}
		}
	}
}

// runResult 是写进任务表的结果。
type runResult struct {
	Status         string      `json:"status"`
	Output         string      `json:"output,omitempty"`
	Turns          int         `json:"turns"`
	Error          string      `json:"error,omitempty"`
	Usage          store.Usage `json:"usage"`
	Attempts       int         `json:"attempts"`
	HarnessVersion string      `json:"harness_version"`
}

// execute 运行任务，返回应写入的最终状态。准备阶段或运行中的失败都转成失败状态返回。
func (w *Worker) execute(ctx context.Context, task store.Task) store.FinishParams {
	finish := store.FinishParams{TaskID: task.ID, WorkerID: w.cfg.ID}
	var sink *taskSink
	fail := func(format string, args ...any) store.FinishParams {
		reason := fmt.Sprintf(format, args...)
		w.log.ErrorContext(ctx, "任务失败", "task", task.ID, "err", reason)
		// 主循环还没有运行，结束事件由这里发：任务的进度里一定有一条结束事件，调用方不用靠轮询去发现任务已经结束。
		// 事件输出口还没建好（读不到事件序号）时发不出去，这时只能从任务状态上看到失败原因。
		if sink != nil {
			if ev, err := events.New(string(task.ID), 0, events.TypeRunFailed, time.Now(),
				events.RunFailedPayload{Turns: 0, Error: reason, CanContinue: true}); err == nil {
				_ = sink.Emit(ctx, ev)
			}
		}
		finish.Status = store.StatusFailed
		finish.LastError = reason
		finish.Result = runResult{Status: "failed", Error: reason, Attempts: task.Attempts, HarnessVersion: loop.Version}
		return finish
	}
	batch, err := w.st.GetBatch(ctx, task.BatchID)
	if err != nil {
		return fail("读取任务所属的批次失败: %v", err)
	}
	// 任务中断后恢复时，事件序号接着上次的编号，新事件才不会和旧事件撞号。
	base, err := w.st.LastEventSeq(ctx, task.ID)
	if err != nil {
		return fail("读取事件序号失败: %v", err)
	}
	// 事件输出口在准备工作区之前就建好：准备阶段失败时，任务的进度里也要有一条出错结束的事件，
	// 调用方才会知道任务已经结束、为什么结束，不用靠轮询任务状态去发现。
	sink = newTaskSink(w, task, base)
	defer sink.Close()

	// 对话记录和工作区按会话存放：同一个会话里的任务共用一份，后一个任务接着前一个的文件和对话继续做。
	sessionID := task.SessionID
	if sessionID == "" {
		sessionID = task.ID
	}
	ws, err := w.backend.Prepare(ctx, string(sessionID), sandbox.WorkspaceSpec{
		RepoURL: task.RepoURL, BaseBranch: task.BaseBranch, Image: batch.SandboxImage, Branch: "codeyard/task",
	})
	if err != nil {
		return fail("准备工作区失败: %v", err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		// 保留期内只结束运行，文件留给之后的任务；不保留时直接删除工作区。
		var err error
		if w.cfg.WorkspaceTTL > 0 {
			err = ws.Release(closeCtx)
		} else {
			err = ws.Close(closeCtx)
		}
		if err != nil {
			w.log.WarnContext(ctx, "清理工作区失败", "task", task.ID, "err", err)
		}
	}()

	sess, err := session.Open(ctx, w.st.Log(string(sessionID)))
	if err != nil {
		return fail("打开会话日志失败: %v", err)
	}
	defer sess.Close()
	entries, err := sess.Entries()
	if err != nil {
		return fail("读取会话日志失败: %v", err)
	}

	reg := tools.NewRegistry()
	if err := tools.RegisterBuiltin(reg); err != nil {
		return fail("登记工具失败: %v", err)
	}
	if err := loop.RegisterAgentTools(reg); err != nil {
		return fail("登记工具失败: %v", err)
	}
	h := loop.New(loop.Config{
		Model: task.Model, MaxRuntime: time.Duration(task.MaxRuntimeSeconds) * time.Second,
		ContextWindow: w.cfg.ContextWindow, MaxTurns: w.cfg.MaxTurns, MaxOutputTokens: w.cfg.MaxOutputTokens, Toolset: w.cfg.Toolset,
		MaxToolCallsPerTurn: w.cfg.MaxToolCallsPerTurn,
		MaxConcurrentAgents: w.cfg.MaxConcurrentAgents, MaxAgentTurns: w.cfg.MaxAgentTurns, AgentRuntime: w.cfg.AgentRuntime,
	}, w.provider(task.Model), reg, sink, loop.Options{
		Control: loop.ControlFunc(func(cctx context.Context) (bool, error) {
			fresh, err := w.st.GetTask(cctx, task.ID)
			if err != nil {
				return false, err
			}
			return fresh.CancelRequested, nil
		}),
		// 每次请求模型之前检查额度；请求结束后按实际用量扣减（在 sink 里做）。
		Budget: loop.BudgetFunc(func(cctx context.Context, est loop.Estimate) error {
			return w.checkBudget(cctx, task, est)
		}),
		OnUsage: func(_ context.Context, turn int, usage llm.Usage) {
			sink.charge(queue.UsageModel, turn, "", "", toStoreUsage(usage))
		},
		// 子智能体的请求同样扣减租户的额度、入账，账目里标明是哪个子智能体用的。
		OnAgentUsage: func(_ context.Context, id, name string, turn int, usage llm.Usage) {
			sink.charge(queue.UsageModel, turn, id, name, toStoreUsage(usage))
		},
		// 这个批次不允许派出子智能体时，模型看不到派出子智能体的工具。
		SubAgents: batch.AllowSubagents,
		// 用户在任务进行期间发来的消息排在会话的消息队列里，每一轮请求模型之前取出来交给模型。
		Inbox: loop.InboxFunc{
			PendingFn: func(cctx context.Context) ([]loop.UserMessage, error) {
				msgs, err := w.st.ListPendingMessages(cctx, sessionID)
				if err != nil {
					return nil, err
				}
				out := make([]loop.UserMessage, 0, len(msgs))
				for _, m := range msgs {
					out = append(out, loop.UserMessage{ID: string(m.ID), Content: m.Content})
				}
				return out, nil
			},
			DeliveredFn: func(cctx context.Context, ids []string) error {
				return w.st.MarkMessagesDelivered(cctx, sessionID, task.ID, ids)
			},
		},
		// 原来的工作区已经找不到时（比如任务被别的机器接手），告诉模型工作区被重置了。
		WorkspaceReset: len(entries) > 0 && !ws.Reused(),
		Logger:         w.log,
	})

	// 分清两种情况：这个任务已经开始了、只是中途被打断（worker 失联之后被放回队列），从断点继续；
	// 或者它是用户接着上一次的结果新提的要求，把这条要求告诉模型之后接着做。
	started, err := session.StartedFor(entries, string(task.ID), string(sessionID))
	if err != nil {
		return fail("读取会话日志失败: %v", err)
	}
	var res loop.RunResult
	switch {
	case started:
		if len(entries) > 0 {
			w.log.InfoContext(ctx, "从断点继续任务", "task", task.ID, "session", sessionID, "records", len(entries), "workspace_reused", ws.Reused())
		}
		res, err = h.Resume(ctx, string(task.ID), sess, ws)
	case len(entries) == 0:
		res, err = h.Start(ctx, string(task.ID), sess, ws, session.StartPayload{
			Instruction: task.Instruction, Model: task.Model, RepoURL: task.RepoURL, BaseBranch: task.BaseBranch,
		})
	default:
		w.log.InfoContext(ctx, "接着上一次的结果继续", "task", task.ID, "session", sessionID, "records", len(entries), "workspace_reused", ws.Reused())
		res, err = h.Continue(ctx, string(task.ID), sess, ws, session.StartPayload{
			Instruction: task.Instruction, Model: task.Model, RepoURL: task.RepoURL, BaseBranch: task.BaseBranch,
		})
	}
	if err != nil {
		return fail("会话日志读写失败: %v", err)
	}

	result := runResult{Turns: res.Turns, Attempts: task.Attempts, HarnessVersion: loop.Version, Usage: toStoreUsage(res.Usage)}
	finish.Usage = result.Usage
	switch res.Status {
	case loop.StatusCompleted:
		finish.Status = store.StatusSucceeded
		result.Status = "completed"
		result.Output = res.Output
	case loop.StatusCancelled:
		finish.Status = store.StatusCancelled
		result.Status = "cancelled"
	default:
		reason := endReason(res)
		finish.Status = store.StatusFailed
		finish.LastError = reason
		result.Status = string(res.Status)
		result.Error = reason
	}
	finish.Result = result
	return finish
}

// endReason 把主循环的结束方式转成写给调用方看的原因。
func endReason(res loop.RunResult) string {
	if res.Err != nil {
		return strings.TrimPrefix(res.Err.Error(), "loop: ")
	}
	switch res.Status {
	case loop.StatusMaxTurns:
		return "轮数达到上限，任务没有得出最终结果"
	case loop.StatusTimeout:
		return "运行时间达到上限，任务被终止"
	}
	return "任务异常结束：" + string(res.Status)
}

func toStoreUsage(u llm.Usage) store.Usage {
	return store.Usage{
		PromptTokens: int64(u.PromptTokens), CompletionTokens: int64(u.CompletionTokens),
		CachedTokens: int64(u.CachedTokens), ReasoningTokens: int64(u.ReasoningTokens),
	}
}

// brief 截短指令，用于日志。
func brief(s string) string {
	r := []rune(s)
	if len(r) > 60 {
		return string(r[:60]) + "…"
	}
	return s
}
