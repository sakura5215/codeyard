package worker

import (
	"context"
	"time"

	"github.com/sakura5215/codeyard/internal/harness/sandbox"
	"github.com/sakura5215/codeyard/internal/llm"
	"github.com/sakura5215/codeyard/internal/queue"
	"github.com/sakura5215/codeyard/internal/store"
)

// publishUsage 把一次模型请求的用量发到消息队列，计费进程据此入账。
//
// 用量事件的标识由任务、请求类型和轮数拼出来，是确定的：同一个事件被重复投递时，
// 账本靠这个标识只写入一次。发送失败只记日志，这一笔用量会缺失，不会重复计费。
func (w *Worker) publishUsage(task store.Task, kind queue.UsageKind, turn int, agent string, u llm.Usage) {
	msg := queue.NewAgentUsageMessage(task.ID, task.TenantID, kind, turn, agent, task.Model, toStoreUsage(u), time.Now())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := w.prod.Publish(ctx, queue.TopicUsage, string(task.TenantID), msg); err != nil {
		w.log.ErrorContext(ctx, "发送用量事件失败", "task", task.ID, "kind", kind, "turn", turn, "agent", agent, "err", err)
	}
}

// repairLoop 定期修补四类问题，一直运行到 ctx 被取消：
//
//   - 中断的任务：worker 失联后，它手里的任务停在运行中。确认失联后放回队列并补发通知。
//   - 没人通知的任务：排队中但迟迟没有被领取，补发通知。
//   - 没人处理的消息：会话空闲了，用户排队的消息却还没变成任务（worker 在结束任务之后、处理消息之前崩溃了）。
//   - 过期的工作区：任务结束超过保留期、没有人再接着用的，清理掉。
//
// 每一步都按条件更新，多个 worker 同时执行也不会重复处理同一个任务。
func (w *Worker) repairLoop(ctx context.Context) {
	ticker := time.NewTicker(w.cfg.RepairEvery)
	defer ticker.Stop()
	sweep := time.NewTicker(w.cfg.SweepEvery)
	defer sweep.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.requeueStuck(ctx)
			w.republishStale(ctx)
			w.promotePending(ctx)
		case <-sweep.C:
			w.sweepWorkspaces(ctx)
			w.pruneMessages(ctx)
		}
	}
}

// promotePending 把空闲会话里排队的用户消息变成新任务，并为新任务发通知。
//
// 任务在运行时每一轮都会读取排队的消息，所以消息通常在任务运行期间就被处理了。剩下来的是到得比任务
// 最后一次读取更晚的消息：任务已经结束，没有人再去读它们。这里把它们变成新任务。
// 结束任务的 worker 会立刻调用一次；定期修补也调用，用来补上 worker 在两步之间崩溃的情况。
func (w *Worker) promotePending(ctx context.Context) {
	tasks, err := w.st.PromotePending(ctx, 100)
	if err != nil {
		w.log.ErrorContext(ctx, "处理排队的用户消息失败", "err", err)
		return
	}
	for _, task := range tasks {
		w.log.InfoContext(ctx, "用户在任务运行期间发的消息成为新任务", "task", task.ID, "session", task.SessionID, "instruction", brief(task.Instruction))
		if err := w.publishTask(ctx, task.ID, task.TenantID); err != nil {
			// 通知发不出去也没关系：下一轮"补发没人通知的任务"会再试。
			w.log.ErrorContext(ctx, "为新任务发送通知失败", "task", task.ID, "err", err)
		}
	}
}

// deliveredMessageRetention 是已经交付的用户消息在队列里保留的时间。
const deliveredMessageRetention = 7 * 24 * time.Hour

// pruneMessages 清理早就交付过的用户消息。它们的内容已经在会话日志里。
func (w *Worker) pruneMessages(ctx context.Context) {
	if n, err := w.st.PruneDeliveredMessages(ctx, deliveredMessageRetention); err != nil {
		w.log.ErrorContext(ctx, "清理已交付的用户消息失败", "err", err)
	} else if n > 0 {
		w.log.InfoContext(ctx, "已清理早已交付的用户消息", "count", n)
	}
}

// requeueStuck 把失联 worker 手里的任务放回队列，并为它们补发通知。
func (w *Worker) requeueStuck(ctx context.Context) {
	requeued, failed, err := w.st.RequeueStuck(ctx, w.cfg.StuckAfter, w.cfg.MaxAttempts)
	if err != nil {
		w.log.ErrorContext(ctx, "卡死检测失败", "err", err)
		return
	}
	if failed > 0 {
		w.log.WarnContext(ctx, "有任务因 worker 失联且重试次数用完而被标为失败", "count", failed)
	}
	for _, id := range requeued {
		// 任务回到排队中或变成失败：让接入层缓存的旧状态失效（R2）。
		w.rc.ForgetTask(ctx, id)
		task, err := w.st.GetTask(ctx, id)
		if err != nil {
			w.log.ErrorContext(ctx, "读取被放回队列的任务失败", "task", id, "err", err)
			continue
		}
		w.log.WarnContext(ctx, "任务因 worker 失联被放回队列", "task", id, "attempts", task.Attempts)
		if err := w.publishTask(ctx, task.ID, task.TenantID); err != nil {
			// 通知发不出去也没关系：下一轮"补发没人通知的任务"会再试。
			w.log.ErrorContext(ctx, "为放回队列的任务补发通知失败", "task", id, "err", err)
		}
	}
}

// republishStale 给长时间没人领取的排队任务补发通知。
func (w *Worker) republishStale(ctx context.Context) {
	stale, err := w.st.ListStaleQueued(ctx, w.cfg.StaleQueuedAfter, 200)
	if err != nil {
		w.log.ErrorContext(ctx, "查找没人通知的任务失败", "err", err)
		return
	}
	for _, task := range stale {
		if err := w.publishTask(ctx, task.ID, task.TenantID); err != nil {
			w.log.ErrorContext(ctx, "补发任务通知失败", "task", task.ID, "err", err)
			continue
		}
		// 更新时间推迟，下一轮不会立刻再发一遍。
		_ = w.st.Touch(ctx, task.ID)
	}
}

// sweepWorkspaces 清理已经没人会再用的工作区。
//
// 任务结束后工作区保留 WorkspaceTTL 这么久，供同一会话之后的任务接着用。一个会话里全部任务的
// 更新时间中最晚的那个，就是这个会话最近一次有动静的时间；隔了保留期还没有新动静，工作区被清理。
// worker 进程崩溃时来不及结束的工作区也按这个规则处理：它所属的任务还在运行，最近活动时间就很新，不会被清理。
// 不保留工作区（WorkspaceTTL 为 0）时，任务结束时已经删除了工作区，这里不用再清理。
func (w *Worker) sweepWorkspaces(ctx context.Context) {
	if w.cfg.WorkspaceTTL <= 0 {
		return
	}
	cleaner, ok := w.backend.(sandbox.Cleaner)
	if !ok {
		return
	}
	n, err := cleaner.Sweep(ctx, func(sessionID string) bool {
		last, err := w.st.SessionLastActive(ctx, store.ID(sessionID))
		// 查不到的会话同样视为没用了。
		if err != nil {
			return true
		}
		return time.Since(last) > w.cfg.WorkspaceTTL
	})
	if err != nil {
		w.log.ErrorContext(ctx, "清理过期工作区失败", "err", err)
		return
	}
	if n > 0 {
		w.log.InfoContext(ctx, "已清理超过保留期的工作区", "count", n, "ttl", w.cfg.WorkspaceTTL)
	}
}

func (w *Worker) publishTask(ctx context.Context, taskID, tenantID store.ID) error {
	publishCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return w.prod.Publish(publishCtx, queue.TopicTasks, "", queue.TaskMessage{
		Version: 1, TaskID: taskID, TenantID: tenantID, EnqueuedAt: time.Now(),
	})
}
