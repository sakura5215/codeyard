package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/sakura5215/codeyard/internal/events"
	"github.com/sakura5215/codeyard/internal/queue"
	"github.com/sakura5215/codeyard/internal/store"
)

// hub 记录"哪些连接在等哪个任务的事件"。消息队列里收到一条进度事件时，
// 按任务标识通知正在等它的连接，让它们去数据库里取新事件。
type hub struct {
	mu   sync.Mutex
	subs map[string]map[chan struct{}]struct{}
}

func newHub() *hub {
	return &hub{subs: map[string]map[chan struct{}]struct{}{}}
}

// subscribe 登记一个等待者，返回它的通知通道和取消等待的函数。
// 通道带一个位置的缓冲：通知发出后不等人取也会保留，不会阻塞发送方。
func (h *hub) subscribe(taskID string) (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	h.mu.Lock()
	if h.subs[taskID] == nil {
		h.subs[taskID] = map[chan struct{}]struct{}{}
	}
	h.subs[taskID][ch] = struct{}{}
	h.mu.Unlock()
	return ch, func() {
		h.mu.Lock()
		delete(h.subs[taskID], ch)
		if len(h.subs[taskID]) == 0 {
			delete(h.subs, taskID)
		}
		h.mu.Unlock()
	}
}

// notify 通知某个任务的全部等待者。
func (h *hub) notify(taskID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.subs[taskID] {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// FollowQueue 读消息队列里的进度事件，通知正在等待的调用方。一直运行到 ctx 被取消。
//
// 这条路只负责"快"：事件一到达就提醒正在跟随的调用方。即使消息队列暂时读不到事件
// （比如接入层有多个实例、分区被别的实例读走），调用方也会定时从数据库里补取，不会漏。
func (s *Server) FollowQueue(ctx context.Context, brokers []string) error {
	c, err := queue.NewLiveConsumer(brokers, queue.InstanceGroup("codeyard-gateway"), "codeyard-gateway")
	if err != nil {
		return err
	}
	defer c.Close()
	return c.Run(ctx, []string{queue.TopicEvents}, queue.HandlerFunc(func(_ context.Context, m queue.Message) error {
		var ev events.Event
		if err := json.Unmarshal(m.Value, &ev); err != nil || ev.TaskID == "" {
			s.log.Warn("进度事件无法解析，已跳过", "partition", m.Partition, "offset", m.Offset)
			return nil
		}
		s.hub.notify(ev.TaskID)
		return nil
	}), queue.ConsumeOptions{Logger: s.log})
}

// FollowOptions 是跟随进度事件时两个传输层各自的输出方式。
type FollowOptions struct {
	// Send 输出一条事件。返回错误表示调用方已经断开，不再接收事件。
	Send func(store.TaskEvent) error
	// Idle 每 15 秒没有事件可发时调用一次，可以不设。返回错误表示调用方已经断开。
	// 服务器推送用它发一行注释，让中间的代理和负载均衡器知道这条连接还在用；
	// gRPC 连接靠 HTTP/2 自己的保活机制，不需要它。
	Idle func() error
}

// idleInterval 是两次 Idle 调用之间的间隔。
const idleInterval = 15 * time.Second

// FollowEvents 把一个任务的进度事件按序号依次交给调用方。
//
// after 是调用方已经收到的最后一个序号，从它的下一号开始。每一条进度事件都先存进数据库，
// 这里按序号从数据库里读取；消息队列里收到新事件时立刻来取一次（快），没有通知时每秒取一次（不漏）。
// 数据库暂时读不到事件时不中断，等下一次再取。
//
// 任务已经结束、现有的事件也都发完之后正常返回——调用方据此知道后面不会再有事件。
// 输出返回错误（调用方已经断开）或 ctx 结束时，返回那个错误。
//
// 输出只在这一个方法里被调用，调用它的传输层不需要考虑并发。
func (s *Server) FollowEvents(ctx context.Context, taskID store.ID, after int, opts FollowOptions) error {
	notify, unsubscribe := s.hub.subscribe(string(taskID))
	defer unsubscribe()
	t, err := s.st.GetTask(ctx, taskID)
	if err != nil {
		return InternalError(err)
	}
	// 同一租户同时跟随的事件流有上限（R1）：接入层有多个副本，计数放在 Redis 里全平台共见。
	// Redis 不可用时放行；计数靠每 5 分钟过期的键兜底，进程崩溃漏掉的"退出"最多让计数偏大一小段时间。
	if !s.rc.StreamEnter(ctx, string(t.TenantID), s.cfg.StreamsPerTenant) {
		return ErrRateLimited("同时跟随的进度事件流太多，先断开一些再试")
	}
	defer s.rc.StreamExit(ctx, string(t.TenantID))
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var idle <-chan time.Time
	if opts.Idle != nil {
		t := time.NewTicker(idleInterval)
		defer t.Stop()
		idle = t.C
	}

	last := after
	for {
		// 从数据库里取出还没发过的事件，按序号发出。
		const limit = 500
		batch, err := s.st.ReplayEvents(ctx, taskID, last, limit)
		if err != nil {
			// 数据库暂时不可用：不立即断开，等下一次再试。
			s.log.WarnContext(ctx, "读取进度事件失败", "task", taskID, "err", err)
			batch = nil
		}
		for _, ev := range batch {
			if err := opts.Send(ev); err != nil {
				return err
			}
			last = ev.Seq
		}
		// 任务已经结束、现有的事件也都发完了：调用方不会再收到事件。
		if len(batch) < limit && t.Status.Terminal() {
			return nil
		}
		// 还没结束，或者数据库读失败过：等消息队列的通知或下一次定时检查。
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-notify:
		case <-ticker.C:
			// 定时刷新任务状态：任务结束时没有别的事件通知这里。
			if fresh, err := s.st.GetTask(ctx, taskID); err == nil {
				t = fresh
			}
		case <-idle:
			if err := opts.Idle(); err != nil {
				return err
			}
		}
	}
}

// taskEvents 以服务器推送的方式输出一个任务的进度事件。
//
// 调用方带上 after 参数，表示它已经收到了第几号事件，接口从下一号开始发。
// 每条消息的 id 字段是事件序号，断线重连时把它作为 after 传回来就能接着收，不重复也不遗漏。
// 任务结束、且事件全部发完之后，发出一条 done 事件，然后连接由服务端关闭。
func (s *Server) taskEvents(c *gin.Context) {
	taskID := store.ID(c.Param("id"))
	if _, err := s.ownTask(c.Request.Context(), currentTenant(c), taskID); err != nil {
		respondError(c, err)
		return
	}
	after := 0
	if raw := c.Query("after"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 0 {
			respondError(c, ErrBadRequest("after 必须是非负整数"))
			return
		}
		after = v
	}
	w := c.Writer
	flusher, ok := w.(http.Flusher)
	if !ok {
		respondError(c, InternalError(errors.New("当前连接不支持服务器推送")))
		return
	}
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	err := s.FollowEvents(c.Request.Context(), taskID, after, FollowOptions{
		Send: func(ev store.TaskEvent) error {
			if !writeEvent(w, ev, flusher) {
				// 调用方已经断开。
				return errClientGone
			}
			return nil
		},
		Idle: func() error {
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
				return errClientGone
			}
			flusher.Flush()
			return nil
		},
	})
	if err == nil {
		fmt.Fprint(w, "event: done\ndata: {}\n\n")
		flusher.Flush()
		return
	}
	if !errors.Is(err, errClientGone) && !errors.Is(err, context.Canceled) {
		s.log.WarnContext(c.Request.Context(), "进度事件流中断", "task", taskID, "err", err)
	}
}

// errClientGone 表示调用方已经断开，事件不用再发了。
var errClientGone = errors.New("调用方已经断开")

// writeEvent 按服务器推送的格式写出一条事件。
func writeEvent(w gin.ResponseWriter, ev store.TaskEvent, flusher http.Flusher) bool {
	raw, err := json.Marshal(events.Event{TaskID: string(ev.TaskID), Seq: ev.Seq, Type: events.Type(ev.Type), At: ev.At, Payload: ev.Payload})
	if err != nil {
		return true
	}
	if _, err := fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", ev.Seq, ev.Type, raw); err != nil {
		// 调用方已经断开。
		return false
	}
	flusher.Flush()
	return true
}
