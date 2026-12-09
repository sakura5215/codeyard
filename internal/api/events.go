package api

import (
	"context"
	"encoding/json"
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

// FollowEvents 读消息队列里的进度事件，通知正在等待的连接。一直运行到 ctx 被取消。
//
// 这条路只负责"快"：事件一到达就提醒连接。即使消息队列暂时读不到事件
// （比如接入层有多个实例、分区被别的实例读走），连接也会定时去数据库里补取，不会漏。
func (s *Server) FollowEvents(ctx context.Context, brokers []string) error {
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

// taskEvents 以服务器推送的方式输出一个任务的进度事件。
//
// 调用方带上 after 参数，表示它已经收到了第几号事件，接口从下一号开始发。
// 每条消息的 id 字段是事件序号，断线重连时把它作为 after 传回来就能接着收，不重复也不遗漏。
// 任务结束、且事件全部发完之后，连接由服务端关闭。
func (s *Server) taskEvents(c *gin.Context) {
	t, ok := s.ownTask(c)
	if !ok {
		return
	}
	after := 0
	if raw := c.Query("after"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 0 {
			badRequest(c, "after 必须是非负整数")
			return
		}
		after = v
	}
	w := c.Writer
	flusher, ok := w.(http.Flusher)
	if !ok {
		abort(c, 500, "internal", "当前连接不支持服务器推送")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	notify, unsubscribe := s.hub.subscribe(string(t.ID))
	defer unsubscribe()
	ctx := c.Request.Context()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()

	last := after
	for {
		// 从数据库里取出还没发过的事件，按序号发出。
		const limit = 500
		batch, err := s.st.ReplayEvents(ctx, t.ID, last, limit)
		if err != nil {
			// 数据库暂时不可用：不立即断开，等下一次再试。
			s.log.WarnContext(ctx, "读取进度事件失败", "task", t.ID, "err", err)
			batch = nil
		}
		for _, ev := range batch {
			if !writeEvent(w, ev, flusher) {
				return
			}
			last = ev.Seq
		}
		// 任务已经结束、现有的事件也都发完了：告诉调用方没有更多事件了，然后关闭连接。
		if len(batch) < limit && t.Status.Terminal() {
			fmt.Fprint(w, "event: done\ndata: {}\n\n")
			flusher.Flush()
			return
		}
		// 还没结束，或者数据库读失败过：等消息队列的通知或下一次定时检查。
		select {
		case <-ctx.Done():
			return
		case <-notify:
		case <-ticker.C:
			// 定时刷新任务状态：任务结束时没有别的事件通知这里。
			if fresh, err := s.st.GetTask(ctx, t.ID); err == nil {
				t = fresh
			}
		case <-heartbeat.C:
			// 发一行注释，让中间的代理和负载均衡器知道这条连接还在用。
			fmt.Fprint(w, ": keepalive\n\n")
			flusher.Flush()
		}
	}
}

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
