// Package health 给没有对外接口的进程（执行器、计费进程、自动扩缩）提供一个只做健康检查的 HTTP 接口，
// 供部署环境（比如 Kubernetes）的探针调用。
//
//	/healthz  进程还在不在。能应答就算健康。
//	/readyz   能不能开始干活。检查依赖（数据库）是否连得上；进程正在退出时返回"没准备好"。
//
// 环境变量 HEALTH_ADDR 是监听地址，默认 :9090，设为 off 时不提供。
package health

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync/atomic"
	"time"
)

// Options 是健康检查接口的参数。
type Options struct {
	// Addr 是监听地址。
	Addr string
	// Check 检查依赖是否可用，为空时只看进程是否在退出。
	Check func(ctx context.Context) error
	Log   *slog.Logger
	// Service 写进访问日志，区分是哪个进程。
	Service string
}

// stopping 表示进程正在退出：此时探活仍然成功（进程还在收尾），就绪检查失败（不要再给它派活）。
type stopping struct{ v atomic.Bool }

type handler struct {
	stopping atomic.Bool
	check    func(ctx context.Context) error
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/healthz":
		writeText(w, http.StatusOK, "ok")
	case "/readyz":
		if h.stopping.Load() {
			writeText(w, http.StatusServiceUnavailable, "stopping")
			return
		}
		if h.check != nil {
			// 探针的等待时间很短，检查不能拖太久：依赖没有响应时按"没准备好"处理。
			ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
			err := h.check(ctx)
			cancel()
			if err != nil {
				writeText(w, http.StatusServiceUnavailable, err.Error())
				return
			}
		}
		writeText(w, http.StatusOK, "ready")
	default:
		http.NotFound(w, r)
	}
}

func writeText(w http.ResponseWriter, code int, body string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(code)
	_, _ = w.Write([]byte(body + "\n"))
}

// Serve 一直运行到 ctx 被取消，然后关闭接口。Addr 为 off 时不监听，直接返回 nil。
//
// ctx 被取消时先把就绪检查置为失败，再关闭接口：部署环境先看到"没准备好"，之后进程才退出。
// 进程收尾期间探活接口照常成功，不会被当成卡死而强行结束。
func Serve(ctx context.Context, opts Options) error {
	if opts.Addr == "" || opts.Addr == "off" {
		return nil
	}
	log := opts.Log
	if log == nil {
		log = slog.Default()
	}
	h := &handler{check: opts.Check}
	ln, err := net.Listen("tcp", opts.Addr)
	if err != nil {
		return fmt.Errorf("health: 监听 %s: %w", opts.Addr, err)
	}
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ln) }()
	log.InfoContext(ctx, "健康检查接口已启动", "addr", opts.Addr, "service", opts.Service)
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}
	h.stopping.Store(true)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
}
