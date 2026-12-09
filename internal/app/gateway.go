package app

import (
	"context"
	"net/http"
	"time"

	"github.com/sakura5215/codeyard/internal/api"
	"github.com/sakura5215/codeyard/internal/queue"
	"github.com/sakura5215/codeyard/internal/store"
)

// Gateway 启动接入层，一直运行到 ctx 被取消。
func Gateway(ctx context.Context) error {
	log := Logger("gateway")
	dsn := RequireDSN(log)
	brokers := BrokerList()

	st, err := store.Open(ctx, dsn)
	if err != nil {
		return err
	}
	defer st.Close()

	// 启动时确认三个主题都存在，不存在就创建。
	if err := queue.EnsureTopics(brokers, queue.DefaultTopicSpecs, 1); err != nil {
		return err
	}
	prod, err := queue.NewProducer(brokers, "codeyard-gateway")
	if err != nil {
		return err
	}
	defer prod.Close()

	srv := api.New(st, prod, api.Config{
		DefaultModel:         env("DEFAULT_MODEL", ""),
		DefaultSandboxImage:  env("DEFAULT_SANDBOX_IMAGE", ""),
		DefaultMaxRuntimeSec: envSeconds("DEFAULT_MAX_RUNTIME", 900),
		AdminToken:           env("ADMIN_TOKEN", ""),
		EventRetention:       24 * time.Hour,
		// 查询会话时要读会话日志，它由 worker 写在 SESSION_ROOT 下。
		SessionRoot: env("SESSION_ROOT", ""),
	}, log)

	// 进度事件的实时转发：读消息队列，通知正在等待的连接。连不上消息队列不影响接口启动，
	// 此时进度事件全部由数据库补发。
	followCtx, stopFollow := context.WithCancel(ctx)
	defer stopFollow()
	go func() {
		for followCtx.Err() == nil {
			if err := srv.FollowEvents(followCtx, brokers); err != nil && followCtx.Err() == nil {
				log.Error("读取进度事件失败，稍后重试", "err", err)
				select {
				case <-time.After(3 * time.Second):
				case <-followCtx.Done():
				}
			}
		}
	}()
	go srv.Maintenance(ctx)

	server := &http.Server{Addr: env("GATEWAY_ADDR", ":8080"), Handler: srv.Router(), ReadHeaderTimeout: 10 * time.Second}
	errCh := make(chan error, 1)
	go func() { errCh <- server.ListenAndServe() }()
	log.Info("接入层已启动", "addr", server.Addr)
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), ShutdownTimeout)
	defer cancel()
	return server.Shutdown(shutdownCtx)
}
