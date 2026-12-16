package app

import (
	"context"
	"net/http"
	"time"

	"github.com/sakura5215/codeyard/internal/api"
	"github.com/sakura5215/codeyard/internal/cache"
	"github.com/sakura5215/codeyard/internal/grpcapi"
	"github.com/sakura5215/codeyard/internal/queue"
	"github.com/sakura5215/codeyard/internal/store"
)

// Gateway 启动接入层（HTTP 和 gRPC 两种接口），一直运行到 ctx 被取消。
func Gateway(ctx context.Context) error {
	log := Logger("gateway")
	dsn := RequireDSN(log)
	brokers := BrokerList()

	st, err := store.Open(ctx, dsn)
	if err != nil {
		return err
	}
	defer st.Close()

	// 启动时确认三个主题都存在，不存在就创建。副本数由 KAFKA_REPLICATION_FACTOR 指定（默认 1）：
	// 消息队列有多个节点时设为 3，一份消息存三份，坏一个节点不丢数据。
	if err := queue.EnsureTopics(brokers, queue.DefaultTopicSpecs, int16(envInt("KAFKA_REPLICATION_FACTOR", 1))); err != nil {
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
		RateLimitPerMinute:   envInt("RATE_LIMIT_PER_MINUTE", 600),
		StreamsPerTenant:     envInt("STREAMS_PER_TENANT", 50),
	}, log)

	// 共享缓存层（R1–R4）：REDIS_ADDR 为空时整个缓存关闭，行为与不接 Redis 时相同。
	// 连不上只记警告：限流放行、读缓存按未命中处理，靠熔断机制在 Redis 恢复后自动接上。
	if rc := cache.New(env("REDIS_ADDR", ""), log); rc.Enabled() {
		defer rc.Close()
		_ = rc.Ping(ctx)
		srv.UseCache(rc)
		log.Info("Redis 缓存已启用", "addr", env("REDIS_ADDR", ""))
	}

	// 进度事件的实时转发：读消息队列，通知正在等待的连接。连不上消息队列不影响接口启动，
	// 此时进度事件全部由数据库补发。
	followCtx, stopFollow := context.WithCancel(ctx)
	defer stopFollow()
	go func() {
		for followCtx.Err() == nil {
			if err := srv.FollowQueue(followCtx, brokers); err != nil && followCtx.Err() == nil {
				log.Error("读取进度事件失败，稍后重试", "err", err)
				select {
				case <-time.After(3 * time.Second):
				case <-followCtx.Done():
				}
			}
		}
	}()
	go srv.Maintenance(ctx)

	// 同一套业务的两种传输：HTTP（给浏览器和脚本）和 gRPC（给服务端调用方）。它们共用上面的 srv。
	server := &http.Server{Addr: env("GATEWAY_ADDR", ":8080"), Handler: srv.Router(), ReadHeaderTimeout: 10 * time.Second}
	errCh := make(chan error, 1)
	go func() { errCh <- server.ListenAndServe() }()
	log.Info("接入层已启动", "addr", server.Addr, "protocol", "http")
	if addr := env("GRPC_ADDR", ":8081"); addr != "off" {
		go func() {
			errCh <- grpcapi.Serve(ctx, addr, srv, log, grpcapi.Options{Reflection: true})
		}()
		log.Info("接入层已启动", "addr", addr, "protocol", "grpc")
	}
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), ShutdownTimeout)
	defer cancel()
	return server.Shutdown(shutdownCtx)
}
