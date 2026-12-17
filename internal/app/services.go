package app

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/sakura5215/codeyard/internal/autoscaler"
	"github.com/sakura5215/codeyard/internal/billing"
	"github.com/sakura5215/codeyard/internal/cache"
	"github.com/sakura5215/codeyard/internal/deliver"
	"github.com/sakura5215/codeyard/internal/health"
	"github.com/sakura5215/codeyard/internal/queue"
	"github.com/sakura5215/codeyard/internal/store"
	"github.com/sakura5215/codeyard/internal/worker"
)

// Worker 启动 worker 进程，一直运行到 ctx 被取消。
func Worker(ctx context.Context) error {
	log := Logger("worker")
	st, err := store.Open(ctx, RequireDSN(log))
	if err != nil {
		return err
	}
	defer st.Close()
	// 没有对外接口的进程也提供一个健康检查接口，部署环境靠它判断这个进程的状态、要不要给它派活。
	go serveHealth(ctx, log, st)

	brokers := BrokerList()
	prod, err := queue.NewProducer(brokers, "codeyard-worker")
	if err != nil {
		return err
	}
	defer prod.Close()

	backend, err := sandboxBackend(log)
	if err != nil {
		return err
	}
	w := worker.New(worker.Config{
		ID:              env("WORKER_ID", ""),
		KafkaBrokers:    brokers,
		Concurrency:     envInt("WORKER_CONCURRENCY", 4),
		WorkspaceTTL:    timeDuration("WORKSPACE_TTL", 24*3600),
		ShutdownGrace:   timeDuration("SHUTDOWN_GRACE", 20),
		LLMBaseURL:      env("LLM_BASE_URL", "http://127.0.0.1:8001/v1"),
		LLMAPIKey:       env("LLM_API_KEY", ""),
		ContextWindow:   envInt("CONTEXT_WINDOW", 32000),
		MaxTurns:        envInt("MAX_TURNS", 80),
		MaxOutputTokens: envInt("MAX_OUTPUT_TOKENS", 4096),
		// 模型一条回复里最多保留并执行多少个工具调用；超出的不执行也不留在对话里（见 loop 包的 trimToolCalls）。
		MaxToolCallsPerTurn: envInt("MAX_TOOL_CALLS_PER_TURN", 16),
		Toolset:             env("TOOLSET", ""),
		// 子智能体的上限（见 loop 包的 Config）。任务自己不能改它们：一个租户不能靠派出很多子智能体绕过限制。
		MaxConcurrentAgents: envInt("MAX_CONCURRENT_AGENTS", 4),
		MaxAgentTurns:       envInt("MAX_AGENT_TURNS", 30),
		AgentRuntime:        timeDuration("AGENT_RUNTIME_SECONDS", 900),
		// 运行中的任务多久没有更新就认为执行器失联（默认 90 秒）。评测的恢复场景用它缩短等待。
		StuckAfter: timeDuration("WORKER_STUCK_AFTER", 90),
		GitToken:   env("GIT_TOKEN", ""),
		PR:         prProvider(log),
	}, st, prod, backend, nil, log)
	// 共享缓存层（R3 的余额读缓存、R2 的任务状态失效）：REDIS_ADDR 为空时关闭，行为不变。
	if rc := cache.New(env("REDIS_ADDR", ""), log); rc.Enabled() {
		defer rc.Close()
		_ = rc.Ping(ctx)
		w.UseCache(rc)
		log.Info("Redis 缓存已启用", "addr", env("REDIS_ADDR", ""))
	}
	log.Info("worker 已启动", "concurrency", envInt("WORKER_CONCURRENCY", 4))
	return w.Run(ctx)
}

// Billing 启动计费进程，一直运行到 ctx 被取消。
func Billing(ctx context.Context) error {
	log := Logger("billing")
	st, err := store.Open(ctx, RequireDSN(log))
	if err != nil {
		return err
	}
	defer st.Close()
	go serveHealth(ctx, log, st)
	b := billing.New(billing.Config{
		KafkaBrokers:   BrokerList(),
		ReconcileEvery: timeDuration("RECONCILE_EVERY", 600),
	}, st, log)
	log.Info("计费进程已启动")
	return b.Run(ctx)
}

func timeDuration(key string, defSeconds int) time.Duration {
	return time.Duration(envSeconds(key, defSeconds)) * time.Second
}

// prProvider 按环境变量组装创建合并请求的服务。
//
//	GIT_TOKEN            推送交付分支、访问 GitHub API 的凭据；为空时只支持公开仓库，且不创建合并请求
//	PR_PROVIDER=fake     不访问 GitHub，返回可预测的合并请求地址（演示和本地链路测试用）
//
// 没有配置凭据也没有配 fake 时返回 nil：交付只推送分支，合并请求创建失败的原因会记录在任务结果里。
func prProvider(log *slog.Logger) deliver.Provider {
	if env("PR_PROVIDER", "") == "fake" {
		log.Info("合并请求服务使用 fake（不访问 GitHub）")
		return deliver.NewFake()
	}
	if token := env("GIT_TOKEN", ""); token != "" {
		return deliver.NewGitHub(token)
	}
	log.Warn("没有配置 GIT_TOKEN，交付只推送分支，不创建合并请求")
	return nil
}

// Autoscaler 启动自动扩缩进程，一直运行到 ctx 被取消。
//
//	AUTOSCALE_TARGET                要调整的执行器 Deployment 的名字
//	AUTOSCALE_MIN=1、AUTOSCALE_MAX=10  执行器数量的下限和上限
//	AUTOSCALE_INTERVAL=15           多久检查一次（秒）
//	AUTOSCALE_SCALE_DOWN_DELAY=60   任务量低于当前执行器数量多久之后才减少执行器（秒）
//	AUTOSCALE_SCALE_DOWN_WINDOW=300 增加过执行器之后多久之内不减少（秒）
//
// 每个执行器同时执行的任务数与执行器的 WORKER_CONCURRENCY 相同。
func Autoscaler(ctx context.Context) error {
	log := Logger("autoscaler")
	target := env("AUTOSCALE_TARGET", "")
	if target == "" {
		return errors.New("没有配置 AUTOSCALE_TARGET（要调整的执行器 Deployment 的名字）")
	}
	st, err := store.Open(ctx, RequireDSN(log))
	if err != nil {
		return err
	}
	defer st.Close()
	go serveHealth(ctx, log, st)

	scaler, err := autoscaler.NewKubernetes(env("AUTOSCALE_NAMESPACE", ""), target)
	if err != nil {
		return err
	}
	counts := func(ctx context.Context) (int, int, error) {
		queued, running, err := st.ActiveTasks(ctx)
		return queued, running, err
	}
	opts := autoscaler.Options{
		MinReplicas: int32(envInt("AUTOSCALE_MIN", 1)), MaxReplicas: int32(envInt("AUTOSCALE_MAX", 10)),
		Concurrency: envInt("WORKER_CONCURRENCY", 4),
		Interval:    timeDuration("AUTOSCALE_INTERVAL", 15), ScaleDownDelay: timeDuration("AUTOSCALE_SCALE_DOWN_DELAY", 60),
		ScaleDownWindow: timeDuration("AUTOSCALE_SCALE_DOWN_WINDOW", 300),
	}
	log.Info("自动扩缩已启动", "target", target, "min", opts.MinReplicas, "max", opts.MaxReplicas, "concurrency", opts.Concurrency)
	return autoscaler.Run(ctx, log, counts, scaler, opts)
}

// serveHealth 在 HEALTH_ADDR（默认 :9090，off 关闭）上提供健康检查接口：探活只看进程在不在，
// 就绪看数据库连不连得上。进程退出时先变成"没准备好"。
func serveHealth(ctx context.Context, log *slog.Logger, st *store.Store) {
	if err := health.Serve(ctx, health.Options{
		Addr: env("HEALTH_ADDR", ":9090"), Check: st.Ping, Log: log,
	}); err != nil && ctx.Err() == nil {
		log.Error("健康检查接口退出", "err", err)
	}
}
