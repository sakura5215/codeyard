package app

import (
	"context"
	"time"

	"github.com/sakura5215/codeyard/internal/billing"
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
		SessionRoot:     env("SESSION_ROOT", "./data/sessions"),
		WorkspaceTTL:    timeDuration("WORKSPACE_TTL", 24*3600),
		ShutdownGrace:   timeDuration("SHUTDOWN_GRACE", 20),
		LLMBaseURL:      env("LLM_BASE_URL", "http://127.0.0.1:8001/v1"),
		LLMAPIKey:       env("LLM_API_KEY", ""),
		ContextWindow:   envInt("CONTEXT_WINDOW", 32000),
		MaxTurns:        envInt("MAX_TURNS", 80),
		MaxOutputTokens: envInt("MAX_OUTPUT_TOKENS", 4096),
		Toolset:         env("TOOLSET", ""),
	}, st, prod, backend, nil, log)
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
