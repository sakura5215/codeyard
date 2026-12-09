// Package app 负责三个进程的启动装配：从环境变量读配置、连接依赖、启动并处理停止信号。
// cmd 下面的 main 只决定启动哪一个进程。
package app

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// 环境变量：
//
//	MYSQL_DSN        数据库连接串，例如 root:sakura@tcp(127.0.0.1:3307)/codeyard?parseTime=true&charset=utf8mb4&loc=Local
//	                 不写 MYSQL_DSN 时，改用分开的 MYSQL_HOST、MYSQL_USER、MYSQL_PASSWORD、MYSQL_DATABASE（部署在集群上时用这种写法）
//	KAFKA_BROKERS    消息队列地址，多个用逗号分隔，例如 127.0.0.1:9092
//	GATEWAY_ADDR     接入层 HTTP 接口监听地址，默认 :8080
//	GRPC_ADDR        接入层 gRPC 接口监听地址，默认 :8081；设为 off 时不提供 gRPC 接口
//	ADMIN_TOKEN      管理接口口令，为空时管理接口关闭
//	KAFKA_REPLICATION_FACTOR=1  新建主题时每份消息存几个节点，消息队列有多个节点时设为 3
//	HEALTH_ADDR=:9090            执行器、计费进程、自动扩缩的健康检查接口（探活 /healthz、就绪 /readyz），off 关闭
//
// 以下都有默认值：
//
//	DEFAULT_MODEL                 请求里没有指定模型时使用的模型
//	DEFAULT_SANDBOX_IMAGE         默认沙箱镜像
//	DEFAULT_MAX_RUNTIME=900       默认最长运行时间（秒）
//	LLM_BASE_URL                  推理服务地址，例如 http://127.0.0.1:8001/v1
//	LLM_API_KEY                   推理服务的密钥，可以为空
//	SANDBOX=docker|kubernetes|local  worker 使用的沙箱后端，默认 docker；部署在集群上时用 kubernetes；local 只用于开发，不做隔离
//	SANDBOX_IMAGE=codeyard-sandbox  任务镜像（docker build -t codeyard-sandbox deploy/sandbox）
//	SANDBOX_CPUS、SANDBOX_MEMORY   每个任务容器的 CPU、内存上限，不设则不限制
//	SANDBOX_USER                  任务容器运行所用的用户，形如 1000:1000；不设时用 worker 自己的用户
//	SANDBOX_ROOT=./data/workspaces  工作区根目录
//	WORKSPACE_TTL=86400            任务结束后工作区保留的秒数，供用户接着上一次的结果继续；0 表示任务一结束就删除
//	WORKER_CONCURRENCY=4          worker 同时执行的任务数
//	CONTEXT_WINDOW=32000          模型上下文窗口
//	MAX_TURNS=80                  每个任务的轮数上限
//	MAX_OUTPUT_TOKENS=4096        预估一次模型请求花费时假定的最大输出 token 数
//
// 额度按步扣减：worker 在每次请求模型之前按预估花费检查剩余额度，不够就停止任务；
// 请求结束后按实际用量扣减，最多扣到额度上限。
//
// 任务停下来之后（额度用尽、超时、被取消，或者正常完成），用户可以接着上一次的结果继续提要求：
// 同一会话里的任务共用一份对话记录和一个工作区。额度恢复之后平台不会自己重新跑停下的任务。

func env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return def
}

func envInt(key string, def int) int {
	if v, ok := os.LookupEnv(key); ok && strings.TrimSpace(v) != "" {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			return n
		}
	}
	return def
}

func envSeconds(key string, def int) int { return envInt(key, def) }

// BrokerList 读取消息队列地址列表。
func BrokerList() []string {
	raw := env("KAFKA_BROKERS", "127.0.0.1:9092")
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// MySQLDSN 读取数据库连接串。没有配置时返回空串，由调用方决定是否报错。
//
// 两种写法：
//   - MYSQL_DSN：完整的连接串，本机开发时使用（make dev-up 之后见上面的例子）。
//   - MYSQL_HOST、MYSQL_USER、MYSQL_PASSWORD、MYSQL_DATABASE：分开写，部署在 Kubernetes 上时使用。
//     密码由集群从 Secret 里注入，程序在这里把它拼进连接串，配置文件里不出现密码。
func MySQLDSN() string {
	if dsn := env("MYSQL_DSN", ""); dsn != "" {
		return dsn
	}
	host := env("MYSQL_HOST", "")
	if host == "" {
		return ""
	}
	user := env("MYSQL_USER", "root")
	// 没有密码时不写密码部分（写成 ":@" 会被当成空密码，MySQL 对此的判断与"没有密码"不同）。
	var account string
	if password, ok := os.LookupEnv("MYSQL_PASSWORD"); ok && password != "" {
		account = user + ":" + password
	} else {
		account = user
	}
	// 密码里可能出现的特殊字符原样放进连接串：驱动按最后一个 @ 之前的部分解析账号，
	// 只有 @ 本身在密码里时才有歧义，密码放在 Secret 里生成时避开它即可。
	return fmt.Sprintf("%s@tcp(%s)/%s?parseTime=true&charset=utf8mb4&loc=Local", account, host, env("MYSQL_DATABASE", "codeyard"))
}

// Logger 返回统一的日志器。
func Logger(service string) *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: logLevel()})).With("service", service)
}

func logLevel() slog.Level {
	switch strings.ToLower(env("LOG_LEVEL", "info")) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	}
	return slog.LevelInfo
}

// RunSignal 返回一个在进程收到停止信号（Ctrl+C、kill）时被取消的上下文，以及提示"再次按下强制退出"的函数。
func RunSignal() (context.Context, context.CancelFunc) {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	return ctx, cancel
}

// ShutdownTimeout 是进程退出前等待收尾的时间。
const ShutdownTimeout = 10 * time.Second

// RequireDSN 读取数据库连接串，没有配置时让进程退出。
func RequireDSN(log *slog.Logger) string {
	dsn := MySQLDSN()
	if dsn == "" {
		log.Error("没有配置数据库连接串 MYSQL_DSN")
		os.Exit(2)
	}
	return dsn
}

// MustEnv 读一个必须存在的环境变量。
func MustEnv(key string) string {
	v := env(key, "")
	if v == "" {
		slog.Error("缺少必需的环境变量", "key", key)
		os.Exit(2)
	}
	return v
}
