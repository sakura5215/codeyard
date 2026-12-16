// 命令 bench 是评测与指标的跑批入口（设计见《CodeYard_架构设计.md》2.11 节）。
//
// 直调模式：跳过队列与接入层，直接装配 harness 跑任务集，结束后在沙箱里执行断言，
// 从会话日志统计效率。适合快速出成功率与 token 数字。
//
//	用法：go run ./cmd/bench -mode direct -model fake-coder -llm http://127.0.0.1:8001/v1
//	包装脚本（起 fakellm 再跑）：bash scripts/bench-direct.sh
//
// 对比两份报告（JSON）：
//
//	go run ./cmd/bench compare evals/results/base.json evals/results/new.json
//
// platform 模式（起三进程走完整链路，采集受理/排队/事件延迟/计费滞后与恢复场景）：
//
//	包装脚本（起 fakellm、装配环境变量再跑 bench）：bash scripts/bench-platform.sh
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/sakura5215/codeyard/internal/harness/sandbox"
)

// benchConfig 是一次跑批的全部参数。
type benchConfig struct {
	Mode                string
	TasksDir            string
	Model               string
	LLMURL              string
	SandboxMode         string
	Image               string
	Workspaces          string
	OutDir              string
	PerTaskTimeout      time.Duration
	NoCompaction        bool
	SubAgents           bool
	Keep                bool
	Stamp               string
	ContextWindow       int
	MaxTurns            int
	MaxOutputTokens     int
	MaxToolCallsPerTurn int

	// platform 模式专用
	BaseURL     string
	BinDir      string
	Parallel    int
	RecoverTask string
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "compare" {
		runCompare(os.Args[2:])
		return
	}
	var (
		mode     = flag.String("mode", "direct", "direct（直调 harness）或 platform（走完整平台链路）")
		tasksDir = flag.String("tasks", "evals/tasks", "评测任务集目录")
		filter   = flag.String("filter", "", "只跑名字包含这个子串的任务")
		model    = flag.String("model", "fake-coder", "模型名")
		llmURL   = flag.String("llm", "http://127.0.0.1:8001/v1", "推理服务地址")
		sbx      = flag.String("sandbox", "docker", "沙箱后端：docker 或 local（local 无隔离，只限开发）")
		image    = flag.String("sandbox-image", "codeyard-sandbox", "任务镜像（docker 后端）")
		wsRoot   = flag.String("workspaces", "./data/bench", "direct 模式：工作区与夹具仓库的根目录；platform 模式：必须与 worker 的 SANDBOX_ROOT 一致")
		outDir   = flag.String("out", "evals/results", "报告与会话日志的输出目录")
		perTask  = flag.Duration("timeout", 10*time.Minute, "单个任务的最长运行时间（task.json 里另有配置时以其为准）")
		noComp   = flag.Bool("no-compaction", false, "关闭上下文压缩（对比实验：按期压缩与超窗补救一起关）")
		subagent = flag.Bool("subagents", false, "允许模型派出子智能体")
		keep     = flag.Bool("keep", false, "保留工作区（默认任务结束即删除，便于排查时保留现场）")
		label    = flag.String("label", "", "这次跑批的标签（报告文件名的一部分），默认按时间生成")
		window   = flag.Int("context-window", 0, "上下文窗口大小，0 用主循环默认值")
		maxTurns = flag.Int("max-turns", 0, "轮数上限，0 用主循环默认值")
		maxOut   = flag.Int("max-output-tokens", 0, "预估花费时假定的最大输出 token 数，0 用默认值")
		maxCalls = flag.Int("max-tool-calls", 0, "一条回复最多保留的工具调用数，0 用默认值")

		baseURL   = flag.String("base-url", "http://127.0.0.1:8080", "platform 模式：接入层地址")
		binDir    = flag.String("bin-dir", "./bin", "platform 模式：gateway/worker/billing 可执行文件所在目录")
		parallel  = flag.Int("parallel", 1, "platform 模式：并行提交的任务数")
		recoverIn = flag.String("recover-task", "smoke-hello", "platform 模式：恢复场景用的任务名，空串关闭该场景")
	)
	flag.Parse()

	cfg := benchConfig{
		Mode: *mode, TasksDir: *tasksDir, Model: *model, LLMURL: *llmURL,
		SandboxMode: *sbx, Image: *image, Workspaces: *wsRoot, OutDir: *outDir,
		PerTaskTimeout: *perTask, NoCompaction: *noComp, SubAgents: *subagent, Keep: *keep,
		Stamp:         time.Now().Format("20060102-150405"),
		ContextWindow: *window, MaxTurns: *maxTurns, MaxOutputTokens: *maxOut, MaxToolCallsPerTurn: *maxCalls,
		BaseURL: *baseURL, BinDir: *binDir, Parallel: *parallel, RecoverTask: *recoverIn,
	}
	cfgLabel := *label
	if cfgLabel == "" {
		cfgLabel = fmt.Sprintf("%s-%s-%s", cfg.Stamp, cfg.Mode, cfg.Model)
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	tasks, err := loadTasks(cfg.TasksDir, *filter)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if len(tasks) == 0 {
		fmt.Fprintln(os.Stderr, "任务集为空：检查 -tasks 指向的目录")
		os.Exit(1)
	}

	// 沙箱后端的工作区根目录：direct 模式自己管自己的（根目录下的 ws 子目录）；
	// platform 模式必须与 worker 的 SANDBOX_ROOT 完全一致——断言要打开 worker 留下的那个工作区。
	sandboxRoot := filepath.Join(cfg.Workspaces, "ws")
	if cfg.Mode == "platform" {
		sandboxRoot = cfg.Workspaces
	}
	var backend sandbox.Backend
	switch cfg.SandboxMode {
	case "docker":
		if err := os.MkdirAll(sandboxRoot, 0o755); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		backend = sandbox.NewDockerBackend(sandbox.DockerOptions{Image: cfg.Image, WorkDir: sandboxRoot})
	case "local":
		backend = sandbox.NewLocalBackend(sandboxRoot)
	default:
		fmt.Fprintf(os.Stderr, "-sandbox 只能是 docker 或 local，实际是 %q\n", cfg.SandboxMode)
		os.Exit(1)
	}

	switch cfg.Mode {
	case "direct":
		runDirect(ctx, cfg, cfgLabel, tasks, backend, logger)
	case "platform":
		runPlatform(ctx, cfg, cfgLabel, tasks, backend, logger)
	default:
		fmt.Fprintf(os.Stderr, "-mode %q 尚未实现，当前有 direct 和 platform\n", cfg.Mode)
		os.Exit(1)
	}
}

// runDirect 跑完整套任务并写出报告。
func runDirect(ctx context.Context, cfg benchConfig, label string, tasks []task, backend sandbox.Backend, logger *slog.Logger) {
	started := time.Now()
	rep := runReport{
		Label: label, Stamp: cfg.Stamp, Mode: cfg.Mode, Model: cfg.Model,
		Sandbox: cfg.SandboxMode, LLMURL: cfg.LLMURL,
		NoCompaction: cfg.NoCompaction, SubAgents: cfg.SubAgents,
		StartedAt: started,
	}
	for _, t := range tasks {
		if ctx.Err() != nil {
			logger.Warn("收到停止信号，剩下的任务不再运行", "remaining", len(tasks)-len(rep.Tasks))
			break
		}
		rep.Tasks = append(rep.Tasks, runDirectTask(ctx, cfg, t, backend, logger))
	}
	rep.DurationMS = time.Since(started).Milliseconds()

	jsonPath, mdPath, err := rep.write(cfg.OutDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "写报告失败:", err)
		os.Exit(1)
	}
	fmt.Println(rep.renderMarkdown())
	fmt.Printf("报告已写出：%s\n%s\n", jsonPath, mdPath)
}

// runCompare 加载两份报告并打印对比表。
func runCompare(args []string) {
	fs := flag.NewFlagSet("compare", flag.ExitOnError)
	_ = fs.Parse(args)
	rest := fs.Args()
	if len(rest) != 2 {
		fmt.Fprintln(os.Stderr, "用法：bench compare <基线.json> <新报告.json>")
		os.Exit(1)
	}
	a, err := readReport(rest[0])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	b, err := readReport(rest[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(compareReports(a, b))
}

func readReport(path string) (runReport, error) {
	var r runReport
	raw, err := os.ReadFile(path)
	if err != nil {
		return r, err
	}
	if err := json.Unmarshal(raw, &r); err != nil {
		return r, fmt.Errorf("解析 %s: %w", path, err)
	}
	return r, nil
}
