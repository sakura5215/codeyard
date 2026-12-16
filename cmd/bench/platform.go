package main

// platform 模式：起完整的三进程（gateway、worker、billing），经 HTTP API 提交任务、
// 跟随事件流、等结束，再借 backend.Prepare 复用工作区执行断言。比 direct 模式多采集
// 平台链路指标：受理、排队、运行、全链路耗时，进度事件延迟（p50/p95），计费入账延迟。
//
// 进程由 bench 自己启动（而不是由包装脚本启动），因为恢复场景要在任务运行中杀掉 worker
// 再重启它——bench 必须握着进程句柄。任务结束后 bench 负责停掉三个进程。
// 推理服务（fakellm 或 vLLM）不在其列：它对 bench 是外部的，由 scripts/bench-platform.sh 启动。

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/sakura5215/codeyard/internal/events"
	"github.com/sakura5215/codeyard/internal/harness/sandbox"
	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/store"
)

// platformStats 是 platform 模式在一个任务上多采集的链路指标。
type platformStats struct {
	// TaskID 是平台里的任务标识（工作区目录也按它命名）。
	TaskID string `json:"task_id"`
	// SubmitMS 是受理耗时：提交接口的响应时间（客户端口径）。
	SubmitMS int64 `json:"submit_ms"`
	// QueueMS 是排队耗时：任务开始时间减创建时间。
	QueueMS int64 `json:"queue_ms"`
	// RunMS 是运行耗时：任务结束时间减开始时间。
	RunMS int64 `json:"run_ms"`
	// TotalMS 是全链路耗时：任务结束时间减创建时间。
	TotalMS int64 `json:"total_ms"`
	// Events 是跟随到的进度事件数；EventP50MS、EventP95MS 是事件延迟
	// （事件自带的时间戳与本地收到它的时刻之差）的分位数，本地与平台同机时即链路延迟。
	Events     int   `json:"events"`
	EventP50MS int64 `json:"event_p50_ms"`
	EventP95MS int64 `json:"event_p95_ms"`
	// UsageRows 是账本里这个任务的行数（每次模型请求一行）；Credits 是折算的积分。
	UsageRows int   `json:"usage_rows"`
	Credits   int64 `json:"credits"`
	// BillingLagMS 是计费入账延迟：账本第一行的写入时间减它记录的请求发生时间。
	// 用量为负一表示任务没有产生任何模型请求（或等待入账超时）。
	BillingLagMS int64 `json:"billing_lag_ms"`
}

// recoveryReport 是恢复场景的结果：运行中杀掉 worker，等卡死检测把任务放回队列，
// 由重启的 worker 从会话日志断点续跑，记录每一步的耗时与断言结果。
type recoveryReport struct {
	TaskName string `json:"task_name"`
	TaskID   string `json:"task_id"`
	// KilledRunning 表示击杀时任务确实在运行中；否则场景没有真正成立，原因写进 Notes。
	KilledRunning bool   `json:"killed_running"`
	RequeueMS     int64  `json:"requeue_ms"` // 杀掉 worker 到任务被放回队列
	ResumeMS      int64  `json:"resume_ms"`  // 放回队列到重新开始运行
	TotalMS       int64  `json:"total_ms"`   // 杀掉 worker 到任务结束
	FinalStatus   string `json:"final_status"`
	VerifyPassed  bool   `json:"verify_passed"`
	Notes         string `json:"notes,omitempty"`
}

// runPlatform 跑完整平台链路的评测，并把恢复场景作为它的子场景。
func runPlatform(ctx context.Context, cfg benchConfig, label string, tasks []task, backend sandbox.Backend, logger *slog.Logger) {
	procs := newProcGroup("data/logs")
	// 无论从哪条路径退出（包括收不到任何任务），都停掉自己启动的进程。
	defer procs.stopAll()

	for _, name := range []string{"billing", "worker", "gateway"} {
		if err := procs.start(ctx, cfg.BinDir, name); err != nil {
			fmt.Fprintln(os.Stderr, err)
			procs.dumpLogs()
			os.Exit(1)
		}
	}
	// 等接入层就绪，再等各消费组加入（任务通知发出时还没人听的话，靠补发兜底，但那要等半分钟）。
	if err := waitHealthy(ctx, cfg.BaseURL, 30*time.Second); err != nil {
		fmt.Fprintln(os.Stderr, "接入层没有在期限内就绪：", err)
		procs.dumpLogs()
		os.Exit(1)
	}
	time.Sleep(4 * time.Second)

	p := &platform{baseURL: cfg.BaseURL, key: "", adminToken: os.Getenv("ADMIN_TOKEN"), http: &http.Client{}}
	if err := p.setup(ctx, cfg); err != nil {
		fmt.Fprintln(os.Stderr, "评测环境准备失败：", err)
		procs.dumpLogs()
		os.Exit(1)
	}

	// 会话日志在数据库里，效率统计（session.Analyze）从那里读；读不到时只缺效率数据，不影响跑批。
	var st *store.Store
	if dsn := os.Getenv("MYSQL_DSN"); dsn != "" {
		if opened, err := store.Open(ctx, dsn); err != nil {
			logger.Warn("打开数据库失败，效率统计将缺失", "err", err)
		} else {
			st = opened
			defer st.Close()
		}
	}

	rep := runReport{
		Label: label, Stamp: cfg.Stamp, Mode: cfg.Mode, Model: cfg.Model,
		Sandbox: cfg.SandboxMode, LLMURL: cfg.LLMURL,
		NoCompaction: cfg.NoCompaction, SubAgents: cfg.SubAgents,
		StartedAt: time.Now(),
	}
	runner := &platformRunner{cfg: cfg, p: p, backend: backend, procs: procs, st: st, logger: logger}

	// 任务可以并行提交（-parallel），每个任务独占自己的会话与工作区，互不干扰。
	results := make([]taskResult, len(tasks))
	sem := make(chan struct{}, max(cfg.Parallel, 1))
	var wg sync.WaitGroup
	for i, t := range tasks {
		if ctx.Err() != nil {
			logger.Warn("收到停止信号，剩下的任务不再运行", "remaining", len(tasks)-i)
			break
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(i int, t task) {
			defer wg.Done()
			defer func() { <-sem }()
			results[i] = runner.runTask(ctx, t)
		}(i, t)
	}
	wg.Wait()
	for _, r := range results {
		if r.Name != "" {
			rep.Tasks = append(rep.Tasks, r)
		}
	}

	// 恢复场景：主批结束之后单独做，不影响别的计时。
	if cfg.RecoverTask != "" && ctx.Err() == nil {
		if t, ok := taskByName(tasks, cfg.RecoverTask); ok {
			rr := runner.runRecovery(ctx, t)
			rr.TaskName = t.Name
			rep.Recovery = &rr
		} else {
			logger.Warn("恢复场景的任务不在任务集里，跳过", "task", cfg.RecoverTask)
		}
	}
	rep.DurationMS = time.Since(rep.StartedAt).Milliseconds()

	jsonPath, mdPath, err := rep.write(cfg.OutDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "写报告失败:", err)
		os.Exit(1)
	}
	fmt.Println(rep.renderMarkdown())
	fmt.Printf("报告已写出：%s\n%s\n", jsonPath, mdPath)
}

func taskByName(tasks []task, name string) (task, bool) {
	for _, t := range tasks {
		if t.Name == name {
			return t, true
		}
	}
	return task{}, false
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// platformRunner 把一次跑批里共用的东西放在一起：配置、HTTP 客户端、沙箱、进程组、数据库。
type platformRunner struct {
	cfg     benchConfig
	p       *platform
	backend sandbox.Backend
	procs   *procGroup
	st      *store.Store
	logger  *slog.Logger
}

// runTask 走完整链路跑一个评测任务：提交、跟随事件、等结束、断言、统计。
func (r *platformRunner) runTask(ctx context.Context, t task) taskResult {
	r.logger.InfoContext(ctx, "开始任务", "task", t.Name, "category", t.Category)
	res := taskResult{Name: t.Name, Category: t.Category}

	repoURL := ""
	if !t.EmptyWorkspace {
		origin, err := prepareOrigin(r.cfg, t)
		if err != nil {
			res.RunStatus = "error"
			res.Error = fmt.Sprintf("准备夹具仓库失败: %v", err)
			return res
		}
		repoURL = origin
	}

	maxRuntime := time.Duration(t.MaxRuntimeSec) * time.Second
	if maxRuntime <= 0 {
		maxRuntime = r.cfg.PerTaskTimeout
	}

	// 提交，量受理耗时。
	submitted, taskID, err := r.p.submit(ctx, submitInput{
		idempotencyKey: "bench-" + r.cfg.Stamp + "-" + t.Name,
		instruction:    t.Instruction,
		repoURL:        repoURL,
		model:          r.cfg.Model,
		maxRuntimeSec:  t.MaxRuntimeSec,
		allowSubagents: r.cfg.SubAgents,
	})
	if err != nil {
		res.RunStatus = "error"
		res.Error = fmt.Sprintf("提交任务失败: %v", err)
		return res
	}
	ps := platformStats{TaskID: taskID, SubmitMS: submitted.Milliseconds()}

	// 跟随进度事件，量事件延迟；流在任务结束后由服务端关闭。
	latencies, evCount, followErr := r.p.followEvents(ctx, taskID, maxRuntime+2*time.Minute)
	ps.Events = evCount
	ps.EventP50MS, ps.EventP95MS = percentiles(latencies)
	if followErr != nil {
		r.logger.Warn("跟随事件流中断", "task", t.Name, "err", followErr)
	}

	// 事件流提前断掉时轮询兜底，任务结束为止。
	rec, err := r.p.waitTask(ctx, taskID, maxRuntime+2*time.Minute)
	if err != nil {
		res.RunStatus = "error"
		res.Error = fmt.Sprintf("等待任务结束失败: %v", err)
		res.Platform = &ps
		return res
	}
	res.RunStatus = rec.harnessStatus()
	if rec.LastError != "" {
		res.Error = rec.LastError
	}
	res.Output = truncate(rec.Result.Output, 400)
	if rec.Status == "cancelled" {
		res.RunStatus = "cancelled"
	}
	ps.QueueMS = rec.queueMS()
	ps.RunMS = rec.runMS()
	ps.TotalMS = rec.totalMS()

	// 断言：模型跑完后工作区还在（按会话保留），借用同一个目录执行 verify.sh。
	verified := r.verifySession(ctx, rec.SessionID, repoURL, t)
	res.VerifyPassed, res.VerifyOutput = verified.passed, verified.output

	// 计费：等账本出现这个任务的行，量入账延迟（第一行写入时间减请求发生时间）。
	ps.UsageRows, ps.Credits, ps.BillingLagMS = r.p.waitUsage(ctx, taskID, time.Minute)

	// 效率统计：与 direct 模式同一个出口（session.Analyze），只是日志从数据库读。
	if r.st != nil {
		if entries, err := sessionEntries(ctx, r.st, rec.SessionID); err != nil {
			r.logger.Warn("读取会话日志失败，效率统计缺失", "task", t.Name, "err", err)
		} else if rep, err := session.Analyze(entries); err != nil {
			r.logger.Warn("统计会话日志失败，效率统计缺失", "task", t.Name, "err", err)
		} else {
			res.fillFromReport(rep)
		}
	}
	res.ElapsedMS = ps.RunMS
	res.Platform = &ps
	return res
}

// sessionVerifyResult 是在会话工作区上执行断言的结果。
type sessionVerifyResult struct {
	passed bool
	output string
}

// verifySession 打开（复用）会话的工作区，执行断言，然后按 -keep 决定删掉还是保留。
func (r *platformRunner) verifySession(ctx context.Context, sessionID, repoURL string, t task) sessionVerifyResult {
	ws, err := r.backend.Prepare(ctx, sessionID, sandbox.WorkspaceSpec{
		RepoURL: repoURL, Branch: "codeyard/task", Image: r.cfg.Image,
	})
	if err != nil {
		return sessionVerifyResult{passed: false, output: fmt.Sprintf("打开工作区失败: %v", err)}
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if r.cfg.Keep {
			_ = ws.Release(closeCtx)
		} else {
			_ = ws.Close(closeCtx)
		}
	}()
	passed, output := verifyWorkspace(ctx, ws, t)
	return sessionVerifyResult{passed: passed, output: output}
}

// runRecovery 做恢复场景：提交任务，等它开始运行，杀掉 worker 再重启，
// 记录卡死检测放回队列、重新领取续跑、断言复核各段耗时。
func (r *platformRunner) runRecovery(ctx context.Context, t task) recoveryReport {
	rr := recoveryReport{TaskName: t.Name}
	r.logger.Info("恢复场景开始", "task", t.Name)

	repoURL := ""
	if !t.EmptyWorkspace {
		origin, err := prepareOrigin(r.cfg, t)
		if err != nil {
			rr.Notes = fmt.Sprintf("准备夹具仓库失败: %v", err)
			return rr
		}
		repoURL = origin
	}
	_, taskID, err := r.p.submit(ctx, submitInput{
		idempotencyKey: "bench-" + r.cfg.Stamp + "-recover-" + t.Name,
		instruction:    t.Instruction, repoURL: repoURL,
		model: r.cfg.Model, maxRuntimeSec: t.MaxRuntimeSec, allowSubagents: false,
	})
	if err != nil {
		rr.Notes = fmt.Sprintf("提交任务失败: %v", err)
		return rr
	}
	rr.TaskID = taskID

	// 等任务真正开始运行（不是排队），再等一小会儿让它跑进第一轮模型请求之后。
	running, err := r.p.waitStatus(ctx, taskID, "running", 30*time.Second)
	if err != nil || !running {
		rr.Notes = "任务没有在期限内开始运行，恢复场景未成立"
		return rr
	}
	time.Sleep(2 * time.Second)
	if rec, err := r.p.getTask(ctx, taskID); err != nil || rec.Status != "running" {
		rr.Notes = "击杀前任务已经结束，恢复场景未成立"
		if err == nil {
			rr.FinalStatus = rec.Status
		}
		return rr
	}

	// 杀掉 worker（硬杀，模拟崩溃），立刻重启。任务先要等卡死检测把它放回队列，
	// 等多久取决于 WORKER_STUCK_AFTER（默认 90 秒），这里给足四分钟。
	killedAt := time.Now()
	if err := r.procs.kill("worker"); err != nil {
		rr.Notes = fmt.Sprintf("杀掉 worker 失败: %v", err)
		return rr
	}
	rr.KilledRunning = true
	// 分段耗时先记 -1（未捕获），抓到瞬态再覆盖；总耗时总能量到。
	rr.RequeueMS, rr.ResumeMS = -1, -1
	if err := r.procs.start(ctx, r.cfg.BinDir, "worker"); err != nil {
		rr.Notes = fmt.Sprintf("重启 worker 失败: %v", err)
		return rr
	}
	r.logger.Info("worker 已被杀掉并重启，等卡死检测把任务放回队列", "task", t.Name)

	// 轮询状态迁移：running -> queued（卡死检测）-> running（重新领取）-> 终态。
	// “放回队列到重新领取”往往不到一秒，轮询用 200ms 才赶得上；就算没赶上，
	// 台账的领取次数（attempts）也会记下任务被领过两次——恢复是否真的发生以它为准。
	deadline := time.After(4 * time.Minute)
	phase := "running"
	var requeuedAt, resumedAt time.Time
	var rec taskRecord
	for {
		var err error
		rec, err = r.p.getTask(ctx, taskID)
		if err != nil {
			rr.Notes = fmt.Sprintf("读取任务状态失败: %v", err)
			return rr
		}
		switch {
		case phase == "running" && rec.Status == "queued":
			phase, requeuedAt = "queued", time.Now()
			rr.RequeueMS = requeuedAt.Sub(killedAt).Milliseconds()
			r.logger.Info("任务已被放回队列", "task", t.Name, "after", rr.RequeueMS)
		case phase == "queued" && rec.Status == "running":
			phase, resumedAt = "resumed", time.Now()
			rr.ResumeMS = resumedAt.Sub(requeuedAt).Milliseconds()
			r.logger.Info("任务已被重启的 worker 重新领取", "task", t.Name, "after", rr.ResumeMS)
		}
		if rec.terminal() {
			break
		}
		select {
		case <-ctx.Done():
			rr.Notes = "收到停止信号"
			return rr
		case <-deadline:
			rr.Notes = "恢复场景超时：任务在四分钟内没有结束"
			return rr
		case <-time.After(200 * time.Millisecond):
		}
	}
	rr.FinalStatus = rec.Status
	rr.TotalMS = time.Since(killedAt).Milliseconds()
	if rec.Attempts >= 2 {
		// 台账记着这个任务被领取了两次：放回队列与续跑都真正发生了。
		if phase == "running" {
			// 轮询没赶上中间的瞬态（窗口短于轮询间隔），分段耗时缺一段，总耗时不受影响。
			rr.Notes = "任务按预期被放回队列并续跑（台账领取两次）；中间瞬态短于轮询间隔，分段耗时未捕获"
			r.logger.Info("恢复完成，中间瞬态未被轮询捕获", "task", t.Name, "total_ms", rr.TotalMS)
		} else {
			r.logger.Info("恢复完成", "task", t.Name, "requeue_ms", rr.RequeueMS, "resume_ms", rr.ResumeMS, "total_ms", rr.TotalMS)
		}
	} else {
		// 只被领取过一次就到了终态：任务在击杀生效前已经自己结束，场景没有真正演练到续跑。
		rr.Notes = "worker 被杀时任务已经结束（台账只领取过一次），续跑未发生"
	}
	verified := r.verifySession(ctx, rec.SessionID, repoURL, t)
	rr.VerifyPassed = verified.passed
	if !verified.passed {
		rr.Notes = "断言输出（截尾）：" + verified.output
	}
	return rr
}

// sessionEntries 从数据库读一个会话的日志条目（效率统计用）。
func sessionEntries(ctx context.Context, st *store.Store, sessionID string) ([]session.Entry, error) {
	sess, err := session.Open(ctx, st.Log(sessionID))
	if err != nil {
		return nil, err
	}
	defer sess.Close()
	return sess.Entries()
}

// ---------------------------------------------------------------- 进程管理

// procGroup 管理 bench 启动的三个进程：启动、杀掉、重启、退出时统一收尾。
// 日志各写各的文件（data/logs/bench-<名字>.log），出错时把尾部打出来帮助定位。
type procGroup struct {
	logDir string
	mu     sync.Mutex
	procs  map[string]*osProc
}

type osProc struct {
	name    string
	logPath string
	logf    *os.File
	cmd     *exec.Cmd
}

func newProcGroup(logDir string) *procGroup {
	return &procGroup{logDir: logDir, procs: map[string]*osProc{}}
}

// start 启动一个进程。它的环境变量继承 bench 自己的（由包装脚本装配好）。
func (g *procGroup) start(ctx context.Context, binDir, name string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := os.MkdirAll(g.logDir, 0o755); err != nil {
		return err
	}
	// 已在运行时先等它退出（重启场景由调用方先 kill）。
	if p, ok := g.procs[name]; ok && p.cmd != nil {
		_ = p.cmd.Wait()
	}
	logPath := filepath.Join(g.logDir, "bench-"+name+".log")
	logf, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("打开日志文件 %s: %w", logPath, err)
	}
	bin := filepath.Join(binDir, name)
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	cmd := exec.Command(bin)
	cmd.Stdout, cmd.Stderr = logf, logf
	if err := cmd.Start(); err != nil {
		logf.Close()
		return fmt.Errorf("启动 %s: %w", name, err)
	}
	g.procs[name] = &osProc{name: name, logPath: logPath, logf: logf, cmd: cmd}
	return nil
}

// kill 硬杀一个进程（模拟崩溃，不走优雅退出），等它退出后才返回。
func (g *procGroup) kill(name string) error {
	g.mu.Lock()
	p, ok := g.procs[name]
	g.mu.Unlock()
	if !ok || p.cmd == nil {
		return fmt.Errorf("进程 %s 没有在运行", name)
	}
	if p.cmd.Process == nil {
		return fmt.Errorf("进程 %s 没有进程句柄", name)
	}
	if err := p.cmd.Process.Kill(); err != nil {
		return err
	}
	_ = p.cmd.Wait()
	g.mu.Lock()
	p.cmd = nil
	g.mu.Unlock()
	return nil
}

// stopAll 结束全部进程，bench 退出前调用。
func (g *procGroup) stopAll() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, p := range g.procs {
		if p.cmd != nil && p.cmd.Process != nil {
			_ = p.cmd.Process.Kill()
			_ = p.cmd.Wait()
		}
		if p.logf != nil {
			p.logf.Close()
		}
	}
}

// dumpLogs 把各进程日志的尾部打出来，用于启动失败时定位。
func (g *procGroup) dumpLogs() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, p := range g.procs {
		data, err := os.ReadFile(p.logPath)
		if err != nil {
			continue
		}
		lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
		if len(lines) > 15 {
			lines = lines[len(lines)-15:]
		}
		fmt.Fprintf(os.Stderr, "== %s 的日志尾部 ==\n%s\n\n", p.name, strings.Join(lines, "\n"))
	}
}

// ---------------------------------------------------------------- 平台 HTTP 客户端

// platform 是接入层 HTTP API 的最小客户端。
type platform struct {
	baseURL    string
	key        string
	adminToken string
	http       *http.Client
}

// setup 设置评测要用的模型单价，并开一个额度充足的租户，拿到它的密钥。
func (p *platform) setup(ctx context.Context, cfg benchConfig) error {
	if p.adminToken == "" {
		return errors.New("没有设置 ADMIN_TOKEN，无法开租户")
	}
	prices := map[string]int{"prompt_per_million": 2000, "cached_per_million": 200, "completion_per_million": 6000}
	body, _ := json.Marshal(map[string]any{"model": cfg.Model,
		"prompt_per_million": prices["prompt_per_million"], "cached_per_million": prices["cached_per_million"],
		"completion_per_million": prices["completion_per_million"]})
	if _, err := p.admin(ctx, "POST", "/v1/admin/prices", body); err != nil {
		return fmt.Errorf("设置模型单价失败: %w", err)
	}
	body, _ = json.Marshal(map[string]any{"name": "bench-" + cfg.Stamp, "quota_limit": 1_000_000})
	raw, err := p.admin(ctx, "POST", "/v1/admin/tenants", body)
	if err != nil {
		return fmt.Errorf("创建租户失败: %w", err)
	}
	var created struct {
		APIKey struct {
			Secret string `json:"secret"`
		} `json:"api_key"`
	}
	if err := json.Unmarshal(raw, &created); err != nil || created.APIKey.Secret == "" {
		return fmt.Errorf("租户回答里没有密钥: %s", truncate(string(raw), 200))
	}
	p.key = created.APIKey.Secret
	return nil
}

func (p *platform) admin(ctx context.Context, method, path string, body []byte) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, p.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-Admin-Token", p.adminToken)
	req.Header.Set("Content-Type", "application/json")
	return p.do(req)
}

// submitInput 是提交一个评测任务需要的全部输入。
type submitInput struct {
	idempotencyKey string
	instruction    string
	repoURL        string
	model          string
	maxRuntimeSec  int
	allowSubagents bool
}

// submit 提交一个任务，返回受理耗时与任务标识。
func (p *platform) submit(ctx context.Context, in submitInput) (time.Duration, string, error) {
	batch := map[string]any{"model": in.model, "allow_subagents": in.allowSubagents}
	if in.maxRuntimeSec > 0 {
		batch["max_runtime_seconds"] = in.maxRuntimeSec
	}
	body, _ := json.Marshal(map[string]any{
		"batch": batch,
		"tasks": []map[string]string{{
			"idempotency_key": in.idempotencyKey,
			"repo_url":        in.repoURL,
			"instruction":     in.instruction,
		}},
	})
	started := time.Now()
	req, err := http.NewRequestWithContext(ctx, "POST", p.baseURL+"/v1/tasks", bytes.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Authorization", "Bearer "+p.key)
	req.Header.Set("Content-Type", "application/json")
	raw, err := p.do(req)
	if err != nil {
		return time.Since(started), "", err
	}
	var out struct {
		Tasks []struct {
			ID string `json:"id"`
		} `json:"tasks"`
	}
	if err := json.Unmarshal(raw, &out); err != nil || len(out.Tasks) == 0 || out.Tasks[0].ID == "" {
		return time.Since(started), "", fmt.Errorf("提交回答里没有任务标识: %s", truncate(string(raw), 200))
	}
	return time.Since(started), out.Tasks[0].ID, nil
}

// taskRecord 是任务台账里跑批关心的字段。
type taskRecord struct {
	ID        string `json:"id"`
	SessionID string `json:"session_id"`
	Status    string `json:"status"`
	// Result 是 worker 写入的执行结果，取主循环的输出与结束方式。
	Result struct {
		Output string `json:"output"`
		Status string `json:"status"`
	} `json:"result"`
	LastError  string     `json:"last_error"`
	Attempts   int        `json:"attempts"`
	CreatedAt  time.Time  `json:"created_at"`
	StartedAt  *time.Time `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at"`
}

func (t taskRecord) terminal() bool {
	switch t.Status {
	case "succeeded", "failed", "cancelled":
		return true
	}
	return false
}

func (t taskRecord) harnessStatus() string {
	if t.Result.Status != "" {
		return t.Result.Status
	}
	return t.Status
}

func (t taskRecord) queueMS() int64 {
	if t.StartedAt == nil {
		return 0
	}
	return t.StartedAt.Sub(t.CreatedAt).Milliseconds()
}

func (t taskRecord) runMS() int64 {
	if t.StartedAt == nil || t.FinishedAt == nil {
		return 0
	}
	return t.FinishedAt.Sub(*t.StartedAt).Milliseconds()
}

func (t taskRecord) totalMS() int64 {
	if t.FinishedAt == nil {
		return 0
	}
	return t.FinishedAt.Sub(t.CreatedAt).Milliseconds()
}

// getTask 读一个任务的台账。
func (p *platform) getTask(ctx context.Context, taskID string) (taskRecord, error) {
	var rec taskRecord
	req, err := http.NewRequestWithContext(ctx, "GET", p.baseURL+"/v1/tasks/"+taskID, nil)
	if err != nil {
		return rec, err
	}
	req.Header.Set("Authorization", "Bearer "+p.key)
	raw, err := p.do(req)
	if err != nil {
		return rec, err
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		return rec, fmt.Errorf("解析任务台账: %w", err)
	}
	return rec, nil
}

// waitStatus 轮询直到任务出现指定状态或超时。
func (p *platform) waitStatus(ctx context.Context, taskID, want string, limit time.Duration) (bool, error) {
	deadline := time.Now().Add(limit)
	for {
		rec, err := p.getTask(ctx, taskID)
		if err != nil {
			return false, err
		}
		if rec.Status == want || rec.terminal() {
			return rec.Status == want, nil
		}
		if time.Now().After(deadline) {
			return false, nil
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// waitTask 轮询直到任务结束，返回最终台账。
func (p *platform) waitTask(ctx context.Context, taskID string, limit time.Duration) (taskRecord, error) {
	deadline := time.Now().Add(limit)
	for {
		rec, err := p.getTask(ctx, taskID)
		if err != nil {
			return rec, err
		}
		if rec.terminal() {
			return rec, nil
		}
		if time.Now().After(deadline) {
			return rec, fmt.Errorf("任务 %s 在 %s 内没有结束（状态 %s）", taskID, limit, rec.Status)
		}
		select {
		case <-ctx.Done():
			return rec, ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// followEvents 跟随一个任务的进度事件流，返回每条事件的延迟（毫秒）与事件总数。
//
// 事件自带时间戳（worker 里创建它的时刻），本地收到它的时刻减去它即链路延迟。
// 流在任务结束、事件发完之后由服务端以 done 收尾并断开。
func (p *platform) followEvents(ctx context.Context, taskID string, limit time.Duration) ([]int64, int, error) {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", p.baseURL+"/v1/tasks/"+taskID+"/events", nil)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Authorization", "Bearer "+p.key)
	resp, err := p.http.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, 0, fmt.Errorf("事件流接口返回 %d", resp.StatusCode)
	}
	var latencies []int64
	count := 0
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	eventType := ""
	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case strings.HasPrefix(line, "event:"):
			eventType = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		case strings.HasPrefix(line, "data:"):
			data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			if eventType == "done" {
				return latencies, count, nil
			}
			var ev events.Event
			if err := json.Unmarshal([]byte(data), &ev); err != nil || ev.TaskID == "" {
				continue
			}
			count++
			if !ev.At.IsZero() {
				latencies = append(latencies, time.Since(ev.At).Milliseconds())
			}
		}
	}
	return latencies, count, scanner.Err()
}

// waitUsage 轮询账本直到这个任务的第一行出现，返回行数、总积分与入账延迟
// （第一行的写入时间减它记录的请求发生时间）。没有产生模型请求或超时时报 -1。
func (p *platform) waitUsage(ctx context.Context, taskID string, limit time.Duration) (rows int, credits int64, lagMS int64) {
	deadline := time.Now().Add(limit)
	for {
		var view struct {
			Entries []struct {
				ID         int64     `json:"id"`
				Credits    int64     `json:"credits"`
				OccurredAt time.Time `json:"occurred_at"`
				CreatedAt  time.Time `json:"created_at"`
			} `json:"entries"`
			// Credits 是这些用量一共折算的积分（Total 是 token 用量，不是积分）。
			Credits int64 `json:"credits"`
		}
		req, err := http.NewRequestWithContext(ctx, "GET", p.baseURL+"/v1/tasks/"+taskID+"/usage", nil)
		if err == nil {
			req.Header.Set("Authorization", "Bearer "+p.key)
			raw, err := p.do(req)
			if err == nil {
				if json.Unmarshal(raw, &view) == nil && len(view.Entries) > 0 {
					first := view.Entries[0]
					return len(view.Entries), view.Credits, first.CreatedAt.Sub(first.OccurredAt).Milliseconds()
				}
			}
		}
		if time.Now().After(deadline) {
			return len(view.Entries), view.Credits, -1
		}
		select {
		case <-ctx.Done():
			return 0, 0, -1
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (p *platform) do(req *http.Request) ([]byte, error) {
	resp, err := p.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("接口 %s 返回 %d: %s", req.URL.Path, resp.StatusCode, truncate(string(raw), 200))
	}
	return raw, nil
}

func waitHealthy(ctx context.Context, baseURL string, limit time.Duration) error {
	deadline := time.Now().Add(limit)
	client := &http.Client{Timeout: 2 * time.Second}
	for {
		req, err := http.NewRequestWithContext(ctx, "GET", baseURL+"/healthz", nil)
		if err == nil {
			if resp, err := client.Do(req); err == nil {
				resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					return nil
				}
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s/healthz 在 %s 内没有就绪", baseURL, limit)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// percentiles 返回延迟列表的 p50 与 p95（毫秒）。
func percentiles(v []int64) (p50, p95 int64) {
	if len(v) == 0 {
		return 0, 0
	}
	s := append([]int64(nil), v...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	p50 = s[len(s)*50/100]
	p95 = s[len(s)*95/100]
	if len(s) == 1 {
		return s[0], s[0]
	}
	return p50, p95
}
