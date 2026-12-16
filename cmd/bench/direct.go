package main

import (
	"context"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/sakura5215/codeyard/internal/events"
	"github.com/sakura5215/codeyard/internal/harness/loop"
	"github.com/sakura5215/codeyard/internal/harness/sandbox"
	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/harness/tools"
	"github.com/sakura5215/codeyard/internal/llm"
)

// runDirectTask 在 direct 模式下跑一个评测任务：起 harness、运行、断言、统计。
//
// 会话标识带上这次跑批的时间戳，工作区和日志都不与以前的跑批混用。
func runDirectTask(ctx context.Context, cfg benchConfig, t task, backend sandbox.Backend, logger *slog.Logger) taskResult {
	logger.InfoContext(ctx, "开始任务", "task", t.Name, "category", t.Category)
	res := taskResult{Name: t.Name, Category: t.Category}
	sessionID := fmt.Sprintf("bench-%s-%s", t.Name, cfg.Stamp)

	// 夹具仓库整理成可克隆的 git 仓库（空仓库任务跳过）。
	repoURL := ""
	if !t.EmptyWorkspace {
		origin, err := prepareOrigin(cfg, t)
		if err != nil {
			res.RunStatus = "error"
			res.Error = fmt.Sprintf("准备夹具仓库失败: %v", err)
			return res
		}
		repoURL = origin
	}

	ws, err := backend.Prepare(ctx, sessionID, sandbox.WorkspaceSpec{
		RepoURL: repoURL, Branch: "codeyard/task", Image: cfg.Image,
	})
	if err != nil {
		res.RunStatus = "error"
		res.Error = fmt.Sprintf("准备工作区失败: %v", err)
		return res
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if cfg.Keep {
			_ = ws.Release(closeCtx)
		} else {
			_ = ws.Close(closeCtx)
		}
	}()

	sessStore, err := newFileSessionStore(filepath.Join(cfg.OutDir, "sessions", sessionID+".jsonl"))
	if err != nil {
		res.RunStatus = "error"
		res.Error = fmt.Sprintf("打开会话日志失败: %v", err)
		return res
	}
	sess, err := session.Open(ctx, sessStore)
	if err != nil {
		res.RunStatus = "error"
		res.Error = fmt.Sprintf("打开会话日志失败: %v", err)
		return res
	}
	defer sess.Close()

	reg := tools.NewRegistry()
	if err := tools.RegisterBuiltin(reg); err != nil {
		res.RunStatus = "error"
		res.Error = fmt.Sprintf("登记工具失败: %v", err)
		return res
	}
	if cfg.SubAgents {
		if err := loop.RegisterAgentTools(reg); err != nil {
			res.RunStatus = "error"
			res.Error = fmt.Sprintf("登记工具失败: %v", err)
			return res
		}
	}

	provider := llm.WithRetry(
		llm.NewOpenAICompatible(cfg.Model, cfg.LLMURL, "", llm.HTTPOptions{}), llm.RetryOptions{})

	// 事件只用来打进度，评测数据全部来自会话日志（session.Analyze），两条路互不干扰。
	var lastTurn int
	sink := events.SinkFunc(func(_ context.Context, ev events.Event) error {
		switch ev.Type {
		case events.TypeTurnStarted:
			lastTurn++
			logger.InfoContext(ctx, "任务进行中", "task", t.Name, "turn", lastTurn)
		case events.TypeRunFinished, events.TypeRunStopped, events.TypeRunFailed, events.TypeRunCancelled:
			logger.InfoContext(ctx, "运行结束", "task", t.Name, "event", string(ev.Type))
		}
		return nil
	})

	maxRuntime := time.Duration(t.MaxRuntimeSec) * time.Second
	if maxRuntime <= 0 {
		maxRuntime = cfg.PerTaskTimeout
	}
	h := loop.New(loop.Config{
		Model: cfg.Model, MaxRuntime: maxRuntime,
		ContextWindow: cfg.ContextWindow, MaxTurns: cfg.MaxTurns, MaxOutputTokens: cfg.MaxOutputTokens,
		MaxToolCallsPerTurn: cfg.MaxToolCallsPerTurn,
		DisableCompaction:   cfg.NoCompaction,
	}, provider, reg, sink, loop.Options{
		SubAgents: cfg.SubAgents,
		Logger:    logger,
	})

	runRes, runErr := h.Start(ctx, sessionID, sess, ws, session.StartPayload{
		TaskID: sessionID, Instruction: t.Instruction, Model: cfg.Model,
		RepoURL: repoURL, BaseBranch: "",
	})
	if runErr != nil {
		res.RunStatus = "error"
		res.Error = runErr.Error()
	} else {
		res.RunStatus = string(runRes.Status)
		if runRes.Err != nil {
			res.Error = runRes.Err.Error()
		}
		res.Output = truncate(runRes.Output, 400)
	}

	// 断言：verify/ 下的文件拷进工作区，在沙箱里执行 verify.sh。
	res.VerifyPassed, res.VerifyOutput = verifyWorkspace(ctx, ws, t)

	// 效率统计：全部来自会话日志。
	if entries, err := sess.Entries(); err != nil {
		if res.Error == "" {
			res.Error = fmt.Sprintf("读取会话日志失败: %v", err)
		}
	} else if rep, err := session.Analyze(entries); err != nil {
		if res.Error == "" {
			res.Error = fmt.Sprintf("统计会话日志失败: %v", err)
		}
	} else {
		res.fillFromReport(rep)
	}
	return res
}

// fillFromReport 把 session.Analyze 的统计填进结果。
func (t *taskResult) fillFromReport(rep session.Report) {
	t.Turns = rep.Turns
	t.PromptTokens = rep.Total.PromptTokens
	t.CompletionTok = rep.Total.CompletionTokens
	t.CachedTokens = rep.Total.CachedTokens
	t.CachedRatio = rep.CachedRatio
	t.Compactions = rep.Compactions
	t.TokensSaved = rep.PromptTokensSaved
	t.ContextPeak = rep.ContextPeak
	t.ContextWindow = rep.ContextWindow
	t.ToolCalls = rep.ToolCalls
	t.ElapsedMS = rep.Elapsed.Milliseconds()
	if len(rep.Agents) > 0 {
		t.AgentTurns = map[string]int{}
		for name, u := range rep.Agents {
			t.AgentTurns[name] = u.Turns
		}
	}
}

// verifyWorkspace 把断言文件写进工作区并运行 verify.sh。退出码 0 即通过。
//
// 断言文件在任务结束后才进入工作区：模型运行期间看不到也改不了它们。
func verifyWorkspace(ctx context.Context, ws sandbox.Workspace, t task) (bool, string) {
	if err := copyDirIntoWorkspace(ctx, ws, t.VerifyPath()); err != nil {
		return false, fmt.Sprintf("复制断言文件失败: %v", err)
	}
	out, err := ws.Run(ctx, "bash verify.sh", sandbox.RunOptions{Timeout: 2 * time.Minute})
	passed := err == nil && out.ExitCode == 0
	output := strings.TrimSpace(out.Stdout)
	if out.Stderr != "" {
		if output != "" {
			output += "\n"
		}
		output += strings.TrimSpace(out.Stderr)
	}
	return passed, truncate(output, 1000)
}

// copyDirIntoWorkspace 把 src 目录下的全部文件（含子目录）按相对路径写进工作区。
func copyDirIntoWorkspace(ctx context.Context, ws sandbox.Workspace, src string) error {
	return filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return ws.WriteFile(ctx, filepath.ToSlash(rel), data)
	})
}

// prepareOrigin 把夹具仓库整理成一个可克隆的 git 仓库，返回它的路径。
//
// 夹具在任务集里是普通文件（不是嵌套的 git 仓库，避免外层仓库出现 gitlink）；
// 每次跑批在这里临时 init + commit 一份，克隆给沙箱。仓库很小，成本可忽略。
func prepareOrigin(cfg benchConfig, t task) (string, error) {
	dst := filepath.Join(cfg.Workspaces, "origins", t.Name)
	if err := os.RemoveAll(dst); err != nil {
		return "", err
	}
	if err := os.MkdirAll(dst, 0o755); err != nil {
		return "", err
	}
	if err := copyTree(t.RepoPath(), dst); err != nil {
		return "", err
	}
	// 文件为空时只 init（克隆空仓库可行）；有文件时提交一次。
	if _, err := os.ReadDir(dst); err != nil {
		return "", err
	}
	if err := runGitIn(dst, "init", "-q"); err != nil {
		return "", err
	}
	if empty, err := dirEmpty(dst); err != nil {
		return "", err
	} else if !empty {
		if err := runGitIn(dst, "-c", "user.email=bench@codeyard", "-c", "user.name=codeyard-bench", "add", "-A"); err != nil {
			return "", err
		}
		if err := runGitIn(dst, "-c", "user.email=bench@codeyard", "-c", "user.name=codeyard-bench",
			"commit", "-q", "-m", "fixture"); err != nil {
			return "", err
		}
	}
	return dst, nil
}

func copyTree(src, dst string) error {
	return filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, info.Mode().Perm())
	})
}

func dirEmpty(dir string) (bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false, err
	}
	return len(entries) == 0, nil
}

func runGitIn(dir string, args ...string) error {
	return runCmdIn(dir, "git", args...)
}

func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "…"
}
