package sandbox

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"time"
)

// LocalBackend 在本机的一个临时目录里准备任务环境，用于开发和测试。
//
// 生产环境不使用它：任务代码是不可信代码，必须放进容器。
type LocalBackend struct {
	// Root 是存放工作区目录的根目录，为空时使用系统临时目录。
	Root string
}

// NewLocalBackend 创建本地后端。
func NewLocalBackend(root string) Backend {
	return &LocalBackend{Root: root}
}

func (b *LocalBackend) Name() string { return "local" }

// Prepare 为任务准备工作区。目录名只由会话标识决定：之前运行留下的目录还在的话，
// 直接沿用里面的文件（不重新拉取代码），之后的任务接着上一次的文件继续做。
func (b *LocalBackend) Prepare(ctx context.Context, taskID string, spec WorkspaceSpec) (Workspace, error) {
	if spec.Network.Mode == NetworkAllowlist && len(spec.Network.AllowedHosts) > 0 {
		return nil, fmt.Errorf("sandbox: 本地后端不支持网络白名单")
	}
	root := b.Root
	if root == "" {
		root = os.TempDir()
	}
	dir := workspaceDir(root, taskID)
	if info, err := os.Stat(dir); err == nil && info.IsDir() {
		return &localWorkspace{dir: dir, reused: true}, nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("sandbox: 创建工作区目录: %w", err)
	}
	if err := checkout(ctx, dir, spec); err != nil {
		os.RemoveAll(dir)
		return nil, err
	}
	return &localWorkspace{dir: dir}, nil
}

// Sweep 删除已经结束的任务留下的工作区目录。
func (b *LocalBackend) Sweep(ctx context.Context, isStale func(string) bool) (int, error) {
	root := b.Root
	if root == "" {
		root = os.TempDir()
	}
	return sweepDirs(ctx, root, isStale)
}

// localWorkspace 直接在本机目录上操作。
type localWorkspace struct {
	dir    string
	reused bool
	closed bool
}

// Reused 实现 Workspace。
func (w *localWorkspace) Reused() bool { return w.reused }

func (w *localWorkspace) Run(ctx context.Context, cmd string, opts RunOptions) (RunOutput, error) {
	if w.closed {
		return RunOutput{}, ErrClosed
	}
	dir, err := resolvePath(w.dir, opts.WorkDir)
	if err != nil {
		return RunOutput{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, defaultTimeout(opts.Timeout))
	defer cancel()

	name, args := findShell()
	c := exec.CommandContext(ctx, name, append(args, cmd)...)
	c.Dir = dir
	c.Env = append(os.Environ(), envSlice(opts.Env)...)
	// 命令运行在独立的进程组里，超时时整组终止，避免命令启动的子进程残留。
	c.SysProcAttr = newProcessGroup()
	c.Cancel = func() error { return killProcessGroup(c.Process.Pid) }
	c.WaitDelay = 2 * time.Second

	out := &limitedBuffer{max: outputLimit}
	c.Stdout = out
	c.Stderr = out
	started := time.Now()
	err = c.Run()
	result := RunOutput{Stdout: out.String(), Truncated: out.truncated, Duration: time.Since(started)}
	if err == nil {
		return result, nil
	}
	// 先判断超时：超时导致的终止在 Windows 上也表现为非零退出码。
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		result.ExitCode = -1
		return result, ErrTimeout
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		result.ExitCode = exitErr.ExitCode()
		return result, nil
	}
	return result, fmt.Errorf("sandbox: 启动命令失败: %w", err)
}

func (w *localWorkspace) ReadFile(_ context.Context, path string) ([]byte, error) {
	if w.closed {
		return nil, ErrClosed
	}
	return readWorkspaceFile(w.dir, path)
}

func (w *localWorkspace) WriteFile(_ context.Context, path string, content []byte) error {
	if w.closed {
		return ErrClosed
	}
	return writeWorkspaceFile(w.dir, path, content)
}

func (w *localWorkspace) Delete(_ context.Context, path string) error {
	if w.closed {
		return ErrClosed
	}
	return deleteWorkspaceFile(w.dir, path)
}

func (w *localWorkspace) ListDir(_ context.Context, path string) ([]FileInfo, error) {
	if w.closed {
		return nil, ErrClosed
	}
	return listWorkspaceDir(w.dir, path)
}

func (w *localWorkspace) HeadCommit(ctx context.Context) (string, error) {
	return headCommit(ctx, w.dir)
}

// Deliver 在宿主机目录上提交并推送改动。
func (w *localWorkspace) Deliver(ctx context.Context, spec DeliverSpec) (DeliverResult, error) {
	return deliver(ctx, w.dir, spec)
}

// Release 结束这次运行并保留文件。本地工作区在运行期间不占用别的资源，所以只需标记为已结束。
func (w *localWorkspace) Release(_ context.Context) error {
	w.closed = true
	return nil
}

// Close 删除工作区目录。结束过运行（Release）之后仍然可以删除。
func (w *localWorkspace) Close(_ context.Context) error {
	w.closed = true
	if err := os.RemoveAll(w.dir); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("sandbox: 清理工作区: %w", err)
	}
	return nil
}
