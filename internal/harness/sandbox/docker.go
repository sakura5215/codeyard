package sandbox

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// DockerOptions 是 Docker 后端的参数。
type DockerOptions struct {
	// Image 是任务容器的默认镜像，任务自己的配置优先。
	Image string
	// WorkDir 是存放工作区目录的宿主机路径，为空时使用系统临时目录。
	WorkDir string
	// CPULimit 形如 "2"，MemoryLimit 形如 "2g"，为空时不限制。
	CPULimit    string
	MemoryLimit string
}

// DockerBackend 在 Docker 容器里执行命令，是生产环境使用的后端。
//
// 代码目录放在宿主机，以读写方式挂载进容器：文件读写直接操作宿主机目录，
// 只有执行命令经过容器。拉取仓库在宿主机完成，因此凭据不进入容器。
// 容器默认断网。
type DockerBackend struct {
	opts DockerOptions
}

// NewDockerBackend 创建 Docker 后端。
func NewDockerBackend(opts DockerOptions) Backend {
	return &DockerBackend{opts: opts}
}

func (b *DockerBackend) Name() string { return "docker" }

func (b *DockerBackend) Prepare(ctx context.Context, taskID string, spec WorkspaceSpec) (Workspace, error) {
	if spec.Network.Mode == NetworkAllowlist && len(spec.Network.AllowedHosts) > 0 {
		return nil, fmt.Errorf("sandbox: 网络白名单尚未接入")
	}
	image := spec.Image
	if image == "" {
		image = b.opts.Image
	}
	if image == "" {
		return nil, fmt.Errorf("sandbox: 未指定任务镜像")
	}
	root := b.opts.WorkDir
	if root == "" {
		root = os.TempDir()
	}
	// 目录名和容器名只由会话标识决定，这样之后的任务能找回同一个工作区。
	// 容器只是围着这份目录运行的壳：上一次运行结束时已经把容器停掉，文件还在目录里，
	// 所以在原来的目录上重新启动一个容器即可。
	dir := workspaceDir(root, taskID)
	name := "codeyard-ws-" + taskID
	if info, err := os.Stat(dir); err == nil && info.IsDir() {
		// 目录是之前运行留下的。容器还在就继续用；容器已经不在了就在原来的目录上重新启动一个。
		running, err := containerRunning(ctx, name)
		if err != nil {
			return nil, err
		}
		if !running {
			if out, err := docker(ctx, startArgs(name, dir, b.opts, image)...); err != nil {
				return nil, fmt.Errorf("sandbox: 在原有工作区上启动任务容器: %w: %s", err, out)
			}
		}
		return &dockerWorkspace{name: name, dir: dir, reused: true}, nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("sandbox: 创建工作区目录: %w", err)
	}
	if err := checkout(ctx, dir, spec); err != nil {
		os.RemoveAll(dir)
		return nil, err
	}
	if out, err := docker(ctx, startArgs(name, dir, b.opts, image)...); err != nil {
		os.RemoveAll(dir)
		return nil, fmt.Errorf("sandbox: 启动任务容器: %w: %s", err, out)
	}
	return &dockerWorkspace{name: name, dir: dir}, nil
}

// startArgs 是启动任务容器的参数。
func startArgs(name, dir string, opts DockerOptions, image string) []string {
	args := []string{"run", "-d", "--name", name, "--network", "none",
		"--mount", "type=bind,source=" + dir + ",target=/workspace",
		"--workdir", "/workspace"}
	if opts.CPULimit != "" {
		args = append(args, "--cpus", opts.CPULimit)
	}
	if opts.MemoryLimit != "" {
		args = append(args, "--memory", opts.MemoryLimit)
	}
	return append(args, image, "sleep", "infinity")
}

// containerRunning 判断容器是否正在运行。
func containerRunning(ctx context.Context, name string) (bool, error) {
	out, err := docker(ctx, "inspect", "-f", "{{.State.Running}}", name)
	if err != nil {
		// 容器不存在时 inspect 报错，按"没在运行"处理。
		return false, nil
	}
	return strings.TrimSpace(out) == "true", nil
}

// Sweep 删除已经结束的任务留下的容器和工作区目录。
func (b *DockerBackend) Sweep(ctx context.Context, isStale func(string) bool) (int, error) {
	root := b.opts.WorkDir
	if root == "" {
		root = os.TempDir()
	}
	removed, err := sweepDirs(ctx, root, isStale, func(taskID string) {
		_, _ = docker(ctx, "rm", "-f", "codeyard-ws-"+taskID)
	})
	if err != nil {
		return removed, err
	}
	// 只剩容器、目录已经不在的情况：按容器名清理一遍。
	out, err := docker(ctx, "ps", "-a", "--filter", "name=codeyard-ws-", "--format", "{{.Names}}")
	if err != nil {
		return removed, nil
	}
	extra := 0
	for _, line := range strings.Split(out, "\n") {
		name := strings.TrimSpace(line)
		if !strings.HasPrefix(name, "codeyard-ws-") {
			continue
		}
		taskID := strings.TrimPrefix(name, "codeyard-ws-")
		if isStale(taskID) {
			if _, err := docker(ctx, "rm", "-f", name); err == nil {
				extra++
			}
		}
	}
	return removed + extra, nil
}

// dockerWorkspace 在容器里执行命令，文件操作落在挂载的宿主机目录上。
type dockerWorkspace struct {
	name   string
	dir    string
	reused bool
	closed bool
}

// Reused 实现 Workspace。
func (w *dockerWorkspace) Reused() bool { return w.reused }

func docker(ctx context.Context, args ...string) (string, error) {
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func (w *dockerWorkspace) Run(ctx context.Context, cmd string, opts RunOptions) (RunOutput, error) {
	if w.closed {
		return RunOutput{}, ErrClosed
	}
	workDir := "/workspace"
	if opts.WorkDir != "" {
		if _, err := resolvePath(w.dir, opts.WorkDir); err != nil {
			return RunOutput{}, err
		}
		workDir += "/" + filepath.ToSlash(opts.WorkDir)
	}
	timeout := defaultTimeout(opts.Timeout)
	ctx, cancel := context.WithTimeout(ctx, timeout+30*time.Second)
	defer cancel()

	// 用容器内的 timeout 包住命令：到达时限后由它结束命令进程树，
	// 返回 124。宿主机这边的超时只是兜底，防止 docker 客户端自己卡住。
	args := []string{"exec", "-w", workDir}
	for _, kv := range envSlice(opts.Env) {
		args = append(args, "-e", kv)
	}
	args = append(args, w.name, "timeout", "-k", "5", strconv.Itoa(int(timeout.Seconds())), "sh", "-c", cmd)
	c := exec.CommandContext(ctx, "docker", args...)
	c.Cancel = func() error { return killProcessGroup(c.Process.Pid) }
	c.WaitDelay = 2 * time.Second
	out := &limitedBuffer{max: outputLimit}
	c.Stdout = out
	c.Stderr = out
	started := time.Now()
	err := c.Run()
	result := RunOutput{Stdout: out.String(), Truncated: out.truncated, Duration: time.Since(started)}
	if err == nil {
		return result, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		// docker exec 把容器内命令的退出码原样返回。
		result.ExitCode = exitErr.ExitCode()
		if result.ExitCode == 124 || result.ExitCode == 137 {
			result.ExitCode = -1
			return result, ErrTimeout
		}
		return result, nil
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return result, ErrTimeout
	}
	return result, fmt.Errorf("sandbox: 在容器里执行命令失败: %w", err)
}

func (w *dockerWorkspace) ReadFile(_ context.Context, path string) ([]byte, error) {
	if w.closed {
		return nil, ErrClosed
	}
	return readWorkspaceFile(w.dir, path)
}

func (w *dockerWorkspace) WriteFile(_ context.Context, path string, content []byte) error {
	if w.closed {
		return ErrClosed
	}
	return writeWorkspaceFile(w.dir, path, content)
}

func (w *dockerWorkspace) Delete(_ context.Context, path string) error {
	if w.closed {
		return ErrClosed
	}
	return deleteWorkspaceFile(w.dir, path)
}

func (w *dockerWorkspace) ListDir(_ context.Context, path string) ([]FileInfo, error) {
	if w.closed {
		return nil, ErrClosed
	}
	return listWorkspaceDir(w.dir, path)
}

// HeadCommit 在宿主机的挂载目录上读取，容器里的提交会同步到这里。
func (w *dockerWorkspace) HeadCommit(ctx context.Context) (string, error) {
	return headCommit(ctx, w.dir)
}

// Release 停掉任务容器，保留挂载的宿主机目录：之后的任务在同一份目录上重新启动容器即可接着做。
func (w *dockerWorkspace) Release(ctx context.Context) error {
	if w.closed {
		return nil
	}
	w.closed = true
	_, _ = docker(ctx, "rm", "-f", w.name)
	return nil
}

func (w *dockerWorkspace) Close(ctx context.Context) error {
	if w.closed {
		// 已经结束过运行（容器已停），这时只需删除目录。
		if err := os.RemoveAll(w.dir); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("sandbox: 清理工作区: %w", err)
		}
		return nil
	}
	w.closed = true
	_, _ = docker(ctx, "rm", "-f", w.name)
	if err := os.RemoveAll(w.dir); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("sandbox: 清理工作区: %w", err)
	}
	return nil
}
