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
	// UserID 是容器里运行命令的用户，形如 "1000:1000"，为空时用执行器进程自己的用户。
	// 容器里写出的文件在宿主机上归这个用户，执行器之后才清理得了它们；
	// 容器也不以 root 运行，读不到宿主机上属于 root 的文件。
	UserID string
	// PIDsLimit 是一个容器里最多同时存在的进程数，为 0 时取 defaultPIDsLimit。
	PIDsLimit int
}

// defaultPIDsLimit 是一个任务容器里默认的进程数上限：足够编译和测试大型项目，
// 又让"不断启动进程"这类失控的命令耗不尽宿主机的进程。
const defaultPIDsLimit = 512

// controlTimeout 是启动容器、查询容器状态这类管理操作的最长等待时间。
// 管理操作平时不到一秒；Docker 服务没有响应时不能让执行器一直等下去。
const controlTimeout = 60 * time.Second

// DockerBackend 在 Docker 容器里执行命令，是生产环境使用的后端。
//
// 代码目录放在宿主机，以读写方式挂载进容器：文件读写直接操作宿主机目录，
// 只有执行命令经过容器。拉取仓库在宿主机完成，因此凭据不进入容器。
// 容器默认断网，去掉全部特权，以执行器自己的用户运行，并限制进程数。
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
	// 挂载进容器的路径必须是绝对路径：配置里写的是相对路径时，这里换成绝对路径。
	root := b.opts.WorkDir
	if root == "" {
		root = os.TempDir()
	}
	if abs, err := filepath.Abs(root); err == nil {
		root = abs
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
		return b.attach(ctx, &dockerWorkspace{name: name, dir: dir, reused: true})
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
	return b.attach(ctx, &dockerWorkspace{name: name, dir: dir})
}

// attach 记下容器里常驻进程的进程号。容器还在运行时它不会变。
func (b *DockerBackend) attach(ctx context.Context, w *dockerWorkspace) (*dockerWorkspace, error) {
	idle, err := idlePID(ctx, w.name)
	if err != nil || idle == "" {
		_ = w.Close(ctx)
		if err == nil {
			err = errors.New("没有找到容器里的常驻进程")
		}
		return nil, err
	}
	w.idlePID = idle
	return w, nil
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
		// 内存上限和含交换空间的上限设成一样：不让任务把宿主机的交换空间占满。
		args = append(args, "--memory", opts.MemoryLimit, "--memory-swap", opts.MemoryLimit)
	}
	if user := userID(opts); user != "" {
		args = append(args, "--user", user)
	}
	pids := opts.PIDsLimit
	if pids <= 0 {
		pids = defaultPIDsLimit
	}
	// --init：由 Docker 提供的 init 程序作为容器里的 1 号进程，负责回收结束了的子进程，
	// 否则结束的进程会一直留着占进程号。
	args = append(args, "--init", "--cap-drop", "ALL",
		"--security-opt", "no-new-privileges",
		"--pids-limit", strconv.Itoa(pids))
	return append(args, image, "sleep", "infinity")
}

// idlePIDScript 在 1 号进程的子进程里找出常驻进程，输出它的进程号。
const idlePIDScript = `for c in $(cat /proc/1/task/1/children); do [ "$(tr '\0' ' ' < /proc/$c/cmdline)" = "sleep infinity " ] && echo "$c" && break; done`

// idlePID 返回容器里常驻进程（sleep infinity）在容器里的进程号。
// 它由 1 号进程直接启动，命令行固定。之后结束遗留进程时要留下它：它结束了，容器也就结束了。
func idlePID(ctx context.Context, name string) (string, error) {
	out, err := docker(ctx, "exec", name, "sh", "-c", idlePIDScript)
	if err != nil {
		return "", fmt.Errorf("sandbox: 查看任务容器里的常驻进程: %w: %s", err, out)
	}
	return strings.TrimSpace(out), nil
}

// userID 返回容器使用的用户；拿不到执行器进程的用户时（比如 Windows 上）不指定，用镜像的默认用户。
func userID(opts DockerOptions) string {
	if opts.UserID != "" {
		return opts.UserID
	}
	uid, gid := os.Getuid(), os.Getgid()
	if uid < 0 || gid < 0 {
		return ""
	}
	return strconv.Itoa(uid) + ":" + strconv.Itoa(gid)
}

// killLeftoversScript 结束容器里除 1 号进程和它自己之外的全部进程。
// 参数是常驻进程的进程号。
const killLeftoversScript = `for d in /proc/[0-9]*; do p=${d#/proc/}; { [ "$p" -le 1 ] || [ "$p" = "$1" ] || [ "$p" = "$$" ]; } && continue; kill -KILL "$p" 2>/dev/null; done; true`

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
	name string
	dir  string
	// idlePID 是容器里常驻进程的进程号，结束遗留进程时要留下它。
	idlePID string
	reused  bool
	closed  bool
}

// Reused 实现 Workspace。
func (w *dockerWorkspace) Reused() bool { return w.reused }

// docker 执行一条 Docker 管理命令（启动、查看、删除容器），最多等待 controlTimeout。
func docker(ctx context.Context, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, controlTimeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

// killLeftovers 结束容器里除 1 号进程之外的全部进程。
//
// 命令超时、或者宿主机这边等不及而放弃等待时调用。放弃等待不会连带结束容器里的命令：
// 到达时限后由容器里的 timeout 结束命令，但它只管命令本身，命令带起来的后台进程、
// 等着子进程而不肯退出的外壳都可能留下。同一个工作区里的命令是逐条执行的，
// 所以除了 1 号进程之外的进程都属于刚才那条命令。
func (w *dockerWorkspace) killLeftovers(ctx context.Context) {
	_, _ = docker(ctx, "exec", w.name, "sh", "-c", killLeftoversScript, "codeyard", w.idlePID)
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
	// waited 为 true 说明调用方不再等待，是这里主动结束了宿主机上的 docker 客户端。
	waited := false
	c.Cancel = func() error { waited = true; return killProcessGroup(c.Process.Pid) }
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
		// docker exec 把容器内命令的退出码原样返回。被结束的如果是宿主机上的 docker 客户端
		//（调用方不再等待），这个退出码就不是容器里命令的退出码，容器里的命令可能还没结束。
		result.ExitCode = exitErr.ExitCode()
		if waited {
			w.killLeftovers(context.WithoutCancel(ctx))
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return result, ErrTimeout
			}
			return result, ctx.Err()
		}
		if result.ExitCode == 124 || result.ExitCode == 137 {
			result.ExitCode = -1
			w.killLeftovers(ctx)
			return result, ErrTimeout
		}
		return result, nil
	}
	// 没有拿到退出码，说明 docker 客户端没有正常结束：等待超时，或者调用方取消了等待。
	if werr := ctx.Err(); werr != nil {
		w.killLeftovers(context.WithoutCancel(ctx))
		if errors.Is(werr, context.DeadlineExceeded) {
			return result, ErrTimeout
		}
		return result, werr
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

// Deliver 在宿主机的挂载目录上提交并推送改动：文件操作本来落在宿主机目录，
// 交付不需要容器参与，模型也没有任何网络出口。
func (w *dockerWorkspace) Deliver(ctx context.Context, spec DeliverSpec) (DeliverResult, error) {
	return deliver(ctx, w.dir, spec)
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
