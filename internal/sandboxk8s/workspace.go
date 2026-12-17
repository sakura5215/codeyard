package sandboxk8s

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/remotecommand"

	"github.com/sakura5215/codeyard/internal/harness/sandbox"
)

// 本文件是一个会话的工作区：执行命令、读写文件都在这个会话的 pod 里进行。

const (
	// outputLimit 是一条命令输出的最大保留字节数，超出部分丢弃。与 Docker 后端相同。
	outputLimit = 64 * 1024
	// fileLimit 是读一个文件的最大字节数，超出时按出错处理。
	fileLimit = 16 << 20
)

// workspace 在这个会话的任务 pod 里执行命令。
type workspace struct {
	b       *Backend
	name    string
	session string
	reused  bool
	// released 表示任务已经结束、pod 已删除；之后只剩存储卷。
	released bool
	// closed 表示存储卷也删除了。
	closed bool
}

// Reused 实现 sandbox.Workspace。
func (w *workspace) Reused() bool { return w.reused }

// exec 在任务 pod 里执行一段脚本。args[0] 是脚本内容，args[1:] 是脚本的位置参数（$1、$2…）；workDir 是 pod 里的工作目录。
//
// stdin 不为空时把它作为脚本的标准输入。标准输出和错误输出合并后写进 out。
// 返回值是脚本退出码不为 0 时的错误，其中带着退出码（见 exitCode）。
func (w *workspace) exec(ctx context.Context, stdin io.Reader, out io.Writer, workDir string, args ...string) error {
	if workDir == "" {
		workDir = workspaceDir
	}
	if len(args) == 0 {
		return fmt.Errorf("sandbox: exec 需要脚本内容")
	}
	// 先进入工作目录（进不去以 workDirExit 退出），再把 args[0] 当作脚本交给一个新的 sh 执行，剩下的参数作为它的 $1、$2…。
	wrapper := `cd -- "$1" || exit ` + workDirExit + `; script="$2"; shift 2; exec /bin/sh -c "$script" codeyard "$@"`
	command := append([]string{"/bin/sh", "-c", wrapper, "codeyard", workDir}, args...)
	options := corev1.PodExecOptions{
		Container: containerName, Command: command,
		Stdin: stdin != nil, Stdout: true, Stderr: true,
	}
	req := w.b.client.CoreV1().RESTClient().Post().Resource("pods").Name(w.name).Namespace(w.b.ns).
		SubResource("exec").VersionedParams(&options, scheme.ParameterCodec)
	return w.b.executor(req.URL()).StreamWithContext(ctx, remotecommand.StreamOptions{Stdin: stdin, Stdout: out, Stderr: out})
}

// executor 返回向任务 pod 执行命令的通道。
//
// 优先用 WebSocket 通道，集群版本较老、不支持它时改用原来的 SPDY 通道。
// 只在连接没有建立起来时才换通道：命令已经开始运行之后不重来一遍。
func (b *Backend) executor(url *url.URL) remotecommand.Executor {
	ws, _ := remotecommand.NewWebSocketExecutor(b.config, "POST", url.String())
	spdy, _ := remotecommand.NewSPDYExecutor(b.config, "POST", url)
	executor, _ := remotecommand.NewFallbackExecutor(ws, spdy, func(err error) bool {
		// 命令成功结束时也会被问到：这时不换通道。
		if err == nil {
			return false
		}
		_, ran := exitCode(err)
		return !ran && (strings.Contains(err.Error(), "WebSocket connection failed") ||
			strings.Contains(err.Error(), "misconfigured"))
	})
	if executor == nil {
		return spdy
	}
	return executor
}

// exitError 是 Kubernetes 客户端在命令的退出码不为 0 时返回的错误。
type exitError interface {
	error
	ExitStatus() int
}

// exitCode 从执行结果里取出 pod 里命令的退出码。没有拿到退出码时返回 false：
// 说明连接中断了（超时，或者调用方不再等待），pod 里的命令可能还在运行。
func exitCode(err error) (int, bool) {
	var e exitError
	if errors.As(err, &e) {
		return e.ExitStatus(), true
	}
	return 0, false
}

// syncWriter 把可能同时到达的输出串行地交给一个写入器。
// 命令的标准输出和错误输出写进同一个地方，两边同时写会互相覆盖。
type syncWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}

// limitedBuffer 最多保留 max 字节，其余丢弃。
type limitedBuffer struct {
	buf       []byte
	max       int
	truncated bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	remain := b.max - len(b.buf)
	if remain < len(p) {
		b.truncated = true
		b.buf = append(b.buf, p[:max(remain, 0)]...)
		return len(p), nil
	}
	b.buf = append(b.buf, p...)
	return len(p), nil
}

func (b *limitedBuffer) String() string { return string(b.buf) }

func defaultTimeout(t time.Duration) time.Duration {
	if t <= 0 {
		return 120 * time.Second
	}
	return t
}

// killLeftovers 结束 pod 里除 1 号进程之外的全部进程。它用一个新的、不受调用方影响的上下文，
// 调用到这里时原来的上下文通常已经到期或者被取消了。
func (w *workspace) killLeftovers() {
	ctx, cancel := context.WithTimeout(context.Background(), fileTimeout)
	defer cancel()
	_ = w.exec(ctx, nil, io.Discard, "", killLeftoversScript, "1")
}

func (w *workspace) Run(ctx context.Context, cmd string, opts sandbox.RunOptions) (sandbox.RunOutput, error) {
	if w.closed || w.released {
		return sandbox.RunOutput{}, sandbox.ErrClosed
	}
	workDir := workspaceDir
	if opts.WorkDir != "" {
		if strings.HasPrefix(opts.WorkDir, "/") {
			return sandbox.RunOutput{}, fmt.Errorf("sandbox: 不允许绝对路径 %s", opts.WorkDir)
		}
		workDir += "/" + opts.WorkDir
	}
	assignments, err := envAssignments(opts.Env)
	if err != nil {
		return sandbox.RunOutput{}, err
	}
	timeout := defaultTimeout(opts.Timeout)
	// 执行器这边的超时只是兜底，防止接口调用自己卡住。
	ctx, cancel := context.WithTimeout(ctx, timeout+30*time.Second)
	defer cancel()

	// 用 pod 里的 timeout 包住命令：到达时限后由它结束命令进程树，返回 124。
	args := []string{assignments + fmt.Sprintf(`exec timeout -k 5 %d sh -c "$1"`, int(timeout.Seconds())), cmd}
	out := &limitedBuffer{max: outputLimit}
	sink := &syncWriter{w: out}
	started := time.Now()
	err = w.exec(ctx, nil, sink, workDir, args...)
	result := sandbox.RunOutput{Stdout: out.String(), Truncated: out.truncated, Duration: time.Since(started)}
	if err == nil {
		return result, nil
	}
	if code, ok := exitCode(err); ok {
		// 外层脚本进不了工作目录：命令根本没有运行。
		if code == 231 {
			return result, errNoWorkDir
		}
		result.ExitCode = code
		// 124 是 timeout 到达时限后返回的；137 是 timeout 等了 5 秒之后强制结束时返回的。
		// 两种情况下命令带起来的进程都可能还在，顺手清掉。
		if code == 124 || code == 137 {
			result.ExitCode = -1
			w.killLeftovers()
			return result, sandbox.ErrTimeout
		}
		return result, nil
	}
	// 没有拿到退出码：连接中断了，等待超时或者调用方取消了等待。pod 里的命令可能还在运行。
	if ctxErr := ctx.Err(); ctxErr != nil {
		w.killLeftovers()
		if errors.Is(ctxErr, context.DeadlineExceeded) {
			return result, sandbox.ErrTimeout
		}
		return result, ctxErr
	}
	return result, fmt.Errorf("sandbox: 在任务 pod 里执行命令失败: %w", err)
}

// workDirExit 是"进不了工作目录"时外层脚本的退出码。取一个命令自己几乎不会返回的数，
// 这样调用方能把它和命令本身的退出码区分开（125、126、127 都常被程序或 shell 自己用到）。
const workDirExit = "231"

// errNoWorkDir 表示工作目录不存在。
var errNoWorkDir = fmt.Errorf("sandbox: 工作目录不存在")

// pathExit 把脚本约定的退出码换成错误。其他退出码说明命令本身失败了，输出内容就是原因。
func pathExit(code int, what, path string, output string) error {
	switch code {
	case 70:
		return fmt.Errorf("%w: %s", errOutside, path)
	case 231:
		// 文件操作的工作目录始终是工作区根目录，进不去说明工作区挂载有问题。
		return fmt.Errorf("sandbox: 进不了工作区目录: %w", errNoWorkDir)
	}
	msg := strings.TrimSpace(output)
	if msg == "" {
		msg = fmt.Sprintf("退出码 %d", code)
	}
	return fmt.Errorf("sandbox: %s %s: %s", what, path, msg)
}

// read 在 pod 里执行一段只带一个路径参数的脚本，返回输出和退出码。
func (w *workspace) runPathScript(ctx context.Context, script, path string, stdin io.Reader) (string, int, bool) {
	ctx, cancel := context.WithTimeout(ctx, fileTimeout)
	defer cancel()
	out := &limitedBuffer{max: fileLimit}
	sink := &syncWriter{w: out}
	err := w.exec(ctx, stdin, sink, "", script, path)
	if err == nil {
		return out.String(), 0, out.truncated
	}
	code, ok := exitCode(err)
	if !ok {
		return out.String(), -1, out.truncated
	}
	return out.String(), code, out.truncated
}

func (w *workspace) ReadFile(ctx context.Context, path string) ([]byte, error) {
	if w.closed || w.released {
		return nil, sandbox.ErrClosed
	}
	out, code, truncated := w.runPathScript(ctx, readScript, path, nil)
	if code != 0 {
		return nil, pathExit(code, "读取", path, out)
	}
	if truncated {
		return nil, fmt.Errorf("sandbox: 文件 %s 超过 %d 字节，读不完", path, fileLimit)
	}
	return []byte(out), nil
}

func (w *workspace) WriteFile(ctx context.Context, path string, content []byte) error {
	if w.closed || w.released {
		return sandbox.ErrClosed
	}
	out, code, _ := w.runPathScript(ctx, writeScript, path, bytes.NewReader(content))
	if code != 0 {
		return pathExit(code, "写入", path, out)
	}
	return nil
}

func (w *workspace) Delete(ctx context.Context, path string) error {
	if w.closed || w.released {
		return sandbox.ErrClosed
	}
	out, code, _ := w.runPathScript(ctx, deleteScript, path, nil)
	if code != 0 {
		return pathExit(code, "删除", path, out)
	}
	return nil
}

func (w *workspace) ListDir(ctx context.Context, path string) ([]sandbox.FileInfo, error) {
	if w.closed || w.released {
		return nil, sandbox.ErrClosed
	}
	out, code, _ := w.runPathScript(ctx, listScript, path, nil)
	if code != 0 {
		return nil, pathExit(code, "列出", path, out)
	}
	fields := bytes.Split([]byte(out), []byte{0})
	infos := make([]sandbox.FileInfo, 0, len(fields)/3)
	// 每一项占三个字段：名字、类型、大小。
	for i := 0; i+2 < len(fields); i += 3 {
		name := string(fields[i])
		if name == "" {
			continue
		}
		info := sandbox.FileInfo{Name: name, IsDir: string(fields[i+1]) == "d"}
		fmt.Sscanf(string(fields[i+2]), "%d", &info.Size)
		infos = append(infos, info)
	}
	sort.Slice(infos, func(i, j int) bool { return infos[i].Name < infos[j].Name })
	return infos, nil
}

// HeadCommit 在 pod 里读取工作区当前的代码版本。工作区里没有任何提交时返回错误，调用方按没有版本处理。
func (w *workspace) HeadCommit(ctx context.Context) (string, error) {
	out, code, _ := w.runPathScript(ctx, headScript, workspaceDir, nil)
	if code != 0 {
		return "", fmt.Errorf("sandbox: 读取代码版本: %s", strings.TrimSpace(out))
	}
	return strings.TrimSpace(out), nil
}

// Deliver 实现 sandbox.Workspace：在任务 pod 里提交并推送改动。
//
// 与 Docker/本地后端在宿主机执行不同，K8s 的工作区在集群的存储卷上，宿主机摸不到它，
// git 只能在 pod 里跑。此时模型循环已经结束、pod 里只有平台发起的这一条命令，
// 凭据经环境变量进命令进程，命令结束 pod 随即释放。注意推送要出网：
// 集群的网络策略真的生效时，任务 pod 需要放行到代码仓库的出站连接，交付才能成功。
func (w *workspace) Deliver(ctx context.Context, spec sandbox.DeliverSpec) (sandbox.DeliverResult, error) {
	res := sandbox.DeliverResult{Branch: spec.Branch}
	auth := ""
	if spec.Token != "" {
		raw := base64.StdEncoding.EncodeToString([]byte("oauth2:" + spec.Token))
		auth = "Authorization: Basic " + raw
	}
	out, err := w.Run(ctx, deliverScript, sandbox.RunOptions{
		Timeout: 5 * time.Minute,
		Env: map[string]string{
			"CY_DELIVER_MSG":    spec.Message,
			"CY_DELIVER_BRANCH": spec.Branch,
			"CY_DELIVER_AUTH":   auth,
			"CY_AUTHOR_NAME":    sandbox.CommitAuthorName,
			"CY_AUTHOR_EMAIL":   sandbox.CommitAuthorEmail,
		},
	})
	scrub := func(s string) string {
		if spec.Token == "" {
			return s
		}
		s = strings.ReplaceAll(s, spec.Token, "***")
		return strings.ReplaceAll(s, base64.StdEncoding.EncodeToString([]byte("oauth2:"+spec.Token)), "***")
	}
	if err != nil {
		return res, fmt.Errorf("sandbox: 交付: %s", scrub(out.Stdout))
	}
	switch out.ExitCode {
	case 42:
		// 没有任何改动：不提交不推送。
		return res, nil
	case 0:
		res.Changed = true
		res.Commit = strings.TrimSpace(out.Stdout)
		return res, nil
	}
	return res, fmt.Errorf("sandbox: 交付失败（退出码 %d）: %s", out.ExitCode, scrub(out.Stdout))
}

// dropPod 删除这个会话的任务 pod。pod 已经不在时不算错误。
func (w *workspace) dropPod(ctx context.Context) error {
	err := w.b.client.CoreV1().Pods(w.b.ns).Delete(ctx, w.name, metav1.DeleteOptions{GracePeriodSeconds: ptr(int64(2))})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// Release 实现 sandbox.Workspace：删除任务 pod，保留存储卷。之后的任务在同一个存储卷上重新启动 pod，
// 里面的文件保持上一次结束时的状态。
func (w *workspace) Release(ctx context.Context) error {
	if w.closed || w.released {
		return nil
	}
	w.released = true
	if err := w.dropPod(ctx); err != nil {
		return fmt.Errorf("sandbox: 删除任务 pod: %w", err)
	}
	return nil
}

// Close 实现 sandbox.Workspace：删除任务 pod 和存储卷，工作区里的文件全部删除。
func (w *workspace) Close(ctx context.Context) error {
	if w.closed {
		return nil
	}
	if err := w.dropPod(ctx); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("sandbox: 删除任务 pod: %w", err)
	}
	if err := w.b.dropVolume(ctx, w.name); err != nil {
		return fmt.Errorf("sandbox: 删除会话的存储卷: %w", err)
	}
	w.closed = true
	return nil
}

// envAssignments 把环境变量变成 shell 里的赋值语句，放在命令前面执行。按名字排序，保证同一个输入每次生成的命令相同。
func envAssignments(env map[string]string) (string, error) {
	var b strings.Builder
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if !envName.MatchString(k) {
			return "", fmt.Errorf("sandbox: 环境变量名 %q 无效", k)
		}
		fmt.Fprintf(&b, "%s='%s'; export %s; ", k, shellQuote(env[k]), k)
	}
	return b.String(), nil
}

// envName 是合法的环境变量名。
var envName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// shellQuote 把单引号换掉，让字符串可以放在单引号里。
func shellQuote(v string) string { return strings.ReplaceAll(v, "'", `'"'"'`) }
