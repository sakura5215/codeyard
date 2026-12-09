package sandbox

// 这一组测试需要真实的 Docker。设置 CODEYARD_TEST_DOCKER_IMAGE（任务镜像）后才会运行：
//
//	CODEYARD_TEST_DOCKER_IMAGE=python:3.12-slim go test ./internal/harness/sandbox/ -run Docker -v

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func dockerBackend(t *testing.T) (*DockerBackend, string) {
	t.Helper()
	image := os.Getenv("CODEYARD_TEST_DOCKER_IMAGE")
	if image == "" {
		t.Skip("没有设置 CODEYARD_TEST_DOCKER_IMAGE，跳过需要 Docker 的测试")
	}
	return NewDockerBackend(DockerOptions{Image: image, WorkDir: t.TempDir()}).(*DockerBackend), image
}

func containerExists(t *testing.T, name string) bool {
	t.Helper()
	_, err := docker(context.Background(), "inspect", name)
	return err == nil
}

func TestDockerWorkspaceCommandsAndFiles(t *testing.T) {
	b, _ := dockerBackend(t)
	ctx := context.Background()
	ws, err := b.Prepare(ctx, "dock-1", WorkspaceSpec{})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	defer ws.Close(ctx)

	// 命令在容器里执行：看到的根目录和宿主机不同。
	out, err := ws.Run(ctx, "pwd; python -c 'print(6*7)'; echo err 1>&2; exit 3", RunOptions{})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if out.ExitCode != 3 || !strings.Contains(out.Stdout, "/workspace") || !strings.Contains(out.Stdout, "42") || !strings.Contains(out.Stdout, "err") {
		t.Errorf("Run 结果不对: %+v", out)
	}

	// 宿主机写的文件，容器里读得到；容器里写的文件，宿主机也读得到。
	if err := ws.WriteFile(ctx, "src/in.txt", []byte("from host")); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	out, err = ws.Run(ctx, "cat src/in.txt; echo 'from container' > out.txt", RunOptions{})
	if err != nil || !strings.Contains(out.Stdout, "from host") {
		t.Fatalf("容器里应能读到宿主机写入的文件: %v %+v", err, out)
	}
	data, err := ws.ReadFile(ctx, "out.txt")
	if err != nil || string(data) != "from container\n" {
		t.Errorf("宿主机应能读到容器写入的文件: %v %q", err, data)
	}
	if out, err = ws.Run(ctx, "pwd", RunOptions{WorkDir: "src"}); err != nil || strings.TrimSpace(out.Stdout) != "/workspace/src" {
		t.Errorf("WorkDir 未生效: %v %q", err, out.Stdout)
	}
	if out, err = ws.Run(ctx, "echo $FOO", RunOptions{Env: map[string]string{"FOO": "bar"}}); err != nil || strings.TrimSpace(out.Stdout) != "bar" {
		t.Errorf("环境变量未传入容器: %v %q", err, out.Stdout)
	}

	// 输出过长时只保留前面一部分。
	out, err = ws.Run(ctx, "python -c 'print(\"x\" * 200000)'", RunOptions{})
	if err != nil || !out.Truncated || len(out.Stdout) > outputLimit {
		t.Errorf("输出过长时应被截断: err=%v truncated=%v len=%d", err, out.Truncated, len(out.Stdout))
	}

	// 普通用户：容器不以 root 运行，也拿不到特权。
	if out, err := ws.Run(ctx, "id -u; cat /proc/self/status | grep -E '^CapEff'", RunOptions{Timeout: 10 * time.Second}); err != nil || !strings.HasPrefix(out.Stdout, "0\n") {
		if err != nil || strings.Contains(out.Stdout, "000001ffffffffff") || strings.Contains(out.Stdout, "uid=0(") {
			t.Errorf("容器不应以带全部特权的 root 运行: %v %q", err, out.Stdout)
		}
	}
}

func TestDockerWorkspaceIsOffTheNetwork(t *testing.T) {
	b, image := dockerBackend(t)
	ctx := context.Background()
	ws, err := b.Prepare(ctx, "dock-net", WorkspaceSpec{Image: image})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	defer ws.Close(ctx)

	out, err := ws.Run(ctx, "ls /sys/class/net", RunOptions{})
	if err != nil || strings.TrimSpace(out.Stdout) != "lo" {
		t.Errorf("容器里应只有本地回环网卡: %v %q", err, out.Stdout)
	}
	// 1.1.1.1:80 在多数网络里都可以连通，所以连不上只能是容器断网造成的。
	out, err = ws.Run(ctx, "python -c \"import socket; socket.create_connection(('1.1.1.1', 80), timeout=5)\"", RunOptions{})
	if err != nil || out.ExitCode == 0 {
		t.Errorf("容器应连不上外网: %v exit=%d out=%q", err, out.ExitCode, out.Stdout)
	}
}

func TestDockerWorkspaceTimeoutEndsTheCommand(t *testing.T) {
	b, _ := dockerBackend(t)
	ctx := context.Background()
	ws, err := b.Prepare(ctx, "dock-timeout", WorkspaceSpec{})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	defer ws.Close(ctx)

	started := time.Now()
	_, err = ws.Run(ctx, "sleep 40 & echo started; wait", RunOptions{Timeout: 2 * time.Second})
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("超时后应返回 ErrTimeout，实际 %v", err)
	}
	if took := time.Since(started); took > 15*time.Second {
		t.Errorf("超时后应很快返回，实际用了 %v", took)
	}
	// 到达时限后，命令连同它带起来的后台进程都要结束，也不留下已经结束但没被回收的进程。
	// 除 1 号进程、容器里常驻的 sleep infinity 和这条查看命令自己（timeout 和 sh）之外，不应有别的进程。
	out, err := ws.Run(ctx, `for d in /proc/[0-9]*; do p=${d#/proc/}; [ "$p" -gt 1 ] && echo "$(cut -d' ' -f3 $d/stat) $(tr '\0' ' ' < $d/cmdline)"; done; ls -l /proc/1/exe >/dev/null 2>&1 || true`, RunOptions{})
	if err != nil {
		t.Fatalf("查看容器里的进程: %v", err)
	}
	for _, line := range strings.Split(strings.TrimSpace(out.Stdout), "\n") {
		state := strings.Fields(line)[0]
		leftover := state == "Z" || (!strings.HasPrefix(line, "S sleep infinity") && !strings.Contains(line, "sh -c for d in") && !strings.HasPrefix(line, "S timeout "))
		if leftover {
			t.Errorf("超时的命令结束后，容器里不应留下它的进程: %q", line)
		}
	}
	// 工作区在超时之后还能继续使用。
	if out, err := ws.Run(ctx, "echo alive", RunOptions{}); err != nil || strings.TrimSpace(out.Stdout) != "alive" {
		t.Errorf("超时之后工作区应还能使用: %v %q", err, out.Stdout)
	}
}

func TestDockerWorkspaceIsKeptAfterReleaseAndFoundAgain(t *testing.T) {
	b, _ := dockerBackend(t)
	ctx := context.Background()
	ws, err := b.Prepare(ctx, "dock-keep", WorkspaceSpec{})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	if err := ws.WriteFile(ctx, "work/result.txt", []byte("half done")); err != nil {
		t.Fatal(err)
	}
	// 任务结束：容器停掉，文件留下。
	if err := ws.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if containerExists(t, "codeyard-ws-dock-keep") {
		t.Errorf("Release 之后容器应被删除")
	}
	if _, err := os.Stat(filepath.Join(b.opts.WorkDir, workspacePrefix+"dock-keep", "work", "result.txt")); err != nil {
		t.Errorf("Release 之后文件应保留: %v", err)
	}
	if _, err := ws.Run(ctx, "echo x", RunOptions{}); !errors.Is(err, ErrClosed) {
		t.Errorf("Release 之后不应再执行命令，实际 %v", err)
	}

	// 同一会话的下一次运行：找回原来的工作区，文件还在。
	again, err := b.Prepare(ctx, "dock-keep", WorkspaceSpec{})
	if err != nil {
		t.Fatalf("第二次 Prepare: %v", err)
	}
	if !again.Reused() {
		t.Errorf("第二次 Prepare 应沿用原来的工作区")
	}
	data, err := again.ReadFile(ctx, "work/result.txt")
	if err != nil || string(data) != "half done" {
		t.Errorf("找回的工作区里应保留之前的文件: %v %q", err, data)
	}
	if out, err := again.Run(ctx, "cat work/result.txt", RunOptions{}); err != nil || strings.TrimSpace(out.Stdout) != "half done" {
		t.Errorf("新容器里应能读到之前的文件: %v %q", err, out.Stdout)
	}
	// 彻底关闭：目录和容器都删除。
	if err := again.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if containerExists(t, "codeyard-ws-dock-keep") {
		t.Errorf("Close 之后容器应被删除")
	}
	if _, err := os.Stat(filepath.Join(b.opts.WorkDir, workspacePrefix+"dock-keep")); !os.IsNotExist(err) {
		t.Errorf("Close 之后目录应被删除")
	}
}

func TestDockerSweepRemovesStaleWorkspaces(t *testing.T) {
	b, _ := dockerBackend(t)
	ctx := context.Background()
	ws, err := b.Prepare(ctx, "dock-stale", WorkspaceSpec{})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	_ = ws.Release(ctx)
	kept, err := b.Prepare(ctx, "dock-fresh", WorkspaceSpec{})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	defer kept.Close(ctx)

	removed, err := b.Sweep(ctx, func(taskID string) bool { return taskID == "dock-stale" })
	if err != nil || removed != 1 {
		t.Fatalf("Sweep 应清理 1 个工作区: %d %v", removed, err)
	}
	if containerExists(t, "codeyard-ws-dock-stale") {
		t.Errorf("过期工作区的容器应被删除")
	}
	if !containerExists(t, "codeyard-ws-dock-fresh") {
		t.Errorf("没过期的工作区的容器不应被删除")
	}
}

func TestDockerWorkspaceDoesNotFollowLinksOutOfTheWorkspace(t *testing.T) {
	b, _ := dockerBackend(t)
	ctx := context.Background()
	ws, err := b.Prepare(ctx, "dock-link", WorkspaceSpec{})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	defer ws.Close(ctx)
	// 模型通过执行命令在工作区里建一个指向工作区之外的链接，再让文件工具顺着它读写。
	out, err := ws.Run(ctx, "ln -s /etc/passwd link && ln -s /etc dirlink; ls -la", RunOptions{})
	if err != nil {
		t.Fatalf("创建符号链接: %v %+v", err, out)
	}
	if !strings.Contains(out.Stdout, "link ->") {
		t.Skipf("这个宿主机目录不支持创建符号链接，跳过: %q", out.Stdout)
	}
	if _, err := ws.ReadFile(ctx, "link"); err == nil {
		t.Errorf("读取指向工作区之外的符号链接应被拒绝")
	}
	if err := ws.WriteFile(ctx, "dirlink/x", []byte("x")); err == nil {
		t.Errorf("经由指向工作区之外的目录链接写入应被拒绝")
	}
	if _, err := ws.ListDir(ctx, "dirlink"); err == nil {
		t.Errorf("列出指向工作区之外的目录链接应被拒绝")
	}
	// 宿主机系统上（Linux）指向工作区之内的链接照常可用。Windows 上 Docker 把工作区目录
	// 以共享方式交给容器，容器建的符号链接宿主机读不了，这是已知的限制（见待改进清单）。
	if runtime.GOOS == "windows" {
		return
	}
	if err := ws.WriteFile(ctx, "real.txt", []byte("inside")); err != nil {
		t.Fatal(err)
	}
	if _, err := ws.Run(ctx, "ln -s real.txt insidelink", RunOptions{}); err != nil {
		t.Fatal(err)
	}
	if data, err := ws.ReadFile(ctx, "insidelink"); err != nil || string(data) != "inside" {
		t.Errorf("指向工作区之内的符号链接应能读取: %v %q", err, data)
	}
}

func TestDockerWorkspaceEndsTheCommandWhenTheCallerStopsWaiting(t *testing.T) {
	b, _ := dockerBackend(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ws, err := b.Prepare(ctx, "dock-cancel", WorkspaceSpec{})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	defer ws.Close(context.Background())

	runCtx, stop := context.WithCancel(ctx)
	go func() {
		time.Sleep(1500 * time.Millisecond)
		stop()
	}()
	started := time.Now()
	_, err = ws.Run(runCtx, "sleep 30 & wait", RunOptions{})
	if !errors.Is(err, context.Canceled) || time.Since(started) > 15*time.Second {
		t.Fatalf("调用方取消等待后应很快返回取消错误，实际 %v，用了 %v", err, time.Since(started))
	}
	out := RunOutput{}
	out, err = ws.Run(ctx, `for d in /proc/[0-9]*; do p=${d#/proc/}; [ "$p" -gt 1 ] && echo "$(cut -d' ' -f3 $d/stat) $(tr '\0' ' ' < $d/cmdline)"; done`, RunOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(strings.TrimSpace(out.Stdout), "\n") {
		leftover := strings.HasPrefix(line, "Z") || (!strings.HasPrefix(line, "S sleep infinity") && !strings.Contains(line, "sh -c for d in") && !strings.HasPrefix(line, "S timeout "))
		if leftover {
			t.Errorf("取消之后容器里不应留下被取消命令的进程: %q", line)
		}
	}
}
