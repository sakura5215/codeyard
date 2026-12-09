package sandboxk8s

// 这一组测试需要真实的 Kubernetes 集群和任务镜像，设置 CODEYARD_TEST_KUBECONFIG 之后才会运行：
//
//	CODEYARD_TEST_KUBECONFIG=~/.kube/config go test ./internal/sandboxk8s/ -run Kubernetes -v
//
// 任务镜像需要提前放到集群的节点上（kind 用 kind load docker-image）。
// 每次运行在一个单独新建的命名空间里进行，结束后删除，所以重复运行不会互相影响。

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"

	"github.com/sakura5215/codeyard/internal/harness/sandbox"
)

// k8sBackend 连接测试集群，新建一个本次测试专用的命名空间。
func k8sBackend(t *testing.T) *Backend {
	t.Helper()
	path := os.Getenv("CODEYARD_TEST_KUBECONFIG")
	if path == "" {
		t.Skip("没有设置 CODEYARD_TEST_KUBECONFIG，跳过需要集群的测试")
	}
	if _, err := os.Stat(path); err != nil {
		t.Skipf("读不到集群配置 %s，跳过需要集群的测试", path)
	}
	config, _, err := connect(Options{Kubeconfig: path})
	if err != nil {
		t.Fatalf("连接集群: %v", err)
	}
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		t.Fatalf("创建客户端: %v", err)
	}
	buf := make([]byte, 4)
	_, _ = rand.Read(buf)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "codeyard-test-" + hex.EncodeToString(buf)}}
	if _, err := client.CoreV1().Namespaces().Create(context.Background(), ns, metav1.CreateOptions{}); err != nil {
		t.Fatalf("新建命名空间: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		_ = client.CoreV1().Namespaces().Delete(ctx, ns.Name, metav1.DeleteOptions{})
		// 等它删干净：带着存储卷的命名空间要等一会儿，不等到的话下一次运行会留下残留。
		_ = wait.PollUntilContextCancel(ctx, time.Second, true, func(ctx context.Context) (bool, error) {
			_, err := client.CoreV1().Namespaces().Get(ctx, ns.Name, metav1.GetOptions{})
			return apierrors.IsNotFound(err), nil
		})
	})
	b, err := New(Options{Image: os.Getenv("CODEYARD_TEST_K8S_IMAGE"), Namespace: ns.Name, Kubeconfig: path})
	if err != nil {
		t.Fatalf("创建 Kubernetes 沙箱后端: %v", err)
	}
	if b.opts.Image == "" {
		b.opts.Image = "codeyard-sandbox"
	}
	return b
}

// sessionID 返回一个本进程内不会重复的会话标识。
func sessionID(t *testing.T, prefix string) string {
	return fmt.Sprintf("%s-%d-%s", prefix, os.Getpid(), strings.ReplaceAll(t.Name(), "/", "-"))
}

func countProcesses(out string, name string) int {
	n := 0
	for _, line := range strings.Split(out, "\n") {
		if strings.TrimSpace(line) == name {
			n++
		}
	}
	return n
}

func TestKubernetesWorkspaceCommandsAndFiles(t *testing.T) {
	b := k8sBackend(t)
	ctx := context.Background()
	sess := sessionID(t, "cmds")
	ws, err := b.Prepare(ctx, sess, sandbox.WorkspaceSpec{})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	t.Cleanup(func() { _ = ws.Close(context.Background()) })
	if ws.Reused() {
		t.Error("第一次准备工作区不应被认作沿用")
	}

	// 命令在任务 pod 里执行，工作目录是 /workspace。
	out, err := ws.Run(ctx, "pwd; python -c 'print(6*7)'; echo err 1>&2; exit 3", sandbox.RunOptions{})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if out.ExitCode != 3 || !strings.Contains(out.Stdout, "/workspace") || !strings.Contains(out.Stdout, "42") || !strings.Contains(out.Stdout, "err") {
		t.Errorf("Run 结果不对: %+v", out)
	}
	// 工作目录还不存在时按出错处理，与 Docker 后端相同（不会悄悄退回根目录里执行）。
	if _, err = ws.Run(ctx, "pwd", sandbox.RunOptions{WorkDir: "src"}); err == nil || !strings.Contains(err.Error(), "工作目录") {
		t.Errorf("工作目录不存在时应报错，实际 %v", err)
	}
	if out, err = ws.Run(ctx, "echo $FOO; echo $HOME", sandbox.RunOptions{Env: map[string]string{"FOO": "bar"}}); err != nil || !strings.Contains(out.Stdout, "bar") {
		t.Errorf("环境变量未传入 pod: %v %q", err, out.Stdout)
	}
	if _, err = ws.Run(ctx, "pwd", sandbox.RunOptions{WorkDir: "/etc"}); err == nil {
		t.Error("工作目录不允许绝对路径")
	}

	// 文件工具和命令看到的是同一个目录。
	if err := ws.WriteFile(ctx, "src/in.txt", []byte("from host")); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if out, err = ws.Run(ctx, "cat src/in.txt; echo 'from pod' > out.txt", sandbox.RunOptions{}); err != nil || !strings.Contains(out.Stdout, "from host") {
		t.Fatalf("命令应能读到文件工具写入的文件: %v %+v", err, out)
	}
	if out, err = ws.Run(ctx, "pwd", sandbox.RunOptions{WorkDir: "src"}); err != nil || strings.TrimSpace(out.Stdout) != "/workspace/src" {
		t.Errorf("工作目录应相对工作区根目录: %v %q", err, out.Stdout)
	}
	data, err := ws.ReadFile(ctx, "out.txt")
	if err != nil || string(data) != "from pod\n" {
		t.Errorf("文件工具应能读到命令写入的文件: %v %q", err, data)
	}
	infos, err := ws.ListDir(ctx, "")
	if err != nil {
		t.Fatalf("ListDir: %v", err)
	}
	var names []string
	for _, i := range infos {
		names = append(names, fmt.Sprintf("%s(dir=%v)", i.Name, i.IsDir))
	}
	if strings.Join(names, " ") != "out.txt(dir=false) src(dir=true)" {
		t.Errorf("ListDir 不对（根目录下不列出 .git，按名字排序）: %v", names)
	}
	if err := ws.Delete(ctx, "out.txt"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := ws.ReadFile(ctx, "out.txt"); err == nil {
		t.Error("删除之后不应再读到文件")
	}

	// 输出过长时只保留前面一部分。
	out, err = ws.Run(ctx, "python -c 'print(\"x\" * 200000)'", sandbox.RunOptions{})
	if err != nil || !out.Truncated || len(out.Stdout) > outputLimit {
		t.Errorf("输出过长时应被截断: err=%v truncated=%v len=%d", err, out.Truncated, len(out.Stdout))
	}

	// 普通用户：pod 不以 root 运行，也拿不到特权，并且带不了访问平台的凭据。
	out, err = ws.Run(ctx, "id -u; grep -E '^CapEff' /proc/self/status; ls /var/run/secrets/kubernetes.io 2>&1 | head -1", sandbox.RunOptions{})
	if err != nil || !strings.HasPrefix(out.Stdout, fmt.Sprintf("%d\n", sandboxUser)) {
		t.Errorf("任务 pod 应以普通用户 %d 运行: %v %q", sandboxUser, err, out.Stdout)
	}
	if strings.Contains(out.Stdout, "000001ffffffffff") || strings.Contains(out.Stdout, "token") {
		t.Errorf("任务 pod 不应有全部特权，也不应带平台的凭据: %q", out.Stdout)
	}

	// git 能在工作区里正常使用（工作区属于任务用户）。
	if _, err = ws.HeadCommit(ctx); err == nil {
		t.Error("还没有任何提交时不应读到版本号")
	}
	if out, err = ws.Run(ctx, "git config user.email t@example.com && git config user.name t && git commit -q --allow-empty -m init && git rev-parse HEAD", sandbox.RunOptions{}); err != nil || len(strings.TrimSpace(out.Stdout)) != 40 {
		t.Fatalf("应能在工作区里提交: %v %q", err, out.Stdout)
	}
	commit, err := ws.HeadCommit(ctx)
	if err != nil || commit != strings.TrimSpace(out.Stdout) {
		t.Errorf("HeadCommit 应与 pod 里读到的版本号一致: %v %q", err, commit)
	}
}

// 工作区里的链接指向工作区之外时，文件工具不能顺着它读写出去。
func TestKubernetesFileToolsStayInsideTheWorkspace(t *testing.T) {
	b := k8sBackend(t)
	ctx := context.Background()
	ws, err := b.Prepare(ctx, sessionID(t, "links"), sandbox.WorkspaceSpec{})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	t.Cleanup(func() { _ = ws.Close(context.Background()) })
	if _, err = ws.Run(ctx, "mkdir -p real && ln -s /etc real/passwd && ln -s .. outside && ln -s real/loop loop", sandbox.RunOptions{}); err != nil {
		t.Fatalf("建链接: %v", err)
	}
	for _, path := range []string{"real/passwd", "outside", "loop", "../etc/passwd", "real/../../etc/passwd", "/etc/passwd"} {
		if path == "loop" {
			// 链接成环不是"越界"，但也读不到东西：按出错处理即可。
			if _, err := ws.ReadFile(ctx, path); err == nil {
				t.Errorf("读 %s 应出错", path)
			}
			continue
		}
		if _, err := ws.ReadFile(ctx, path); err == nil || !strings.Contains(err.Error(), "工作区之外") {
			t.Errorf("读 %s 应被拒绝，实际 %v", path, err)
		}
		if err := ws.WriteFile(ctx, path, []byte("x")); err == nil || !strings.Contains(err.Error(), "工作区之外") {
			t.Errorf("写 %s 应被拒绝，实际 %v", path, err)
		}
	}
	// 指向工作区内部的链接照常可用。
	if err := ws.WriteFile(ctx, "real/a.txt", []byte("in")); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if out, err := ws.Run(ctx, "ln -s real/a.txt ok && cat ok", sandbox.RunOptions{}); err != nil || strings.TrimSpace(out.Stdout) != "in" {
		t.Errorf("指向工作区内部的链接应可用: %v %q", err, out.Stdout)
	}
	if data, err := ws.ReadFile(ctx, "ok"); err != nil || string(data) != "in" {
		t.Errorf("指向工作区内部的链接应可读: %v %q", err, data)
	}
}

// 命令超时后被结束，它带起来的后台进程也被结束；之后 pod 里只剩 1 号进程，还能继续用。
func TestKubernetesTimeoutEndsTheCommandAndItsChildren(t *testing.T) {
	b := k8sBackend(t)
	ctx := context.Background()
	ws, err := b.Prepare(ctx, sessionID(t, "timeout"), sandbox.WorkspaceSpec{})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	t.Cleanup(func() { _ = ws.Close(context.Background()) })
	// 命令自己睡到超时，并且带起一个不认超时信号的后台进程。
	start := time.Now()
	out, err := ws.Run(ctx, `trap '' TERM; sleep 300 & sleep 300`, sandbox.RunOptions{Timeout: 3 * time.Second})
	if !errors.Is(err, sandbox.ErrTimeout) {
		t.Fatalf("超时后应返回 ErrTimeout，实际 %v（输出 %q）", err, out.Stdout)
	}
	if d := time.Since(start); d > 40*time.Second {
		t.Errorf("超时后应很快返回，实际用了 %s", d)
	}
	// 被结束的进程要等 pod 的 1 号进程回收之后才从 /proc 里消失，所以最多等 10 秒。
	for i := 0; i < 20; i++ {
		checked, err := ws.Run(ctx, "for d in /proc/[0-9]*; do cat $d/comm 2>/dev/null; done", sandbox.RunOptions{})
		if err != nil {
			t.Fatalf("超时之后 pod 还应能继续执行命令: %v", err)
		}
		out = checked
		if countProcesses(out.Stdout, "sleep") == 0 {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Errorf("超时的命令带起来的进程应被结束，实际还在（%q）", out.Stdout)
}

// waitGone 等一个对象在集群里消失。删除是异步的：接口返回之后对象还要过一会儿才真正删除。
func waitGone(t *testing.T, ctx context.Context, what string, get func() error) {
	t.Helper()
	err := wait.PollUntilContextCancel(ctx, 500*time.Millisecond, true, func(context.Context) (bool, error) {
		return apierrors.IsNotFound(get()), nil
	})
	if err != nil {
		t.Fatalf("%s 应被删除: %v", what, get())
	}
}

// 任务结束时只删除 pod、保留存储卷；同一会话的下一个任务接着用里面的文件；彻底关闭后存储卷也删除。
func TestKubernetesReleaseKeepsFilesForTheNextTask(t *testing.T) {
	b := k8sBackend(t)
	ctx := context.Background()
	sess := sessionID(t, "release")
	ws, err := b.Prepare(ctx, sess, sandbox.WorkspaceSpec{})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	if err := ws.WriteFile(ctx, "notes.txt", []byte("做到一半")); err != nil {
		t.Fatal(err)
	}
	if err := ws.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if err := ws.Release(ctx); err != nil {
		t.Errorf("重复 Release 应直接返回，实际 %v", err)
	}
	if _, err := ws.Run(ctx, "true", sandbox.RunOptions{}); err == nil {
		t.Error("结束运行之后不应再通过原来的句柄执行命令")
	}
	// pod 已经删除，存储卷还在。
	name := objectName(sess)
	if err := wait.PollUntilContextCancel(ctx, 500*time.Millisecond, true, func(ctx context.Context) (bool, error) {
		_, err := b.client.CoreV1().Pods(b.ns).Get(ctx, name, metav1.GetOptions{})
		return apierrors.IsNotFound(err), nil
	}); err != nil {
		t.Fatalf("Release 之后任务 pod 应被删除: %v", err)
	}
	if _, err := b.client.CoreV1().PersistentVolumeClaims(b.ns).Get(ctx, name, metav1.GetOptions{}); err != nil {
		t.Fatalf("Release 之后存储卷应保留: %v", err)
	}

	next, err := b.Prepare(ctx, sess, sandbox.WorkspaceSpec{})
	if err != nil {
		t.Fatalf("同一个会话再次准备: %v", err)
	}
	if !next.Reused() {
		t.Error("同一个会话再次准备时，应沿用上一次的工作区")
	}
	if data, err := next.ReadFile(ctx, "notes.txt"); err != nil || string(data) != "做到一半" {
		t.Fatalf("沿用的存储卷里应有上一次的文件: %v %q", err, data)
	}
	if err := next.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	waitGone(t, ctx, "Close 之后的存储卷", func() error {
		_, err := b.client.CoreV1().PersistentVolumeClaims(b.ns).Get(ctx, name, metav1.GetOptions{})
		return err
	})
	fresh, err := b.Prepare(ctx, sess, sandbox.WorkspaceSpec{})
	if err != nil {
		t.Fatalf("关闭之后再次准备: %v", err)
	}
	defer fresh.Close(context.Background())
	if fresh.Reused() {
		t.Error("关闭之后不应再沿用旧工作区")
	}
	if _, err := fresh.ReadFile(ctx, "notes.txt"); err == nil {
		t.Error("新的工作区里不应有上次的文件")
	}
}

// 执行器崩溃时没有删除 pod：下一个执行器接手时直接用还在运行的 pod，文件都还在。
func TestKubernetesWorkspaceIsReusedAfterCrash(t *testing.T) {
	b := k8sBackend(t)
	ctx := context.Background()
	sess := sessionID(t, "crash")
	ws, err := b.Prepare(ctx, sess, sandbox.WorkspaceSpec{})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	if err := ws.WriteFile(ctx, "notes.txt", []byte("做到一半")); err != nil {
		t.Fatal(err)
	}
	name := objectName(sess)
	before, err := b.client.CoreV1().Pods(b.ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// 模拟崩溃：不调用 Release、Close，直接再准备一次。
	again, err := b.Prepare(ctx, sess, sandbox.WorkspaceSpec{})
	if err != nil {
		t.Fatalf("崩溃之后再次准备: %v", err)
	}
	defer again.Close(context.Background())
	if !again.Reused() {
		t.Error("崩溃之后应沿用工作区")
	}
	after, err := b.client.CoreV1().Pods(b.ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if after.UID != before.UID {
		t.Error("还在运行的 pod 应直接接着用，不重新启动")
	}
	if data, err := again.ReadFile(ctx, "notes.txt"); err != nil || string(data) != "做到一半" {
		t.Errorf("文件应都还在: %v %q", err, data)
	}
}

// 清理：超过保留期的会话连同存储卷和 pod 一起删除，没超过的保留。
func TestKubernetesSweepRemovesStaleSessions(t *testing.T) {
	b := k8sBackend(t)
	ctx := context.Background()
	stale := sessionID(t, "stale")
	keep := sessionID(t, "keep")
	for _, sess := range []string{stale, keep} {
		ws, err := b.Prepare(ctx, sess, sandbox.WorkspaceSpec{})
		if err != nil {
			t.Fatalf("Prepare %s: %v", sess, err)
		}
		if sess == stale {
			// 留下还在运行的 pod：模拟执行器崩溃时的残留。
			_ = ws
		} else if err := ws.Release(ctx); err != nil {
			t.Fatalf("Release %s: %v", sess, err)
		}
	}
	removed, err := b.Sweep(ctx, func(sessionID string) bool { return sessionID == stale })
	if err != nil || removed != 1 {
		t.Fatalf("应清理 1 个会话，实际 %d 个，错误 %v", removed, err)
	}
	waitGone(t, ctx, "超过保留期的会话的存储卷", func() error {
		_, err := b.client.CoreV1().PersistentVolumeClaims(b.ns).Get(ctx, objectName(stale), metav1.GetOptions{})
		return err
	})
	waitGone(t, ctx, "超过保留期的会话的 pod", func() error {
		_, err := b.client.CoreV1().Pods(b.ns).Get(ctx, objectName(stale), metav1.GetOptions{})
		return err
	})
	if _, err := b.client.CoreV1().PersistentVolumeClaims(b.ns).Get(ctx, objectName(keep), metav1.GetOptions{}); err != nil {
		t.Errorf("没超过保留期的会话的存储卷应保留: %v", err)
	}
}

// 镜像不存在时很快报错，而不是一直等到超时。
func TestKubernetesBadImageFailsFast(t *testing.T) {
	b := k8sBackend(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	start := time.Now()
	_, err := b.Prepare(ctx, sessionID(t, "image"), sandbox.WorkspaceSpec{Image: "codeyard-no-such-image:latest"})
	if err == nil {
		t.Fatal("镜像不存在时应报错")
	}
	if d := time.Since(start); d > 80*time.Second {
		t.Errorf("镜像拉不下来时应很快报错，实际用了 %s: %v", d, err)
	}
	t.Logf("镜像不存在时的报错（用时 %s）: %v", time.Since(start).Round(time.Second), err)
	if !strings.Contains(err.Error(), "镜像") {
		t.Errorf("报错应说明与镜像有关: %v", err)
	}
}

// 带凭据拉取仓库：凭据错了时带着原因报错，报错里不出现凭据。
func TestKubernetesCheckoutFailureHidesTheToken(t *testing.T) {
	b := k8sBackend(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	_, err := b.Prepare(ctx, sessionID(t, "checkout"), sandbox.WorkspaceSpec{
		RepoURL: "https://github.com/codeyard-does-not-exist/nothing", Token: "ghp_this_is_a_secret", BaseBranch: "main",
	})
	if err == nil {
		t.Fatal("仓库不存在时应报错")
	}
	t.Logf("拉取失败时的报错: %v", err)
	if strings.Contains(err.Error(), "ghp_this_is_a_secret") {
		t.Errorf("报错里不应出现凭据: %v", err)
	}
	if !strings.Contains(err.Error(), "拉取仓库失败") {
		t.Errorf("报错应说明是拉取仓库失败: %v", err)
	}
}
