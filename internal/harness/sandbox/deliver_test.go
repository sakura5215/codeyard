package sandbox

import (
	"context"
	"encoding/base64"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func base64Of(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

// newOrigin 建一个远端仓库供测试克隆和推送。dir 是仓库目录（不是 bare：本地路径可以直接推到非 bare 仓库）。
func newOrigin(t *testing.T, dir string) string {
	t.Helper()
	run := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-c", "user.name=t", "-c", "user.email=t@t"}, args...)...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	run("init", "-q", "-b", "main")
	if err := os.WriteFile(filepath.Join(dir, "f.txt"), []byte("v1"), 0o644); err != nil {
		t.Fatal(err)
	}
	run("add", ".")
	run("commit", "-q", "-m", "init")
	return dir
}

// originBranches 列出远端仓库的分支。
func originBranches(t *testing.T, dir string) map[string]bool {
	t.Helper()
	cmd := exec.Command("git", "branch", "--format=%(refname:short)")
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git branch: %v: %s", err, out)
	}
	branches := map[string]bool{}
	for _, b := range strings.Fields(string(out)) {
		branches[b] = true
	}
	return branches
}

func TestLocalWorkspaceDeliver(t *testing.T) {
	ctx := context.Background()
	origin := newOrigin(t, t.TempDir())
	ws, err := NewLocalBackend(t.TempDir()).Prepare(ctx, "d1", WorkspaceSpec{
		RepoURL: origin, BaseBranch: "main", Branch: "codeyard/task-1",
	})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	defer ws.Close(ctx)

	// 没有改动：不提交不推送。
	res, err := ws.Deliver(ctx, DeliverSpec{Branch: "codeyard/deliver-d1", Message: "交付"})
	if err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	if res.Changed || res.Commit != "" {
		t.Errorf("没有改动时不应交付，实际 %+v", res)
	}
	if b := originBranches(t, origin); b["codeyard/deliver-d1"] {
		t.Errorf("没有改动时不应推送分支")
	}

	// 有改动：提交并推送到交付分支。
	if err := ws.WriteFile(ctx, "f.txt", []byte("v2")); err != nil {
		t.Fatal(err)
	}
	res, err = ws.Deliver(ctx, DeliverSpec{Branch: "codeyard/deliver-d1", Message: "任务 d1\n\n改 f.txt"})
	if err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	if !res.Changed || res.Commit == "" || res.Branch != "codeyard/deliver-d1" {
		t.Fatalf("交付结果不对: %+v", res)
	}
	b := originBranches(t, origin)
	if !b["codeyard/deliver-d1"] {
		t.Errorf("远端应有交付分支 codeyard/deliver-d1，实际 %v", b)
	}
	// 推上去的分支内容正确：克隆下来看。
	clone := t.TempDir()
	cmd := exec.Command("git", "clone", "-q", "--branch", "codeyard/deliver-d1", origin, clone)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("clone: %v: %s", err, out)
	}
	data, err := os.ReadFile(filepath.Join(clone, "f.txt"))
	if err != nil || string(data) != "v2" {
		t.Errorf("交付分支的内容不对: %v, %q", err, data)
	}
	// 提交的作者是平台固定的身份。
	cmd = exec.Command("git", "log", "-1", "--format=%an <%ae>")
	cmd.Dir = clone
	out, err := cmd.CombinedOutput()
	if err != nil || strings.TrimSpace(string(out)) != CommitAuthorName+" <"+CommitAuthorEmail+">" {
		t.Errorf("交付提交的作者不对: %q (%v)", out, err)
	}

	// 再改再推：同一个交付分支继续前进（任务恢复后再次交付的情形）。
	if err := ws.WriteFile(ctx, "f.txt", []byte("v3")); err != nil {
		t.Fatal(err)
	}
	if _, err := ws.Deliver(ctx, DeliverSpec{Branch: "codeyard/deliver-d1", Message: "再次交付"}); err != nil {
		t.Fatalf("第二次 Deliver: %v", err)
	}
	cmd = exec.Command("git", "-C", clone, "pull", "-q")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("pull: %v: %s", err, out)
	}
	data, err = os.ReadFile(filepath.Join(clone, "f.txt"))
	if err != nil || string(data) != "v3" {
		t.Errorf("第二次交付后的内容不对: %v, %q", err, data)
	}
}

// TestDeliverKeepsTokenOutOfWorkspace 验证凭据不落进工作区：
// git 会把克隆用的地址写进 .git/config，凭据嵌在地址里就等于交给了任务代码。
// 交付改成凭据只走命令行的 extraheader，工作区里的地址必须是干净的。
func TestDeliverKeepsTokenOutOfWorkspace(t *testing.T) {
	ctx := context.Background()
	origin := newOrigin(t, t.TempDir())
	// 模拟一个带凭据的地址克隆：本地路径传 file:// 形式。凭据无法在 file:// 上生效，
	// 这里验证的是"地址原样落盘、凭据不进地址"的机制。
	ws, err := NewLocalBackend(t.TempDir()).Prepare(ctx, "d2", WorkspaceSpec{
		RepoURL: "file:///" + filepath.ToSlash(origin), BaseBranch: "main", Branch: "codeyard/task-1",
		Token: "secret-token",
	})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	defer ws.Close(ctx)
	out, err := ws.Run(ctx, "git config --get remote.origin.url", RunOptions{})
	if err != nil {
		t.Fatalf("读取 remote.origin.url: %v", err)
	}
	if strings.Contains(out.Stdout, "secret-token") {
		t.Errorf("工作区里的仓库地址不应含凭据: %q", out.Stdout)
	}
	// extraheader 的凭据形态也不该落盘（键未设置时 git 输出为空、退出码非零，
	// 沙箱的 Run 不把退出码当错误，所以看输出为空即可）。
	out, err = ws.Run(ctx, "git config --get http.extraheader", RunOptions{})
	if err != nil && out.Stdout != "" {
		// Run 返回了错误时更不该有内容。
		t.Errorf("读取 http.extraheader: %v: %q", err, out.Stdout)
	}
	if strings.Contains(out.Stdout, "secret-token") ||
		strings.Contains(out.Stdout, base64Of("oauth2:secret-token")) {
		t.Errorf("http.extraheader 不应写进工作区配置，实际 %q", out.Stdout)
	}
}
