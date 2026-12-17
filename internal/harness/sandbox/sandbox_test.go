package sandbox

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestLocalWorkspaceFilesAndCommands(t *testing.T) {
	ctx := context.Background()
	b := NewLocalBackend(t.TempDir())
	ws, err := b.Prepare(ctx, "t1", WorkspaceSpec{})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	defer ws.Close(ctx)

	if err := ws.WriteFile(ctx, "src/a.txt", []byte("hello")); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	data, err := ws.ReadFile(ctx, "src/a.txt")
	if err != nil || string(data) != "hello" {
		t.Fatalf("ReadFile: %v, %q", err, data)
	}
	entries, err := ws.ListDir(ctx, "")
	if err != nil {
		t.Fatalf("ListDir: %v", err)
	}
	if len(entries) != 1 || entries[0].Name != "src" || !entries[0].IsDir {
		t.Errorf("ListDir 结果不对: %+v", entries)
	}

	if err := ws.WriteFile(ctx, "../escape.txt", nil); err == nil {
		t.Errorf("写入工作区之外的路径应被拒绝")
	}
	if _, err := ws.ReadFile(ctx, "/etc/passwd"); err == nil {
		t.Errorf("读取绝对路径应被拒绝")
	}

	out, err := ws.Run(ctx, "echo out; echo err 1>&2; exit 3", RunOptions{})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if out.ExitCode != 3 || !strings.Contains(out.Stdout, "out") || !strings.Contains(out.Stdout, "err") {
		t.Errorf("Run 结果不对: %+v", out)
	}

	workdirOut, err := ws.Run(ctx, "pwd", RunOptions{WorkDir: "src"})
	if err != nil {
		t.Fatalf("Run in src: %v", err)
	}
	if !strings.Contains(filepath.ToSlash(workdirOut.Stdout), "/src") {
		t.Errorf("WorkDir 未生效: %q", workdirOut.Stdout)
	}
}

func TestLocalWorkspaceTimeoutAndTruncation(t *testing.T) {
	ctx := context.Background()
	ws, err := NewLocalBackend(t.TempDir()).Prepare(ctx, "t2", WorkspaceSpec{})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	defer ws.Close(ctx)

	started := time.Now()
	_, err = ws.Run(ctx, "sleep 5", RunOptions{Timeout: time.Second})
	if !errors.Is(err, ErrTimeout) {
		t.Errorf("超时应返回 ErrTimeout，实际 %v", err)
	}
	if time.Since(started) > 4*time.Second {
		t.Errorf("超时后命令应很快被终止，实际用了 %v", time.Since(started))
	}

	out, err := ws.Run(ctx, "head -c 200000 /dev/zero | tr '\\0' 'x'", RunOptions{})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !out.Truncated || len(out.Stdout) != outputLimit {
		t.Errorf("输出应被截断到 %d 字节，实际长度 %d，truncated=%v", outputLimit, len(out.Stdout), out.Truncated)
	}
}

func TestLocalWorkspaceClonesRepo(t *testing.T) {
	ctx := context.Background()
	origin := t.TempDir()
	run := func(dir string, args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-c", "user.name=t", "-c", "user.email=t@t"}, args...)...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	run(origin, "init", "-q", "-b", "main")
	if err := os.WriteFile(filepath.Join(origin, "f.txt"), []byte("v1"), 0o644); err != nil {
		t.Fatal(err)
	}
	run(origin, "add", ".")
	run(origin, "commit", "-q", "-m", "init")

	ws, err := NewLocalBackend(t.TempDir()).Prepare(ctx, "t3", WorkspaceSpec{
		RepoURL: origin, BaseBranch: "main", Branch: "codeyard/task-1",
	})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	defer ws.Close(ctx)
	data, err := ws.ReadFile(ctx, "f.txt")
	if err != nil || string(data) != "v1" {
		t.Fatalf("克隆后的文件不对: %v, %q", err, data)
	}
	out, err := ws.Run(ctx, "git branch --show-current", RunOptions{})
	if err != nil || strings.TrimSpace(out.Stdout) != "codeyard/task-1" {
		t.Errorf("应位于任务分支，实际 %q (%v)", out.Stdout, err)
	}
}

func TestLocalWorkspaceClosed(t *testing.T) {
	ctx := context.Background()
	ws, err := NewLocalBackend(t.TempDir()).Prepare(ctx, "t4", WorkspaceSpec{})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	if err := ws.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := ws.Close(ctx); err != nil {
		t.Errorf("重复 Close 应直接返回，实际 %v", err)
	}
	if _, err := ws.ReadFile(ctx, "x"); !errors.Is(err, ErrClosed) {
		t.Errorf("关闭后读取应返回 ErrClosed，实际 %v", err)
	}
}

func TestScrubToken(t *testing.T) {
	scrubbed := scrubToken(errors.New("failed to clone https://oauth2:secret@github.com/o/r.git"), "secret")
	if strings.Contains(scrubbed.Error(), "secret") {
		t.Errorf("错误信息里不应残留凭据: %v", scrubbed)
	}
	// extraheader 的 base64 形态也要被换掉。
	header := base64.StdEncoding.EncodeToString([]byte("oauth2:secret"))
	if got := scrubTokenString("usage: "+header, "secret"); strings.Contains(got, header) {
		t.Errorf("错误信息里不应残留凭据的编码形态: %v", got)
	}
	if got := scrubTokenString("plain message", ""); got != "plain message" {
		t.Errorf("没有凭据时文本应原样返回: %v", got)
	}
}

// makeLink 在 link 处建一个指向 target 的链接。
// Windows 上创建符号链接需要管理员权限或开发者模式，没有权限时改用目录联接（junction）：
// 它同样是一个指向别处的目录入口，效果相同。
func makeLink(t *testing.T, target, link string) error {
	t.Helper()
	if err := os.Symlink(target, link); err == nil {
		return nil
	} else if runtime.GOOS != "windows" {
		return err
	}
	out, err := exec.Command("cmd", "/c", "mklink", "/J", link, target).CombinedOutput()
	if err != nil {
		return fmt.Errorf("%v: %s", err, out)
	}
	return nil
}

// 工作区里的符号链接可以指向工作区之外。文件工具在宿主机上读写时不能顺着链接出去。
func TestFileToolsDoNotFollowLinksOutOfTheWorkspace(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()
	b := NewLocalBackend(root)
	ws, err := b.Prepare(ctx, "t-links", WorkspaceSpec{})
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close(ctx)
	dir := workspaceDir(root, "t-links")
	outside := filepath.Join(root, "outside")
	if err := os.Mkdir(outside, 0o755); err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(outside)
	if err := makeLink(t, outside, filepath.Join(dir, "dirlink")); err != nil {
		t.Skipf("这台机器上不能创建链接，跳过: %v", err)
	}
	if err := ws.WriteFile(ctx, "dirlink/new.txt", []byte("x")); err == nil {
		t.Errorf("经由指向工作区之外的目录链接写入应被拒绝")
	}
	if err := ws.WriteFile(ctx, "dirlink", []byte("x")); err == nil {
		t.Errorf("写入指向工作区之外的目录链接应被拒绝")
	}
	if _, err := ws.ListDir(ctx, "dirlink"); err == nil {
		t.Errorf("列出指向工作区之外的目录链接应被拒绝")
	}
	// Windows 上不能创建文件链接，用一个目录里的文件代替验证读取。
	if runtime.GOOS != "windows" {
		if err := os.Symlink("/etc/passwd", filepath.Join(dir, "filelink")); err != nil {
			t.Fatal(err)
		}
		if _, err := ws.ReadFile(ctx, "filelink"); err == nil {
			t.Errorf("读取指向工作区之外的符号链接应被拒绝")
		}
	}
	// 指向工作区之内的链接照常可用。
	if err := os.Mkdir(filepath.Join(dir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "sub", "real.txt"), []byte("inside"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := makeLink(t, filepath.Join(dir, "sub"), filepath.Join(dir, "insidelink")); err != nil {
		t.Skipf("这台机器上不能创建链接，跳过: %v", err)
	}
	if data, err := ws.ReadFile(ctx, "insidelink/real.txt"); err != nil || string(data) != "inside" {
		t.Errorf("指向工作区之内的链接应能读取: %v %q", err, data)
	}
}

// 路径解析在不同系统上都要得到完整的绝对路径（Windows 上卷名后面必须跟根目录）。
func TestEvalLinksKeepsTheAbsolutePath(t *testing.T) {
	root, err := filepath.Abs(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	got, err := evalLinks(filepath.Join(root, "a", "b.txt"))
	if err != nil || got != filepath.Join(root, "a", "b.txt") {
		t.Errorf("没有链接时原样返回绝对路径: %q %v", got, err)
	}
	if got, err := evalLinks(root); err != nil || got != root {
		t.Errorf("根目录本身: %q %v", got, err)
	}
}
