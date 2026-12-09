package sandbox

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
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

func TestWithTokenAndScrub(t *testing.T) {
	u, err := withToken("https://github.com/o/r.git", "secret")
	if err != nil {
		t.Fatalf("withToken: %v", err)
	}
	if u != "https://oauth2:secret@github.com/o/r.git" {
		t.Errorf("带凭据的地址不对: %s", u)
	}
	if _, err := withToken("git@github.com:o/r.git", "secret"); err == nil {
		t.Errorf("非 HTTP 地址带凭据应报错")
	}
	scrubbed := scrubToken(errors.New("failed to clone https://oauth2:secret@github.com/o/r.git"), "secret")
	if strings.Contains(scrubbed.Error(), "secret") {
		t.Errorf("错误信息里不应残留凭据: %v", scrubbed)
	}
}
