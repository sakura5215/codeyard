package sandbox

import (
	"context"
	"os"
	"testing"
)

func TestWorkspaceIsReusedAfterCrash(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	b := NewLocalBackend(root)

	// 第一次运行：写了文件，然后进程"崩溃"，没有调用 Close。
	ws, err := b.Prepare(ctx, "task-a", WorkspaceSpec{})
	if err != nil {
		t.Fatal(err)
	}
	if ws.Reused() {
		t.Error("第一次准备工作区不应被认作沿用")
	}
	if err := ws.WriteFile(ctx, "notes.txt", []byte("做到一半")); err != nil {
		t.Fatal(err)
	}

	// 恢复运行：同一个任务再次准备工作区，拿到的还是原来的文件。
	ws2, err := b.Prepare(ctx, "task-a", WorkspaceSpec{})
	if err != nil {
		t.Fatal(err)
	}
	if !ws2.Reused() {
		t.Fatal("上次留下的工作区应被沿用")
	}
	data, err := ws2.ReadFile(ctx, "notes.txt")
	if err != nil || string(data) != "做到一半" {
		t.Fatalf("沿用的工作区里应保留之前的文件: %v %q", err, data)
	}

	// 正常结束：关闭后再准备，得到的是全新的空工作区。
	if err := ws2.Close(ctx); err != nil {
		t.Fatal(err)
	}
	ws3, err := b.Prepare(ctx, "task-a", WorkspaceSpec{})
	if err != nil {
		t.Fatal(err)
	}
	defer ws3.Close(ctx)
	if ws3.Reused() {
		t.Error("关闭之后不应再沿用旧工作区")
	}
	if _, err := ws3.ReadFile(ctx, "notes.txt"); err == nil {
		t.Error("新的工作区里不应有上次的文件")
	}
}

// 任务结束时只"结束运行"（Release）：文件留着，之后的任务拿到的还是这些文件。
// 会话彻底不要了才 Close：目录被删除。
func TestReleaseKeepsFilesForTheNextTask(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	b := NewLocalBackend(root)
	ws, err := b.Prepare(ctx, "session", WorkspaceSpec{})
	if err != nil {
		t.Fatal(err)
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
	if _, err := ws.ReadFile(ctx, "notes.txt"); err == nil {
		t.Error("结束运行之后不应再通过原来的句柄读写文件")
	}
	next, err := b.Prepare(ctx, "session", WorkspaceSpec{})
	if err != nil {
		t.Fatal(err)
	}
	if data, err := next.ReadFile(ctx, "notes.txt"); err != nil || string(data) != "做到一半" {
		t.Fatalf("下一个任务应看到上一次留下的文件: %v %q", err, data)
	}
	if err := next.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(workspaceDir(root, "session")); !os.IsNotExist(err) {
		t.Error("Close 之后目录应被删除")
	}
}

func TestSweepRemovesOnlyFinishedWorkspaces(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	b := NewLocalBackend(root)
	for _, id := range []string{"finished", "running"} {
		ws, err := b.Prepare(ctx, id, WorkspaceSpec{})
		if err != nil {
			t.Fatal(err)
		}
		_ = ws.WriteFile(ctx, "x.txt", []byte("x"))
	}
	cleaner, ok := b.(Cleaner)
	if !ok {
		t.Fatal("本地后端应支持清理残留工作区")
	}
	n, err := cleaner.Sweep(ctx, func(taskID string) bool { return taskID == "finished" })
	if err != nil || n != 1 {
		t.Fatalf("应只清理已结束任务的工作区: %d %v", n, err)
	}
	if _, err := os.Stat(workspaceDir(root, "finished")); !os.IsNotExist(err) {
		t.Error("已结束任务的工作区应被删除")
	}
	if _, err := os.Stat(workspaceDir(root, "running")); err != nil {
		t.Error("还在运行的任务的工作区不应被删除")
	}
}
