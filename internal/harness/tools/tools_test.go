package tools

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sakura5215/codeyard/internal/harness/policy"
	"github.com/sakura5215/codeyard/internal/harness/sandbox"
	"github.com/sakura5215/codeyard/internal/llm"
)

type recorder struct {
	called   []string
	finished []Outcome
}

// limitedTool 是一个只属于测试工具集的只读工具。
type limitedTool struct{ ReadFile }

func (limitedTool) Spec() Spec {
	s := (&ReadFile{}).Spec()
	s.Name = "limited"
	return s
}

func (r *recorder) OnCalled(call llm.ToolCall) { r.called = append(r.called, call.Name) }
func (r *recorder) OnFinished(o Outcome)       { r.finished = append(r.finished, o) }

func testWorkspace(t *testing.T) sandbox.Workspace {
	t.Helper()
	ws, err := sandbox.NewLocalBackend(t.TempDir()).Prepare(context.Background(), "t", sandbox.WorkspaceSpec{})
	if err != nil {
		t.Fatalf("准备工作区: %v", err)
	}
	t.Cleanup(func() { ws.Close(context.Background()) })
	return ws
}

func testExecutor(t *testing.T, dec policy.Decider) (*Executor, *Registry, *recorder) {
	t.Helper()
	reg := NewRegistry()
	if err := RegisterBuiltin(reg); err != nil {
		t.Fatalf("登记内置工具: %v", err)
	}
	rec := &recorder{}
	return NewExecutor(reg, dec, ExecutorOptions{Observe: rec, MaxOutput: 1000}), reg, rec
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("序列化参数: %v", err)
	}
	return raw
}

func TestApplyPatchUpdateAddDelete(t *testing.T) {
	ctx := context.Background()
	ws := testWorkspace(t)
	if err := ws.WriteFile(ctx, "main.go", []byte("package main\n\nfunc main() {\n\tprintln(\"old\")\n}\n")); err != nil {
		t.Fatal(err)
	}
	tool := &ApplyPatch{}
	patch := `*** Begin Patch
*** Update File: main.go
@@ func main() {
 func main() {
-	println("old")
+	println("new")
 }
*** Add File: util.go
+package main
+
+func helper() int { return 1 }
*** Delete File: gone.txt
*** End Patch
`
	if err := ws.WriteFile(ctx, "gone.txt", []byte("x\n")); err != nil {
		t.Fatal(err)
	}
	res, err := tool.Run(ctx, ws, Call{ID: "c1", Args: mustJSON(t, map[string]string{"patch": patch})})
	if err != nil || res.Err != nil {
		t.Fatalf("应用补丁: %+v %v", res, err)
	}
	got, _ := ws.ReadFile(ctx, "main.go")
	want := "package main\n\nfunc main() {\n\tprintln(\"new\")\n}\n"
	if string(got) != want {
		t.Errorf("main.go 内容不对:\n得到:\n%s\n期望:\n%s", got, want)
	}
	added, _ := ws.ReadFile(ctx, "util.go")
	if !strings.Contains(string(added), "func helper() int { return 1 }") {
		t.Errorf("新建文件内容不对: %q", added)
	}
	if _, err := ws.ReadFile(ctx, "gone.txt"); err == nil {
		t.Errorf("gone.txt 应被删除")
	}
}

func TestApplyPatchMismatchWritesNothing(t *testing.T) {
	ctx := context.Background()
	ws := testWorkspace(t)
	original := "a\nb\nc\n"
	if err := ws.WriteFile(ctx, "f.txt", []byte(original)); err != nil {
		t.Fatal(err)
	}
	patch := `*** Begin Patch
*** Update File: f.txt
@@
-not-there
+x
*** Add File: new.txt
+hi
*** End Patch
`
	res, err := (&ApplyPatch{}).Run(ctx, ws, Call{Args: mustJSON(t, map[string]string{"patch": patch})})
	if err != nil || res.Err == nil {
		t.Fatalf("上下文对不上时应报错，实际 %+v %v", res, err)
	}
	if !strings.Contains(res.Err.Error(), "上下文对不上") {
		t.Errorf("错误信息应说明原因: %v", res.Err)
	}
	got, _ := ws.ReadFile(ctx, "f.txt")
	if string(got) != original {
		t.Errorf("补丁失败时原文件不应被修改: %q", got)
	}
	if _, err := ws.ReadFile(ctx, "new.txt"); err == nil {
		t.Errorf("补丁失败时不应新建文件")
	}
}

func TestApplyPatchRejectsEscapingPath(t *testing.T) {
	ctx := context.Background()
	ws := testWorkspace(t)
	res, _ := (&ApplyPatch{}).Run(ctx, ws, Call{Args: mustJSON(t, map[string]string{
		"patch": "*** Begin Patch\n*** Add File: ../escape.txt\n+x\n*** End Patch\n",
	})})
	if res.Err == nil || !strings.Contains(res.Err.Error(), "工作区之外") {
		t.Errorf("越出工作区的路径应被拒绝，实际 %+v", res)
	}
}

func TestBuiltinReadListWrite(t *testing.T) {
	ctx := context.Background()
	ws := testWorkspace(t)
	if _, err := (&WriteFile{}).Run(ctx, ws, Call{Args: mustJSON(t, map[string]string{"path": "src/a.txt", "content": "l1\nl2\n"})}); err != nil {
		t.Fatal(err)
	}
	res, err := (&ListDir{}).Run(ctx, ws, Call{Args: mustJSON(t, map[string]string{})})
	if err != nil || !strings.Contains(res.Output, "src/") {
		t.Errorf("ListDir: %+v %v", res, err)
	}
	res, err = (&ReadFile{}).Run(ctx, ws, Call{Args: mustJSON(t, map[string]string{"path": "src/a.txt"})})
	if err != nil || !strings.Contains(res.Output, "     1\tl1") || !strings.Contains(res.Output, "     2\tl2") {
		t.Errorf("ReadFile 应带行号: %+v %v", res, err)
	}
	res, _ = (&ReadFile{}).Run(ctx, ws, Call{Args: mustJSON(t, map[string]string{"path": "nope.txt"})})
	if res.Err == nil {
		t.Errorf("读取不存在的文件应报错")
	}
	res, _ = (&ReadFile{}).Run(ctx, ws, Call{Args: mustJSON(t, map[string]string{"path": "src/a.txt"})})
	if strings.Contains(res.Output, "未显示") {
		t.Errorf("文件已读完时不应提示还有未显示的行: %q", res.Output)
	}
}

func TestExecutorEnforcesPolicyAndToolsets(t *testing.T) {
	ctx := context.Background()
	ws := testWorkspace(t)
	exec, reg, rec := testExecutor(t, policy.DefaultDecider())

	// 只属于其他工具集的只读工具，在 coder 工具集里调用应被拒绝。
	if err := reg.Register(&limitedTool{}, RegisterOptions{ReadOnly: true, Risk: policy.RiskSafe, Toolsets: []string{"other"}}); err != nil {
		t.Fatal(err)
	}
	calls := []llm.ToolCall{
		{ID: "1", Name: "run_command", Args: mustJSON(t, map[string]string{"command": "rm -rf /"})},
		{ID: "2", Name: "limited", Args: mustJSON(t, map[string]string{"path": "x"})},
		{ID: "3", Name: "run_command", Args: mustJSON(t, map[string]string{"command": "echo hi > out.txt"})},
	}
	outcomes := exec.Execute(ctx, calls, "coder", ws)
	if len(outcomes) != 3 {
		t.Fatalf("结果数量不对: %d", len(outcomes))
	}
	if !outcomes[0].Denied || !errors.Is(outcomes[0].Err, ErrDenied) {
		t.Errorf("危险命令应被拒绝: %+v", outcomes[0])
	}
	if !outcomes[1].Denied || !strings.Contains(outcomes[1].Output, "不在本次任务") {
		t.Errorf("工具集之外的调用应被拒绝: %+v", outcomes[1])
	}
	if outcomes[2].Err != nil || !strings.Contains(outcomes[2].Output, "退出码 0") {
		t.Errorf("普通命令应正常执行: %+v", outcomes[2])
	}
	if len(rec.called) != 1 || rec.called[0] != "run_command" {
		t.Errorf("只有真正执行的调用才应触发 OnCalled: %+v", rec.called)
	}
	if len(rec.finished) != 3 || !rec.finished[0].Denied || !rec.finished[1].Denied {
		t.Errorf("每个调用都应触发 OnFinished，包括被拒绝的: %+v", rec.finished)
	}
	if data, _ := ws.ReadFile(ctx, "out.txt"); strings.TrimSpace(string(data)) != "hi" {
		t.Errorf("命令应实际生效: %q", data)
	}
}

func TestExecutorReadOnlyCallsRunInParallel(t *testing.T) {
	ctx := context.Background()
	ws := testWorkspace(t)
	exec, _, _ := testExecutor(t, nil)
	if err := ws.WriteFile(ctx, "a.txt", []byte("A")); err != nil {
		t.Fatal(err)
	}
	calls := []llm.ToolCall{
		{ID: "1", Name: "read_file", Args: mustJSON(t, map[string]string{"path": "a.txt"})},
		{ID: "2", Name: "list_dir", Args: mustJSON(t, map[string]string{})},
	}
	started := time.Now()
	outcomes := exec.Execute(ctx, calls, "coder", ws)
	if time.Since(started) > 2*time.Second {
		t.Errorf("只读调用应并发执行")
	}
	for i, o := range outcomes {
		if o.Err != nil || o.Call.ID != calls[i].ID {
			t.Errorf("第 %d 个结果不对: %+v", i, o)
		}
	}
}

func TestExecuteEachDeliversEveryOutcomeOnce(t *testing.T) {
	ctx := context.Background()
	ws := testWorkspace(t)
	exec, _, _ := testExecutor(t, nil)
	calls := []llm.ToolCall{
		{ID: "1", Name: "list_dir", Args: mustJSON(t, map[string]string{})},
		{ID: "2", Name: "list_dir", Args: mustJSON(t, map[string]string{})},
		{ID: "3", Name: "nope"},
	}
	var mu sync.Mutex
	seen := map[string]int{}
	ids := []string{}
	exec.ExecuteEach(ctx, calls, "coder", ws, func(o Outcome) {
		mu.Lock()
		defer mu.Unlock()
		seen[o.Call.ID]++
		ids = append(ids, o.Call.ID)
	})
	if len(seen) != 3 || seen["1"] != 1 || seen["2"] != 1 || seen["3"] != 1 {
		t.Errorf("每个调用应恰好交付一次: %v", seen)
	}
	// 并发执行的只读工具按结束先后交付，调用方不能假定顺序。
	_ = ids
}

func TestExecutorUnknownTool(t *testing.T) {
	exec, _, _ := testExecutor(t, nil)
	outcomes := exec.Execute(context.Background(), []llm.ToolCall{{ID: "1", Name: "nope"}}, "coder", testWorkspace(t))
	if len(outcomes) != 1 || outcomes[0].Err == nil || !strings.Contains(outcomes[0].Output, "没有名为 nope") {
		t.Errorf("未知工具应返回错误结果: %+v", outcomes)
	}
}

func TestRegistryRejectsBadRegistrations(t *testing.T) {
	reg := NewRegistry()
	if err := reg.Register(&ReadFile{}, RegisterOptions{ReadOnly: true, Risk: policy.RiskWrite}); err == nil {
		t.Errorf("只读工具的风险等级不是 RiskSafe 时应报错")
	}
	if err := RegisterBuiltin(reg); err != nil {
		t.Fatal(err)
	}
	if err := reg.Register(&ReadFile{}, RegisterOptions{ReadOnly: true}); err == nil {
		t.Errorf("重复登记应报错")
	}
	if names := reg.Names("coder"); len(names) != 5 {
		t.Errorf("coder 工具集应有 5 个工具，实际 %v", names)
	}
	defs, _ := reg.Definitions("coder")
	if len(defs) != 5 || defs[0].Name != "read_file" {
		t.Errorf("工具定义顺序应与登记顺序一致: %+v", defs)
	}
}
