package worker

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/sakura5215/codeyard/internal/deliver"
	"github.com/sakura5215/codeyard/internal/store"
)

// 本文件测试交付闭环：任务成功结束后由平台推送交付分支、创建合并请求。
// 需要真实的 MySQL 和 Kafka（见 testEnv），否则跳过。

// newOrigin 建一个本地仓库当远端：克隆来源和推送目标都是它。
func newOrigin(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	run := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-c", "user.name=t", "-c", "user.email=t@t"}, args...)...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	run("init", "-q", "-b", "main")
	if err := os.WriteFile(filepath.Join(dir, "f.txt"), []byte("v1"), 0o644); err != nil {
		t.Fatal(err)
	}
	run("add", ".")
	run("commit", "-q", "-m", "init")
	return dir
}

// originHas 判断远端仓库里有没有某个分支。
func originHas(t *testing.T, dir, branch string) bool {
	t.Helper()
	cmd := exec.Command("git", "show-ref", "--verify", "--quiet", "refs/heads/"+branch)
	cmd.Dir = dir
	return cmd.Run() == nil
}

// TaskDeliverEndToEnd：模型写文件 → 任务成功 → 平台推送 codeyard/deliver-<任务> 分支 → fake 合并请求创建。
func TestTaskDeliverEndToEnd(t *testing.T) {
	st, brokers := testEnv(t)
	cleanAll(t, os.Getenv("CODEYARD_TEST_MYSQL_DSN"))
	origin := newOrigin(t)
	ctx := context.Background()

	name := "worker-租户-交付-" + filepath.Base(t.TempDir())
	if err := st.CreateTenant(ctx, store.Tenant{Name: name, QuotaLimit: 1_000_000}); err != nil {
		t.Fatal(err)
	}
	tenant, err := st.GetTenantByName(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	_, tasks, err := st.CreateBatchWithTasks(ctx, store.Batch{TenantID: tenant.ID, Instruction: "改 f.txt", Model: "scripted", MaxRuntimeSeconds: 60},
		// RSI 关掉：这里只测交付链的事件顺序。
		[]store.TaskInput{{RepoURL: origin, BaseBranch: "main", RSI: &testRSIOff}})
	if err != nil {
		t.Fatal(err)
	}
	task := tasks[0]
	if !task.Deliver {
		t.Fatalf("默认应交付")
	}

	provider := &scripted{}
	w := newTestWorker(t, st, brokers, provider, func(c *Config) {
		c.PR = deliver.NewFake()
	})
	startWorker(t, w)
	time.Sleep(3 * time.Second)
	publishTask(t, w.prod, task.ID, task.TenantID)
	done := waitForTask(t, st, task.ID)
	if done.Status != store.StatusSucceeded {
		t.Fatalf("任务应成功: %+v", done)
	}
	var result runResult
	if err := json.Unmarshal([]byte(done.Result), &result); err != nil {
		t.Fatalf("任务结果不是 JSON: %s", err)
	}
	branch := "codeyard/deliver-" + string(task.ID)
	if result.Deliver == nil {
		t.Fatalf("结果里应有交付信息: %s", done.Result)
	}
	if result.Deliver.Status != "pushed" || result.Deliver.Branch != branch || result.Deliver.Commit == "" {
		t.Errorf("交付信息不对: %+v", result.Deliver)
	}
	if result.Deliver.PRURL == "" {
		t.Errorf("fake 合并请求服务应返回地址: %+v", result.Deliver)
	}
	if !originHas(t, origin, branch) {
		t.Errorf("远端仓库应有交付分支 %s", branch)
	}
	// 交付结果也发了事件，在结束事件之后。
	evs, err := st.ReplayEvents(ctx, task.ID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	last := evs[len(evs)-1]
	if last.Type != "run_delivered" {
		t.Fatalf("最后一条事件应是 run_delivered，实际 %s（共 %d 条）", last.Type, len(evs))
	}
	var payload struct {
		Status string `json:"status"`
		Branch string `json:"branch"`
		PRURL  string `json:"pr_url"`
	}
	if err := json.Unmarshal(last.Payload, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Status != "pushed" || payload.Branch != branch || payload.PRURL != result.Deliver.PRURL {
		t.Errorf("交付事件的内容不对: %+v", payload)
	}
}

// TaskDeliverDisabled：提交时显式关掉交付，任务成功后不推送。
func TestTaskDeliverDisabled(t *testing.T) {
	st, brokers := testEnv(t)
	cleanAll(t, os.Getenv("CODEYARD_TEST_MYSQL_DSN"))
	origin := newOrigin(t)
	ctx := context.Background()

	name := "worker-租户-不交付-" + filepath.Base(t.TempDir())
	if err := st.CreateTenant(ctx, store.Tenant{Name: name, QuotaLimit: 1_000_000}); err != nil {
		t.Fatal(err)
	}
	tenant, err := st.GetTenantByName(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	no := false
	_, tasks, err := st.CreateBatchWithTasks(ctx, store.Batch{TenantID: tenant.ID, Instruction: "改 f.txt", Model: "scripted", MaxRuntimeSeconds: 60},
		[]store.TaskInput{{RepoURL: origin, BaseBranch: "main", Deliver: &no}})
	if err != nil {
		t.Fatal(err)
	}
	task := tasks[0]
	if task.Deliver {
		t.Fatalf("显式关闭后不应交付")
	}

	w := newTestWorker(t, st, brokers, &scripted{}, func(c *Config) {
		c.PR = deliver.NewFake()
	})
	startWorker(t, w)
	time.Sleep(3 * time.Second)
	publishTask(t, w.prod, task.ID, task.TenantID)
	done := waitForTask(t, st, task.ID)
	if done.Status != store.StatusSucceeded {
		t.Fatalf("任务应成功: %+v", done)
	}
	var result runResult
	if err := json.Unmarshal([]byte(done.Result), &result); err != nil {
		t.Fatal(err)
	}
	if result.Deliver != nil {
		t.Errorf("关闭交付时结果里不应有交付信息: %+v", result.Deliver)
	}
	for _, b := range []string{"codeyard/deliver-" + string(task.ID), "codeyard/task"} {
		if originHas(t, origin, b) {
			t.Errorf("不应推送分支 %s", b)
		}
	}
}

