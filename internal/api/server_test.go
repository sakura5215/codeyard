package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"database/sql"

	"github.com/gin-gonic/gin"

	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/llm"
	"github.com/sakura5215/codeyard/internal/queue"
	"github.com/sakura5215/codeyard/internal/store"
)

// 这一组测试需要真实的 MySQL（环境变量 CODEYARD_TEST_MYSQL_DSN）。消息队列用内存实现代替：
// 这里要验证的是"受理任务时做了哪些事、按什么顺序做"，不依赖消息队列本身。

type fakePublisher struct {
	mu   sync.Mutex
	msgs []published
}

type published struct {
	Topic string
	Key   string
	Value string
}

func (p *fakePublisher) Publish(_ context.Context, topic, key string, msg any) error {
	raw, _ := json.Marshal(msg)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.msgs = append(p.msgs, published{Topic: topic, Key: key, Value: string(raw)})
	return nil
}

func (p *fakePublisher) taskNotifications() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, m := range p.msgs {
		if m.Topic == queue.TopicTasks {
			out = append(out, m.Value)
		}
	}
	return out
}

// failingPublisher 模拟消息队列不可用。
type failingPublisher struct{}

func (failingPublisher) Publish(context.Context, string, string, any) error {
	return fmt.Errorf("kafka 不可用")
}

func newTestServer(t *testing.T, pub Publisher) (*Server, *store.Store, *fakePublisher) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	dsn := mysqlDSN(t)
	st, err := store.Open(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, tb := range []string{"session_messages", "api_keys", "task_events", "usage_ledger", "tasks", "batches", "model_prices", "tenant_accounts", "tenants"} {
		if _, err := db.Exec("DELETE FROM " + tb); err != nil {
			t.Fatal(err)
		}
	}
	var fp *fakePublisher
	if _, ok := pub.(*fakePublisher); ok {
		fp = pub.(*fakePublisher)
	}
	s := New(st, pub, Config{DefaultModel: "test-model", AdminToken: "admin-secret"}, slog.New(slog.DiscardHandler))
	return s, st, fp
}

func mysqlDSN(t *testing.T) string {
	t.Helper()
	dsn := envOr("CODEYARD_TEST_MYSQL_DSN", "")
	if dsn == "" {
		t.Skip("没有设置 CODEYARD_TEST_MYSQL_DSN，跳过需要 MySQL 的测试")
	}
	return dsn
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// request 发出请求并解析 JSON 响应。
func request(t *testing.T, r *gin.Engine, method, path, key string, body any) (int, map[string]any) {
	t.Helper()
	var rd io.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		rd = strings.NewReader(string(raw))
	}
	req := httptest.NewRequest(method, path, rd)
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	out := map[string]any{}
	_ = json.Unmarshal(w.Body.Bytes(), &out)
	return w.Code, out
}

func makeTenant(t *testing.T, st *store.Store, name string, quota int64) (store.ID, string) {
	t.Helper()
	ctx := context.Background()
	if err := st.CreateTenant(ctx, store.Tenant{Name: name, QuotaLimit: quota}); err != nil {
		t.Fatal(err)
	}
	tenant, err := st.GetTenantByName(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	k, err := st.CreateAPIKey(ctx, tenant.ID, "test")
	if err != nil {
		t.Fatal(err)
	}
	return tenant.ID, k.Secret
}

func TestSubmitTaskFlow(t *testing.T) {
	s, st, pub := newTestServer(t, &fakePublisher{})
	r := s.Router()
	_, key := makeTenant(t, st, "提交租户", 1000)
	body := map[string]any{
		"tasks": []map[string]any{{"idempotency_key": "order-1", "repo_url": "https://example.com/a.git", "instruction": "加一个 README"}},
	}

	// 没有密钥、密钥错误：都是 401。
	if code, _ := request(t, r, "POST", "/v1/tasks", "", body); code != 401 {
		t.Fatalf("没有密钥应返回 401，实际 %d", code)
	}
	if code, _ := request(t, r, "POST", "/v1/tasks", "cy_wrong", body); code != 401 {
		t.Fatalf("错误密钥应返回 401，实际 %d", code)
	}

	// 正常提交：任务进入队列，发出一条任务通知。额度不在提交时扣，每次请求模型之后按实际用量扣。
	code, resp := request(t, r, "POST", "/v1/tasks", key, body)
	if code != http.StatusCreated {
		t.Fatalf("提交应返回 201，实际 %d: %v", code, resp)
	}
	tasks := resp["tasks"].([]any)
	taskID := store.ID(tasks[0].(map[string]any)["id"].(string))
	if tasks[0].(map[string]any)["status"] != "queued" {
		t.Errorf("新任务应为排队中: %v", tasks[0])
	}
	acc, _ := st.Account(context.Background(), mustTenant(t, st, "提交租户"))
	if acc.Used != 0 || acc.Available != 1000 {
		t.Errorf("提交时不应扣减额度: %+v", acc)
	}
	notes := pub.taskNotifications()
	if len(notes) != 1 || !strings.Contains(notes[0], string(taskID)) {
		t.Fatalf("应发出一条带任务标识的通知: %v", notes)
	}

	// 幂等：用同一个键再提交，拿回同一个任务，不新建、不重复通知。
	code, resp = request(t, r, "POST", "/v1/tasks", key, body)
	if code != http.StatusOK {
		t.Fatalf("重复提交应返回 200，实际 %d", code)
	}
	again := resp["tasks"].([]any)[0].(map[string]any)["id"]
	if again != string(taskID) {
		t.Errorf("重复提交应返回原任务: %v", again)
	}
	if len(pub.taskNotifications()) != 1 {
		t.Errorf("重复提交不应再发通知")
	}

	// 查询、列表。
	code, resp = request(t, r, "GET", "/v1/tasks/"+string(taskID), key, nil)
	if code != 200 || resp["status"] != "queued" {
		t.Fatalf("查询任务失败: %d %v", code, resp)
	}
	_, resp = request(t, r, "GET", "/v1/tasks?status=queued", key, nil)
	if len(resp["tasks"].([]any)) != 1 {
		t.Errorf("列表应有一个任务: %v", resp)
	}
	_, resp = request(t, r, "GET", "/v1/batches", key, nil)
	counts := resp["batches"].([]any)[0].(map[string]any)["counts"].(map[string]any)
	if counts["queued"] != float64(1) {
		t.Errorf("批次统计不对: %v", counts)
	}

	// 别的租户看不到这个任务。
	_, otherKey := makeTenant(t, st, "别的租户", 1000)
	if code, _ := request(t, r, "GET", "/v1/tasks/"+string(taskID), otherKey, nil); code != 404 {
		t.Errorf("别的租户应看不到任务，实际 %d", code)
	}

	// 取消排队中的任务：直接变成已取消。
	code, resp = request(t, r, "POST", "/v1/tasks/"+string(taskID)+"/cancel", key, nil)
	if code != 200 || resp["status"] != "cancelled" {
		t.Fatalf("取消应成功: %d %v", code, resp)
	}
	if code, _ := request(t, r, "POST", "/v1/tasks/"+string(taskID)+"/cancel", key, nil); code != 409 {
		t.Errorf("已结束的任务再取消应返回 409，实际 %d", code)
	}
}

// 提交一批任务；额度用尽的租户不能提交新任务。
func TestSubmitBatchAndQuota(t *testing.T) {
	s, st, pub := newTestServer(t, &fakePublisher{})
	r := s.Router()
	tenantID, key := makeTenant(t, st, "额度租户", 250)

	body := map[string]any{
		"batch": map[string]any{"instruction": "共用指令", "max_runtime_seconds": 120},
		"tasks": []map[string]any{{}, {}, {}},
	}
	// 提交时不按任务数量预扣额度：三个任务照常受理，每个任务发一条通知。
	if code, _ := request(t, r, "POST", "/v1/tasks", key, body); code != http.StatusCreated {
		t.Fatalf("三个任务应受理成功，实际 %d", code)
	}
	tasks, _ := st.ListTasks(context.Background(), store.TaskFilter{TenantID: tenantID})
	if len(tasks) != 3 {
		t.Fatalf("应写入 3 个任务: %d", len(tasks))
	}
	for _, task := range tasks {
		if task.Status != store.StatusQueued {
			t.Errorf("任务应处于排队中: %+v", task)
		}
		if task.Instruction != "共用指令" {
			t.Errorf("任务应使用批次指令: %q", task.Instruction)
		}
	}
	if task := tasks[0]; task.MaxRuntimeSeconds != 120 || task.Model != "test-model" {
		t.Errorf("任务应继承批次的配置: %+v", task)
	}
	if len(pub.taskNotifications()) != 3 {
		t.Errorf("应为每个任务发一条通知，实际 %d 条", len(pub.taskNotifications()))
	}
	_, resp := request(t, r, "GET", "/v1/account", key, nil)
	if resp["available"] != float64(250) || resp["used"] != float64(0) {
		t.Errorf("账户额度不对: %v", resp)
	}

	// 额度用尽：不再受理新任务，也不写入任务。
	for _, c := range []int64{100, 200} {
		if _, _, err := st.Charge(context.Background(), tenantID, c); err != nil {
			t.Fatal(err)
		}
	}
	// 最后一次扣减超过剩余额度时只扣到上限，余额不会是负数。
	acc, _ := st.Account(context.Background(), tenantID)
	if acc.Used != 250 || acc.Available != 0 {
		t.Fatalf("额度应刚好用尽: %+v", acc)
	}
	code, resp := request(t, r, "POST", "/v1/tasks", key, body)
	if code != http.StatusPaymentRequired {
		t.Fatalf("额度用尽应返回 402，实际 %d: %v", code, resp)
	}
	if tasks, _ = st.ListTasks(context.Background(), store.TaskFilter{TenantID: tenantID}); len(tasks) != 3 {
		t.Errorf("额度用尽时不应写入任务: %d", len(tasks))
	}
	if len(pub.taskNotifications()) != 3 {
		t.Errorf("额度用尽时不应发通知")
	}

	// 请求不合法的情况。
	for name, bad := range map[string]map[string]any{
		"没有任务":     {"tasks": []map[string]any{}},
		"没有指令":     {"tasks": []map[string]any{{}}},
		"重复的幂等键":   {"tasks": []map[string]any{{"idempotency_key": "k", "instruction": "x"}, {"idempotency_key": "k", "instruction": "y"}}},
		"运行时间超出上限": {"batch": map[string]any{"max_runtime_seconds": 100000}, "tasks": []map[string]any{{"instruction": "x"}}},
	} {
		if code, _ := request(t, r, "POST", "/v1/tasks", key, bad); code != 400 {
			t.Errorf("%s 应返回 400，实际 %d", name, code)
		}
	}
}

// 消息队列不可用时，受理不受影响：任务照常写入，通知由定期修补补发。
func TestSubmitWhenQueueIsDown(t *testing.T) {
	s, st, _ := newTestServer(t, failingPublisher{})
	r := s.Router()
	_, key := makeTenant(t, st, "队列故障租户", 1000)
	body := map[string]any{"tasks": []map[string]any{{"instruction": "x"}}}
	if code, _ := request(t, r, "POST", "/v1/tasks", key, body); code != http.StatusCreated {
		t.Fatalf("消息队列不可用时提交仍应受理，实际 %d", code)
	}
	// 刚写入的任务不算"没人通知"。
	ctx := context.Background()
	stale, err := st.ListStaleQueued(ctx, time.Second, 10)
	if err != nil || len(stale) != 0 {
		t.Fatalf("刚写入的任务不应被列为没人通知: %v %v", stale, err)
	}
	// 把判定阈值调成几乎为零，模拟"已经过了很长时间"。
	s.cfg.StaleQueuedAfter = time.Nanosecond
	// 换回能用的消息队列，再执行补发。
	s.prod = &fakePublisher{}
	if _, err := s.republishStale(ctx); err != nil {
		t.Fatal(err)
	}
	tasks, _ := st.ListTasks(ctx, store.TaskFilter{Limit: 10})
	if len(tasks) != 1 || tasks[0].UpdatedAt.Before(time.Now().Add(-time.Second)) {
		t.Errorf("补发之后应更新任务的更新时间: %+v", tasks)
	}
	fp := s.prod.(*fakePublisher)
	if len(fp.taskNotifications()) != 1 {
		t.Errorf("应补发一条通知，实际 %d 条", len(fp.taskNotifications()))
	}
}

func TestAdminEndpoints(t *testing.T) {
	s, st, _ := newTestServer(t, &fakePublisher{})
	r := s.Router()

	// 没有管理口令：401。
	if code, _ := request(t, r, "POST", "/v1/admin/tenants", "", map[string]any{"name": "x"}); code != 401 {
		t.Fatalf("没有管理口令应返回 401，实际 %d", code)
	}
	req := httptest.NewRequest("POST", "/v1/admin/tenants", strings.NewReader(`{"name":"管理租户","quota_limit":500}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Admin-Token", "admin-secret")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("开通租户应返回 201，实际 %d: %s", w.Code, w.Body.String())
	}
	var created struct {
		TenantID string `json:"tenant_id"`
		APIKey   struct {
			Secret string `json:"secret"`
		} `json:"api_key"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &created); err != nil || created.APIKey.Secret == "" {
		t.Fatalf("开通租户应返回密钥: %v %s", err, w.Body.String())
	}
	// 发下来的密钥可以直接调用接口。
	if code, _ := request(t, r, "GET", "/v1/account", created.APIKey.Secret, nil); code != 200 {
		t.Fatalf("新密钥应能调用接口，实际 %d", code)
	}
	// 调整额度、再发一把密钥并吊销。
	do := func(method, path string, body any) (int, map[string]any) {
		t.Helper()
		raw, _ := json.Marshal(body)
		req := httptest.NewRequest(method, path, strings.NewReader(string(raw)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Admin-Token", "admin-secret")
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		out := map[string]any{}
		_ = json.Unmarshal(w.Body.Bytes(), &out)
		return w.Code, out
	}
	if code, _ := do("PUT", "/v1/admin/tenants/"+created.TenantID+"/quota", map[string]any{"quota_limit": 900}); code != 200 {
		t.Fatalf("调整额度应成功，实际 %d", code)
	}
	code, resp := do("POST", "/v1/admin/tenants/"+created.TenantID+"/keys", map[string]any{"name": "second"})
	if code != 201 {
		t.Fatalf("发放密钥应返回 201，实际 %d", code)
	}
	second := resp["secret"].(string)
	if code, _ := request(t, r, "GET", "/v1/account", second, nil); code != 200 {
		t.Fatal("新密钥应能调用接口")
	}
	_, keys := do("GET", "/v1/admin/tenants/"+created.TenantID+"/keys", nil)
	if n, _ := keys["keys"].([]any); len(n) != 2 {
		t.Errorf("应列出两把密钥: %v", keys)
	}
	if _, found := keys["keys"].([]any)[0].(map[string]any)["secret"]; found {
		t.Error("列出密钥时不应包含密钥本身")
	}
	if code, _ := do("DELETE", "/v1/admin/tenants/"+created.TenantID+"/keys/"+resp["id"].(string), nil); code != 204 {
		t.Fatalf("吊销密钥应返回 204，实际 %d", code)
	}
	// 吊销最多延迟缓存有效期（10 秒）生效，这里直接换一个已过期的缓存后验证。
	s.keys = newKeyCache(time.Nanosecond)
	time.Sleep(time.Millisecond)
	if code, _ := request(t, r, "GET", "/v1/account", second, nil); code != 401 {
		t.Fatalf("吊销后的密钥应失效，实际 %d", code)
	}

	// 设置模型单价。
	if code, _ := do("POST", "/v1/admin/prices", map[string]any{"model": "m1", "prompt_per_million": 2000, "cached_per_million": 200, "completion_per_million": 6000}); code != 200 {
		t.Fatalf("设置单价应成功，实际 %d", code)
	}
	p, err := st.Price(context.Background(), "m1")
	if err != nil || p.PromptPerMillion != 2000 {
		t.Fatalf("单价应已写入: %+v %v", p, err)
	}
}

func TestTaskEventsStream(t *testing.T) {
	s, st, _ := newTestServer(t, &fakePublisher{})
	r := s.Router()
	ctx := context.Background()
	tenantID, key := makeTenant(t, st, "事件租户", 1000)
	_, tasks, err := st.CreateBatchWithTasks(ctx, store.Batch{TenantID: tenantID, Instruction: "x", Model: "m", MaxRuntimeSeconds: 60},
		[]store.TaskInput{{RepoURL: "r"}})
	if err != nil {
		t.Fatal(err)
	}
	task := tasks[0]
	now := time.Now()
	_, err = st.AppendEvents(ctx, []store.TaskEvent{
		{TaskID: task.ID, Seq: 1, Type: "turn_started", Payload: []byte(`{"turn":1}`), At: now},
		{TaskID: task.ID, Seq: 2, Type: "tool_called", Payload: []byte(`{"turn":1}`), At: now},
		{TaskID: task.ID, Seq: 3, Type: "run_finished", Payload: []byte(`{"turns":1}`), At: now},
	})
	if err != nil {
		t.Fatal(err)
	}
	// 任务已经结束：事件发完后服务端关闭连接。
	if _, ok, _ := st.ClaimTask(ctx, task.ID, "w1"); !ok {
		t.Fatal("领取应成功")
	}
	if ok, _ := st.FinishTask(ctx, store.FinishParams{TaskID: task.ID, WorkerID: "w1", Status: store.StatusSucceeded}); !ok {
		t.Fatal("结束任务应成功")
	}

	// 从头读：三条事件加一条结束标记。
	body := readStream(t, r, "/v1/tasks/"+string(task.ID)+"/events", key)
	if strings.Count(body, "data:") != 4 || !strings.Contains(body, "id: 1\n") || !strings.Contains(body, "id: 3\n") || !strings.Contains(body, "event: done") {
		t.Errorf("事件流不对:\n%s", body)
	}
	if !strings.Contains(body, `"task_id":"`+string(task.ID)+`"`) || !strings.Contains(body, `"turn":1`) {
		t.Errorf("事件内容应原样输出:\n%s", body)
	}
	// 断线重连：从第 1 号之后接着读。
	body = readStream(t, r, "/v1/tasks/"+string(task.ID)+"/events?after=1", key)
	if strings.Contains(body, "id: 1\n") || !strings.Contains(body, "id: 2\n") {
		t.Errorf("补发应从第 2 号开始:\n%s", body)
	}
	// 不合法的 after。
	if code, _ := request(t, r, "GET", "/v1/tasks/"+string(task.ID)+"/events?after=-1", key, nil); code != 400 {
		t.Errorf("after 不合法应返回 400，实际 %d", code)
	}
}

// readStream 读完一条服务器推送的连接。
func readStream(t *testing.T, r *gin.Engine, path, key string) string {
	t.Helper()
	req := httptest.NewRequest("GET", path, nil)
	req.Header.Set("Authorization", "Bearer "+key)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != 200 {
		t.Fatalf("事件流应返回 200，实际 %d", w.Code)
	}
	return w.Body.String()
}

func mustTenant(t *testing.T, st *store.Store, name string) store.ID {
	t.Helper()
	tenant, err := st.GetTenantByName(context.Background(), name)
	if err != nil {
		t.Fatal(err)
	}
	return tenant.ID
}

// 用户在会话里发消息：会话忙时消息排队（202），会话空闲时它成为新任务的指令（201）；
// 重复请求返回第一次的结果；额度用尽时不接；别的租户看不到这个会话。任务和会话的查询说明任务是怎么结束的。
func TestSendMessageInSession(t *testing.T) {
	s, st, pub := newTestServer(t, &fakePublisher{})
	r := s.Router()
	ctx := context.Background()
	tenantID, key := makeTenant(t, st, "发消息租户", 1000)
	_, tasks, err := st.CreateBatchWithTasks(ctx, store.Batch{TenantID: tenantID, Instruction: "写一个文件", Model: "test-model", MaxRuntimeSeconds: 60},
		[]store.TaskInput{{RepoURL: "https://example.com/a.git", IdempotencyKey: "first"}})
	if err != nil {
		t.Fatal(err)
	}
	first := tasks[0]
	path := "/v1/tasks/" + string(first.ID) + "/continue"

	// 任务还在排队（会话忙）：这句话排队，不建任务、不发任务通知。
	code, resp := request(t, r, "POST", path, key, map[string]any{"instruction": "顺便加一个 README", "idempotency_key": "m1"})
	if code != http.StatusAccepted {
		t.Fatalf("会话忙时消息应排队并返回 202，实际 %d: %v", code, resp)
	}
	msg := resp["message"].(map[string]any)
	if resp["session_id"] != string(first.ID) || msg["status"] != "pending" || msg["content"] != "顺便加一个 README" {
		t.Errorf("排队消息的回答不对: %v", resp)
	}
	if n := len(pub.taskNotifications()); n != 0 {
		t.Errorf("消息排队时不应发任务通知，实际 %d 条", n)
	}
	// 同一个幂等键再发：拿回同一条消息，不重复排队。
	code, resp = request(t, r, "POST", path, key, map[string]any{"instruction": "顺便加一个 README", "idempotency_key": "m1"})
	if code != http.StatusOK || resp["message"].(map[string]any)["id"] != msg["id"] {
		t.Fatalf("重复发送应返回原消息: %d %v", code, resp)
	}
	// 会话忙时，没有内容的话没有意义。
	if code, resp := request(t, r, "POST", path, key, map[string]any{}); code != 409 || resp["error"].(map[string]any)["code"] != "session_busy" {
		t.Fatalf("会话忙时空消息应返回 409，实际 %d: %v", code, resp)
	}
	// 会话里能看到这条还没交给模型的消息。
	_, resp = request(t, r, "GET", "/v1/sessions/"+string(first.ID), key, nil)
	if pending := resp["pending_messages"].([]any); len(pending) != 1 || pending[0].(map[string]any)["content"] != "顺便加一个 README" {
		t.Errorf("会话里应有一条待处理的消息: %v", pending)
	}
	if err := st.MarkMessagesDelivered(ctx, first.ID, first.ID, []string{msg["id"].(string)}); err != nil {
		t.Fatal(err)
	}
	_, resp = request(t, r, "GET", "/v1/sessions/"+string(first.ID), key, nil)
	if pending := resp["pending_messages"].([]any); len(pending) != 0 {
		t.Errorf("交给模型之后不应再有待处理的消息: %v", pending)
	}

	// 第一个任务因为额度不够停下：任务和会话的查询都要说明它是"中途停下"，不是出错。
	if _, ok, _ := st.ClaimTask(ctx, first.ID, "w1"); !ok {
		t.Fatal("领取应成功")
	}
	if ok, _ := st.FinishTask(ctx, store.FinishParams{TaskID: first.ID, WorkerID: "w1", Status: store.StatusFailed,
		LastError: "额度用尽：这次请求预计花费 28 积分，剩余 27 积分", Result: map[string]any{"status": "quota_exhausted", "turns": 1}}); !ok {
		t.Fatal("结束任务应成功")
	}
	_, resp = request(t, r, "GET", "/v1/tasks/"+string(first.ID), key, nil)
	outcome := resp["outcome"].(map[string]any)
	if outcome["kind"] != "stopped" || outcome["reason_code"] != "quota_exhausted" || outcome["can_continue"] != true ||
		!strings.Contains(outcome["reason"].(string), "额度用尽") {
		t.Errorf("因额度不够停下的任务应说明是中途停下: %v", outcome)
	}

	// 额度用尽的租户不能再发消息：接了也发不出第一次模型请求。重复请求不受影响。
	acc, _ := st.Account(ctx, tenantID)
	if _, _, err := st.Charge(ctx, tenantID, acc.Available); err != nil {
		t.Fatal(err)
	}
	if code, _ := request(t, r, "POST", path, key, map[string]any{"instruction": "继续"}); code != http.StatusPaymentRequired {
		t.Fatalf("额度用尽时应返回 402，实际 %d", code)
	}
	if code, _ := request(t, r, "POST", path, key, map[string]any{"idempotency_key": "m1"}); code != http.StatusOK {
		t.Errorf("重复请求不受额度影响，应返回 200，实际 %d", code)
	}
	if err := st.SetQuota(ctx, tenantID, 5000); err != nil {
		t.Fatal(err)
	}

	// 会话空闲：这句话成为一个新任务的指令，沿用原来的仓库。
	code, resp = request(t, r, "POST", path, key, map[string]any{"instruction": "继续上一个回答的后续吧", "idempotency_key": "follow-1"})
	if code != http.StatusCreated {
		t.Fatalf("会话空闲时应返回 201，实际 %d: %v", code, resp)
	}
	created := resp["tasks"].([]any)[0].(map[string]any)
	if created["session_id"] != string(first.ID) || created["instruction"] != "继续上一个回答的后续吧" ||
		created["repo_url"] != "https://example.com/a.git" || created["status"] != "queued" || created["model"] != "test-model" {
		t.Errorf("新任务不对: %v", created)
	}
	if _, found := created["outcome"]; found {
		t.Errorf("还没结束的任务不应有结束情况: %v", created)
	}
	followID := store.ID(created["id"].(string))
	if len(pub.taskNotifications()) != 1 {
		t.Errorf("成为新任务时应发出一条任务通知，实际共 %d 条", len(pub.taskNotifications()))
	}
	// 发消息时额度不扣。
	if acc, _ := st.Account(ctx, tenantID); acc.Used != 1000 {
		t.Errorf("发消息时不应扣减额度: %+v", acc)
	}

	// 幂等：同一个键再请求，拿回同一个任务，不新建、不重复通知。
	code, resp = request(t, r, "POST", path, key, map[string]any{"instruction": "继续上一个回答的后续吧", "idempotency_key": "follow-1"})
	if code != http.StatusOK || resp["tasks"].([]any)[0].(map[string]any)["id"] != string(followID) {
		t.Fatalf("重复请求应返回原任务: %d %v", code, resp)
	}
	// 用会话里任何一个任务都能发消息：这里用新任务自己。
	if code, _ := request(t, r, "POST", "/v1/tasks/"+string(followID)+"/continue", key, map[string]any{}); code != 409 {
		t.Errorf("新任务还在排队时空消息应返回 409，实际 %d", code)
	}
	if code, _ := request(t, r, "POST", "/v1/tasks/"+string(followID)+"/continue", key, map[string]any{"idempotency_key": "x", "instruction": strings.Repeat("长", 70000)}); code != 400 {
		t.Errorf("指令过长应返回 400，实际 %d", code)
	}
	// 别的租户看不到这个会话。
	_, otherKey := makeTenant(t, st, "别的发消息租户", 1000)
	if code, _ := request(t, r, "POST", path, otherKey, map[string]any{}); code != 404 {
		t.Errorf("别的租户应看不到任务，实际 %d", code)
	}

	// 查询会话：任务按先后排列，新任务运行期间不能接新任务，第一个任务的结束情况写在它自己身上。
	code, resp = request(t, r, "GET", "/v1/sessions/"+string(followID), key, nil)
	if code != 200 || resp["id"] != string(first.ID) || resp["can_continue"] != false {
		t.Fatalf("查询会话失败: %d %v", code, resp)
	}
	list := resp["tasks"].([]any)
	if len(list) != 2 || list[0].(map[string]any)["id"] != string(first.ID) {
		t.Fatalf("会话里应有两个任务: %v", list)
	}
	if o := list[0].(map[string]any)["outcome"].(map[string]any); o["kind"] != "stopped" {
		t.Errorf("第一个任务的结束情况应是中途停下: %v", o)
	}
	if _, found := list[1].(map[string]any)["outcome"]; found {
		t.Errorf("还没结束的任务不应有结束情况: %v", list[1])
	}
	if _, found := resp["messages"]; !found {
		t.Errorf("没有配置对话记录目录时也应有 messages 字段: %v", resp)
	}

	// 其他结束方式：正常结束、出错、被取消。
	if _, ok, _ := st.ClaimTask(ctx, followID, "w1"); !ok {
		t.Fatal("领取应成功")
	}
	if ok, _ := st.FinishTask(ctx, store.FinishParams{TaskID: followID, WorkerID: "w1", Status: store.StatusSucceeded, Result: map[string]any{"status": "completed"}}); !ok {
		t.Fatal("结束任务应成功")
	}
	_, resp = request(t, r, "GET", "/v1/tasks/"+string(followID), key, nil)
	if o := resp["outcome"].(map[string]any); o["kind"] != "completed" || o["can_continue"] != false {
		t.Errorf("正常结束的任务: %v", o)
	}
	for _, tc := range []struct {
		status store.TaskStatus
		result map[string]any
		kind   string
	}{
		{store.StatusFailed, map[string]any{"status": "failed"}, "failed"},
		{store.StatusFailed, nil, "failed"},
		{store.StatusFailed, map[string]any{"status": "timeout"}, "stopped"},
		{store.StatusFailed, map[string]any{"status": "max_turns"}, "stopped"},
		{store.StatusCancelled, nil, "cancelled"},
	} {
		_, tasks, err := st.CreateBatchWithTasks(ctx, store.Batch{TenantID: tenantID, Instruction: "x", Model: "m", MaxRuntimeSeconds: 60}, []store.TaskInput{{}})
		if err != nil {
			t.Fatal(err)
		}
		id := tasks[0].ID
		if _, ok, _ := st.ClaimTask(ctx, id, "w1"); !ok {
			t.Fatal("领取应成功")
		}
		if ok, _ := st.FinishTask(ctx, store.FinishParams{TaskID: id, WorkerID: "w1", Status: tc.status, Result: tc.result, LastError: "原因"}); !ok {
			t.Fatal("结束任务应成功")
		}
		_, resp = request(t, r, "GET", "/v1/tasks/"+string(id), key, nil)
		if o := resp["outcome"].(map[string]any); o["kind"] != tc.kind {
			t.Errorf("状态 %s、结果 %v 的任务应记为 %s，实际 %v", tc.status, tc.result, tc.kind, o)
		}
	}
}

// 查询会话时返回到此刻为止的对话记录：用户的消息、模型的回复和工具调用、工具结果、系统说明。
func TestSessionTranscript(t *testing.T) {
	s, st, _ := newTestServer(t, &fakePublisher{})
	root := t.TempDir()
	s.cfg.SessionRoot = root
	r := s.Router()
	ctx := context.Background()
	tenantID, key := makeTenant(t, st, "会话租户", 1000)
	_, tasks, err := st.CreateBatchWithTasks(ctx, store.Batch{TenantID: tenantID, Instruction: "写一个文件", Model: "m", MaxRuntimeSeconds: 60},
		[]store.TaskInput{{}})
	if err != nil {
		t.Fatal(err)
	}
	task := tasks[0]
	sess, err := session.Open(root, string(task.ID))
	if err != nil {
		t.Fatal(err)
	}
	// 按日志里的先后顺序写入。这里不能遍历 map：遍历顺序每次不同，写出来的顺序就乱了。
	type record struct {
		kind    session.Kind
		payload any
	}
	for _, rec := range []record{
		{session.KindStart, session.StartPayload{TaskID: string(task.ID), Instruction: task.Instruction, Model: "m"}},
		{session.KindUserMessage, session.UserMessagePayload{Content: task.Instruction}},
		{session.KindAssistantMessage, session.AssistantMessagePayload{Message: llm.Message{Role: llm.RoleAssistant, Content: "我来写。", ToolCalls: []llm.ToolCall{{ID: "c1", Name: "write_file"}}}}},
		{session.KindToolResult, session.ToolResultPayload{CallID: "c1", Name: "write_file", Output: "已写入"}},
		{session.KindNotice, session.NoticePayload{Text: "系统提示：上一次运行在此时停止。"}},
	} {
		if _, err := sess.Append(ctx, rec.kind, rec.payload); err != nil {
			t.Fatal(err)
		}
	}
	sess.Close()

	code, resp := request(t, r, "GET", "/v1/sessions/"+string(task.ID), key, nil)
	if code != 200 || resp["can_continue"] != false {
		t.Fatalf("查询会话失败: %d %v", code, resp)
	}
	msgs := resp["messages"].([]any)
	if len(msgs) != 4 {
		t.Fatalf("对话记录应有 4 条（开始记录不算），实际 %d: %v", len(msgs), msgs)
	}
	wantRoles := []string{"user", "assistant", "tool", "notice"}
	for i, role := range wantRoles {
		m := msgs[i].(map[string]any)
		if m["role"] != role {
			t.Errorf("第 %d 条对话的角色应是 %s，实际 %v", i+1, role, m)
		}
	}
	// 任务正在运行：不能继续。
	if _, ok, _ := st.ClaimTask(ctx, task.ID, "w1"); !ok {
		t.Fatal("领取应成功")
	}
	_, resp = request(t, r, "GET", "/v1/sessions/"+string(task.ID), key, nil)
	if resp["can_continue"] != false {
		t.Errorf("任务运行中不能继续: %v", resp)
	}
	if ok, _ := st.FinishTask(ctx, store.FinishParams{TaskID: task.ID, WorkerID: "w1", Status: store.StatusSucceeded}); !ok {
		t.Fatal("结束任务应成功")
	}
	_, resp = request(t, r, "GET", "/v1/sessions/"+string(task.ID), key, nil)
	if resp["can_continue"] != true {
		t.Errorf("任务结束后应能继续: %v", resp)
	}
	if code, _ := request(t, r, "GET", "/v1/sessions/"+string(task.ID), "wrong-key", nil); code != 401 {
		t.Errorf("错误密钥应返回 401，实际 %d", code)
	}
}
