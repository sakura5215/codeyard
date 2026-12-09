package grpcapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pb "github.com/sakura5215/codeyard/gen/codeyard/v1"
	"github.com/sakura5215/codeyard/internal/api"
	"github.com/sakura5215/codeyard/internal/queue"
	"github.com/sakura5215/codeyard/internal/store"
)

// fakePublisher 记下发出的任务通知。这里没有消息队列：要验证的是接口这一层，不是消息队列。
type fakePublisher struct {
	mu   sync.Mutex
	msgs []string
}

func (p *fakePublisher) Publish(_ context.Context, topic, _ string, msg any) error {
	raw, _ := json.Marshal(msg)
	p.mu.Lock()
	defer p.mu.Unlock()
	if topic == queue.TopicTasks {
		p.msgs = append(p.msgs, string(raw))
	}
	return nil
}

func (p *fakePublisher) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.msgs)
}

// harness 是一个在进程内运行的接入层：同一份业务通过 gRPC 提供给测试。
type harness struct {
	client pb.CodeYardClient
	admin  pb.AdminClient
	health healthpb.HealthClient
	core   *api.Server
	st     *store.Store
	pub    *fakePublisher
	// addr 是 gRPC 接口的监听地址。
	addr string
}

// newHarness 启动接入层并连上它。需要真实的 MySQL（环境变量 CODEYARD_TEST_MYSQL_DSN）。
func newHarness(t *testing.T, adminToken string) *harness {
	t.Helper()
	dsn := os.Getenv("CODEYARD_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("没有设置 CODEYARD_TEST_MYSQL_DSN，跳过需要 MySQL 的测试")
	}
	ctx := context.Background()
	st, err := store.Open(ctx, dsn)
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
	pub := &fakePublisher{}
	log := slog.New(slog.DiscardHandler)
	if os.Getenv("CODEYARD_TEST_VERBOSE") != "" {
		// 需要看服务端日志时设置 CODEYARD_TEST_VERBOSE。
		log = slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	core := api.New(st, pub, api.Config{DefaultModel: "test-model", AdminToken: adminToken}, log)
	s, gs := New(core, log, Options{Reflection: true})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go gs.Serve(lis)
	t.Cleanup(gs.Stop)
	// 健康检查由一个后台循环维护；这里等它完成第一次检查。
	healthCtx, stopHealth := context.WithCancel(ctx)
	t.Cleanup(stopHealth)
	go s.WatchHealth(healthCtx)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	h := &harness{
		client: pb.NewCodeYardClient(conn), admin: pb.NewAdminClient(conn), health: healthpb.NewHealthClient(conn),
		core: core, st: st, pub: pub, addr: lis.Addr().String(),
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		resp, err := h.health.Check(ctx, &healthpb.HealthCheckRequest{Service: serviceCodeYard})
		if err == nil && resp.GetStatus() == healthpb.HealthCheckResponse_SERVING {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("健康检查没有按时就绪: %v %v", resp, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	return h
}

// auth 返回带密钥的上下文。
func auth(key string) context.Context {
	return metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+key)
}

// withAdmin 返回带管理口令的上下文。
func withAdmin() context.Context {
	return metadata.AppendToOutgoingContext(context.Background(), "x-admin-token", "admin-secret")
}

// createTenant 用管理服务开一个租户，返回它的标识和密钥。
func (h *harness) createTenant(t *testing.T, name string, quota int64) (store.ID, string) {
	t.Helper()
	resp, err := h.admin.CreateTenant(withAdmin(), &pb.CreateTenantRequest{Name: name, QuotaLimit: quota})
	if err != nil {
		t.Fatal(err)
	}
	return store.ID(resp.GetTenant().GetId()), resp.GetApiKey().GetSecret()
}

// wantCode 断言一次调用的状态码和接口的错误代码。
func wantCode(t *testing.T, err error, want codes.Code, reason string) {
	t.Helper()
	if status.Code(err) != want {
		t.Fatalf("状态码应为 %s，实际 %s: %v", want, status.Code(err), err)
	}
	if got := errorCodeOf(status.Convert(err)); got != reason {
		t.Fatalf("错误代码应为 %q，实际 %q", reason, got)
	}
}
