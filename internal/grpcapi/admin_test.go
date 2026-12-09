package grpcapi

// 管理服务、健康检查，以及同一条规则在两种接口上的结果是否相同。

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"

	pb "github.com/sakura5215/codeyard/gen/codeyard/v1"
	"github.com/sakura5215/codeyard/internal/store"
)

func TestGRPCAdmin(t *testing.T) {
	h := newHarness(t, "admin-secret")
	ctx := context.Background()

	// 没有口令、口令错误：未通过鉴权。
	_, err := h.admin.CreateTenant(ctx, &pb.CreateTenantRequest{Name: "x", QuotaLimit: 1})
	wantCode(t, err, codes.Unauthenticated, "unauthorized")
	wrong := metadata.AppendToOutgoingContext(ctx, "x-admin-token", "wrong")
	_, err = h.admin.CreateTenant(wrong, &pb.CreateTenantRequest{Name: "x", QuotaLimit: 1})
	wantCode(t, err, codes.Unauthenticated, "unauthorized")

	// 开通租户：拿到密钥就能调用业务接口。
	resp, err := h.admin.CreateTenant(withAdmin(), &pb.CreateTenantRequest{Name: "管理租户", QuotaLimit: 500})
	if err != nil {
		t.Fatal(err)
	}
	tenant := resp.GetTenant()
	if tenant.GetName() != "管理租户" || tenant.GetQuotaLimit() != 500 || tenant.GetAvailable() != 500 || tenant.GetUsed() != 0 || tenant.GetCreatedAt() == nil {
		t.Fatalf("开通结果不对: %v", tenant)
	}
	if resp.GetApiKey().GetSecret() == "" || resp.GetApiKey().GetKey().GetTenantId() != tenant.GetId() {
		t.Fatalf("开通时应发放密钥: %v", resp.GetApiKey())
	}
	acc, err := h.client.GetAccount(auth(resp.GetApiKey().GetSecret()), &pb.GetAccountRequest{})
	if err != nil || acc.GetAvailable() != 500 {
		t.Fatalf("新密钥应能调用接口: %v %v", acc, err)
	}
	// 租户名不能重复。
	_, err = h.admin.CreateTenant(withAdmin(), &pb.CreateTenantRequest{Name: "管理租户", QuotaLimit: 1})
	wantCode(t, err, codes.AlreadyExists, "conflict")

	// 调整额度。
	set, err := h.admin.SetQuota(withAdmin(), &pb.SetQuotaRequest{TenantId: tenant.GetId(), QuotaLimit: 900})
	if err != nil || set.GetQuotaLimit() != 900 {
		t.Fatalf("调整额度应成功: %v %v", set, err)
	}
	got, err := h.admin.GetTenant(withAdmin(), &pb.GetTenantRequest{TenantId: tenant.GetId()})
	if err != nil || got.GetQuotaLimit() != 900 || got.GetAvailable() != 900 {
		t.Fatalf("查询租户不对: %v %v", got, err)
	}
	_, err = h.admin.SetQuota(withAdmin(), &pb.SetQuotaRequest{TenantId: tenant.GetId(), QuotaLimit: -1})
	wantCode(t, err, codes.InvalidArgument, "bad_request")
	// 额度上限不能低于已经用掉的额度。
	if _, _, err := h.st.Charge(ctx, store.ID(tenant.GetId()), 300); err != nil {
		t.Fatal(err)
	}
	_, err = h.admin.SetQuota(withAdmin(), &pb.SetQuotaRequest{TenantId: tenant.GetId(), QuotaLimit: 100})
	wantCode(t, err, codes.FailedPrecondition, "quota_below_used")
	// 不存在的租户。
	_, err = h.admin.SetQuota(withAdmin(), &pb.SetQuotaRequest{TenantId: "no-such-tenant", QuotaLimit: 100})
	wantCode(t, err, codes.NotFound, "not_found")

	// 再发一把密钥、列出、吊销。
	second, err := h.admin.CreateAPIKey(withAdmin(), &pb.CreateAPIKeyRequest{TenantId: tenant.GetId(), Name: "second"})
	if err != nil || second.GetSecret() == "" || second.GetKey().GetName() != "second" || second.GetKey().GetTenantId() != tenant.GetId() {
		t.Fatalf("发放密钥不对: %v %v", second, err)
	}
	keys, err := h.admin.ListAPIKeys(withAdmin(), &pb.ListAPIKeysRequest{TenantId: tenant.GetId()})
	if err != nil || len(keys.GetKeys()) != 2 || keys.GetKeys()[1].GetRevoked() || keys.GetKeys()[1].GetPrefix() == "" || keys.GetKeys()[1].GetCreatedAt() == nil {
		t.Fatalf("列出密钥不对: %v %v", keys, err)
	}
	if _, err := h.admin.RevokeAPIKey(withAdmin(), &pb.RevokeAPIKeyRequest{TenantId: tenant.GetId(), KeyId: second.GetKey().GetId()}); err != nil {
		t.Fatalf("吊销密钥应成功: %v", err)
	}
	keys, _ = h.admin.ListAPIKeys(withAdmin(), &pb.ListAPIKeysRequest{TenantId: tenant.GetId()})
	if !keys.GetKeys()[1].GetRevoked() {
		t.Fatalf("吊销之后应显示已吊销: %v", keys.GetKeys()[1])
	}
	// 再吊销一次：它已经吊销。
	_, err = h.admin.RevokeAPIKey(withAdmin(), &pb.RevokeAPIKeyRequest{TenantId: tenant.GetId(), KeyId: second.GetKey().GetId()})
	wantCode(t, err, codes.NotFound, "not_found")

	// 设置模型单价。
	price, err := h.admin.UpsertPrice(withAdmin(), &pb.UpsertPriceRequest{Price: &pb.Price{Model: "m1", PromptPerMillion: 2000, CachedPerMillion: 200, CompletionPerMillion: 6000}})
	if err != nil || price.GetModel() != "m1" || price.GetPromptPerMillion() != 2000 {
		t.Fatalf("设置单价不对: %v %v", price, err)
	}
	if p, err := h.st.Price(ctx, "m1"); err != nil || p.PromptPerMillion != 2000 || p.CompletionPerMillion != 6000 {
		t.Fatalf("单价应已写入: %+v %v", p, err)
	}
	_, err = h.admin.UpsertPrice(withAdmin(), &pb.UpsertPriceRequest{Price: &pb.Price{Model: "m2", PromptPerMillion: -1}})
	wantCode(t, err, codes.InvalidArgument, "bad_request")
}

// 没有配置管理口令时，管理服务不注册。
func TestGRPCAdminDisabled(t *testing.T) {
	h := newHarness(t, "")
	_, err := h.admin.CreateTenant(withAdmin(), &pb.CreateTenantRequest{Name: "x", QuotaLimit: 1})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("没有配置管理口令时管理服务应不可用，实际 %v", err)
	}
	// 健康检查只报告已经注册的服务。
	if _, err := h.health.Check(context.Background(), &healthpb.HealthCheckRequest{Service: serviceAdmin}); status.Code(err) != codes.NotFound {
		t.Fatalf("没有注册的服务在健康检查里应是找不到，实际 %v", err)
	}
}

// 健康检查：数据库连得上时报告在服务；两种服务分别报告。
func TestGRPCHealth(t *testing.T) {
	h := newHarness(t, "admin-secret")
	ctx := context.Background()
	for _, name := range []string{"", serviceCodeYard, serviceAdmin} {
		resp, err := h.health.Check(ctx, &healthpb.HealthCheckRequest{Service: name})
		if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
			t.Fatalf("服务 %q 应报告在服务: %v %v", name, resp, err)
		}
	}
	if _, err := h.health.Check(ctx, &healthpb.HealthCheckRequest{Service: "no.such.Service"}); status.Code(err) != codes.NotFound {
		t.Fatalf("不存在的服务应是找不到，实际 %v", err)
	}
}

// 同一种情况在两种接口上的错误代码相同。调用方换一种接口接入时，按错误代码写的分支不用改。
func TestHTTPAndGRPCAgree(t *testing.T) {
	h := newHarness(t, "admin-secret")
	router := h.core.Router()
	ctx := context.Background()
	tenantID, key := h.createTenant(t, "对照租户", 1000)

	// 额度用尽：HTTP 402，gRPC ResourceExhausted，错误代码都是 insufficient_quota。
	if _, _, err := h.st.Charge(ctx, tenantID, 1000); err != nil {
		t.Fatal(err)
	}
	body := strings.NewReader(`{"tasks":[{"instruction":"x"}]}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/tasks", body)
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	var httpResp struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &httpResp); err != nil || w.Code != http.StatusPaymentRequired || httpResp.Error.Code != "insufficient_quota" {
		t.Fatalf("HTTP 的回答不对: %d %s", w.Code, w.Body.String())
	}
	_, err := h.client.SubmitTasks(auth(key), &pb.SubmitTasksRequest{Tasks: []*pb.SubmitTaskInput{{Instruction: "x"}}})
	wantCode(t, err, codes.ResourceExhausted, "insufficient_quota")

	// 密钥错误：HTTP 401，gRPC Unauthenticated，错误代码都是 unauthorized。
	req = httptest.NewRequest(http.MethodGet, "/v1/account", nil)
	req.Header.Set("Authorization", "Bearer cy_wrong")
	w = httptest.NewRecorder()
	router.ServeHTTP(w, req)
	_ = json.Unmarshal(w.Body.Bytes(), &httpResp)
	if w.Code != http.StatusUnauthorized || httpResp.Error.Code != "unauthorized" {
		t.Fatalf("HTTP 的回答不对: %d %s", w.Code, w.Body.String())
	}
	_, err = h.client.GetAccount(auth("cy_wrong"), &pb.GetAccountRequest{})
	wantCode(t, err, codes.Unauthenticated, "unauthorized")

	// 任务不存在：HTTP 404，gRPC NotFound，错误代码都是 not_found。
	req = httptest.NewRequest(http.MethodGet, "/v1/tasks/no-such-task", nil)
	req.Header.Set("Authorization", "Bearer "+key)
	w = httptest.NewRecorder()
	router.ServeHTTP(w, req)
	_ = json.Unmarshal(w.Body.Bytes(), &httpResp)
	if w.Code != http.StatusNotFound || httpResp.Error.Code != "not_found" {
		t.Fatalf("HTTP 的回答不对: %d %s", w.Code, w.Body.String())
	}
	_, err = h.client.GetTask(auth(key), &pb.GetTaskRequest{TaskId: "no-such-task"})
	wantCode(t, err, codes.NotFound, "not_found")
}

// 反射服务不需要凭据：它只公开接口的定义，调用方据此列出有哪些服务。
func TestGRPCReflection(t *testing.T) {
	h := newHarness(t, "admin-secret")
	conn, err := grpc.NewClient(h.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	stream, err := grpc_reflection_v1.NewServerReflectionClient(conn).ServerReflectionInfo(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&grpc_reflection_v1.ServerReflectionRequest{
		MessageRequest: &grpc_reflection_v1.ServerReflectionRequest_ListServices{ListServices: ""},
	}); err != nil {
		t.Fatal(err)
	}
	resp, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, svc := range resp.GetListServicesResponse().GetService() {
		names = append(names, svc.GetName())
	}
	if len(names) == 0 {
		t.Fatalf("反射服务应列出服务: %v", resp)
	}
	found := map[string]bool{}
	for _, n := range names {
		found[n] = true
	}
	if !found[serviceCodeYard] || !found[serviceAdmin] {
		t.Fatalf("应列出两个业务服务，实际 %v", names)
	}
}
