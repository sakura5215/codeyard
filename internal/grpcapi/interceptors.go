package grpcapi

// 本文件是拦截器：每个 gRPC 请求进入业务代码之前都要经过它们。
//
// 顺序：恢复 → 鉴权 → 请求日志 → 业务。放在最前面的拦截器能接住后面的拦截器和业务抛出的崩溃。

import (
	"context"
	"runtime/debug"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/sakura5215/codeyard/internal/api"
	"github.com/sakura5215/codeyard/internal/store"
)

// 元数据里的键。gRPC 的元数据键不区分大小写。
const (
	metaAuthorization = "authorization"
	metaAdminToken    = "x-admin-token"
)

// 服务在 gRPC 里的全名，用来区分一次调用要用哪种鉴权。
const (
	serviceCodeYard = "codeyard.v1.CodeYard"
	serviceAdmin    = "codeyard.v1.Admin"
	serviceHealth   = "grpc.health.v1.Health"
	// serviceReflection 是反射服务的前缀：反射服务有两个版本，名字都以它开头。
	serviceReflection = "grpc.reflection.v1"
)

// tenantKey 是租户标识在上下文里的键。
type tenantKey struct{}

// TenantFrom 取出这次调用所属的租户。只有通过鉴权的调用才有。
func TenantFrom(ctx context.Context) store.ID {
	t, _ := ctx.Value(tenantKey{}).(store.ID)
	return t
}

// unaryInterceptors 返回一元调用的拦截器链。
func (s *Server) unaryInterceptors() grpc.ServerOption {
	return grpc.ChainUnaryInterceptor(s.recoverUnary, s.authUnary, s.logUnary)
}

// streamInterceptors 返回流式调用的拦截器链。
func (s *Server) streamInterceptors() grpc.ServerOption {
	return grpc.ChainStreamInterceptor(s.recoverStream, s.authStream, s.logStream)
}

// 以下鉴权。

// bearerSecret 从元数据里取出 "Bearer <密钥>" 中的密钥。HTTP 接口把同样的内容放在 Authorization 头里。
func bearerSecret(ctx context.Context) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ""
	}
	for _, v := range md.Get(metaAuthorization) {
		if secret := api.BearerToken(v); secret != "" {
			return secret
		}
	}
	return ""
}

func adminToken(ctx context.Context) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ""
	}
	v := md.Get(metaAdminToken)
	if len(v) == 0 {
		return ""
	}
	return strings.TrimSpace(v[0])
}

// authenticate 按被调用的服务检查凭据。
//
// 不认识的服务一律要求密钥：宁可多检查一次，也不能因为写错服务名而漏掉鉴权。
//
//   - CodeYard 服务：用密钥找到租户，放进上下文。
//   - Admin 服务：核对管理口令。
//   - 健康检查：不需要凭据，它由部署环境探测。
//   - 反射服务：不需要凭据。它只公开接口的定义，不返回任何数据；只有开启了反射时才注册。
func (s *Server) authenticate(ctx context.Context, fullMethod string) (context.Context, error) {
	// fullMethod 形如 "/codeyard.v1.CodeYard/GetTask"：去掉开头的斜杠和最后一段方法名，剩下的就是服务名。
	service := fullMethod[1:strings.LastIndexByte(fullMethod, '/')]
	switch service {
	case serviceCodeYard:
		tenant, err := s.core.Authenticate(ctx, bearerSecret(ctx))
		if err != nil {
			return ctx, s.fail(err)
		}
		return context.WithValue(ctx, tenantKey{}, tenant), nil
	case serviceAdmin:
		if !s.core.CheckAdmin(adminToken(ctx)) {
			return ctx, s.fail(api.ErrUnauthorized("管理口令无效"))
		}
		return ctx, nil
	case serviceHealth:
		return ctx, nil
	}
	if strings.HasPrefix(service, serviceReflection) {
		return ctx, nil
	}
	return ctx, s.fail(api.ErrUnauthorized("调用凭据无效"))
}

func (s *Server) authUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	ctx, err := s.authenticate(ctx, info.FullMethod)
	if err != nil {
		return nil, err
	}
	return handler(ctx, req)
}

func (s *Server) authStream(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	ctx, err := s.authenticate(ss.Context(), info.FullMethod)
	if err != nil {
		return err
	}
	return handler(srv, &wrappedStream{ServerStream: ss, ctx: ctx})
}

// wrappedStream 让流式调用换掉上下文（鉴权之后上下文里多了租户）。
type wrappedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *wrappedStream) Context() context.Context { return w.ctx }

// 以下恢复。

// recoverUnary 接住业务代码的崩溃，把它变成内部错误，不让进程退出。
func (s *Server) recoverUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
	defer func() {
		if r := recover(); r != nil {
			s.log.ErrorContext(ctx, "处理请求时崩溃", "method", info.FullMethod, "panic", r, "stack", string(debug.Stack()))
			resp, err = nil, status.New(codes.Internal, "服务内部错误").Err()
		}
	}()
	return handler(ctx, req)
}

// recoverStream 是流式调用的恢复。
func (s *Server) recoverStream(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
	defer func() {
		if r := recover(); r != nil {
			s.log.ErrorContext(ss.Context(), "处理请求时崩溃", "method", info.FullMethod, "panic", r, "stack", string(debug.Stack()))
			err = status.New(codes.Internal, "服务内部错误").Err()
		}
	}()
	return handler(srv, ss)
}

// 以下请求日志。

// logUnary 记录一元调用：哪个方法、以什么状态结束、用了多久。
func (s *Server) logUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	started := time.Now()
	resp, err := handler(ctx, req)
	s.logCall(ctx, info.FullMethod, err, time.Since(started))
	return resp, err
}

// logStream 记录流式调用：保持了多久，以什么状态结束。
func (s *Server) logStream(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	started := time.Now()
	err := handler(srv, ss)
	s.logCall(ss.Context(), info.FullMethod, err, time.Since(started))
	return err
}

func (s *Server) logCall(ctx context.Context, method string, err error, took time.Duration) {
	if strings.HasPrefix(method, "/"+serviceHealth+"/") {
		return
	}
	attrs := []any{"method", method, "code", status.Code(err).String(), "took", took}
	if st, ok := status.FromError(err); ok {
		if code := errorCodeOf(st); code != "" {
			attrs = append(attrs, "codeyard_code", code)
		}
		if st.Code() == codes.Internal {
			attrs = append(attrs, "err", err)
			s.log.ErrorContext(ctx, "请求", attrs...)
			return
		}
	}
	s.log.InfoContext(ctx, "请求", attrs...)
}
