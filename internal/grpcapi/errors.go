package grpcapi

// 本文件把接口的错误翻译成 gRPC 状态。
//
// HTTP 用状态码，gRPC 也用自己的状态码，两者不是一一对应的（例如 HTTP 的 409 在 gRPC 里按情况
// 分成 AlreadyExists、FailedPrecondition、Aborted）。为了让调用方不必解析文字就能分清情况，
// 状态里再附带一个 ErrorInfo：Reason 是接口的错误代码，与 HTTP 接口返回的 code 是同一套。

import (
	"errors"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/sakura5215/codeyard/internal/api"
)

// errorDomain 是 ErrorInfo 里的域名，标明这个错误代码是 CodeYard 定义的。
const errorDomain = "codeyard"

// grpcCodes 把接口的错误代码翻译成 gRPC 状态码。
var grpcCodes = map[string]codes.Code{
	"bad_request":        codes.InvalidArgument,
	"unauthorized":       codes.Unauthenticated,
	"not_found":          codes.NotFound,
	"conflict":           codes.AlreadyExists,
	"already_finished":   codes.FailedPrecondition,
	"session_busy":       codes.Aborted,
	"inbox_full":         codes.Aborted,
	"quota_below_used":   codes.FailedPrecondition,
	"insufficient_quota": codes.ResourceExhausted,
	"rate_limited":       codes.ResourceExhausted,
	"internal":           codes.Internal,
}

// fail 翻译一次调用返回的错误。内部错误在这里记下原因：原因只进日志，不返回给调用方。
func (s *Server) fail(err error) error {
	var e *api.Error
	if errors.As(err, &e) && e.Status >= 500 {
		s.log.Error("接口内部错误", "err", e.Cause())
	}
	return errStatus(err)
}

// statusOf 把接口的错误翻译成 gRPC 状态。
//
// 不是接口错误的错误（比如存储层直接返回的错误）按内部错误处理：原因只写日志，不返回给调用方。
func errStatus(err error) error {
	var e *api.Error
	if !errors.As(err, &e) {
		e = api.InternalError(err)
	}
	code, ok := grpcCodes[e.Code]
	if !ok {
		code = codes.Internal
	}
	message := e.Message
	if code == codes.Internal {
		message = "服务内部错误"
	}
	st := status.New(code, message)
	// 带上机器可读的错误代码。附带失败不影响状态本身。
	if detailed, derr := st.WithDetails(&errdetails.ErrorInfo{Reason: e.Code, Domain: errorDomain}); derr == nil {
		st = detailed
	}
	return st.Err()
}

// errorCodeOf 从 gRPC 状态里取出接口的错误代码。状态里没有时返回空串。
func errorCodeOf(st *status.Status) string {
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok {
			return info.GetReason()
		}
	}
	return ""
}
