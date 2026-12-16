package api

// 本文件定义接口返回给调用方的错误。
//
// HTTP 和 gRPC 共用同一个错误：业务代码只说"这是哪一类错误"，两种传输各自把它翻译成自己的状态码。
// 调用方按 Code 分支，不要解析文字；两种接口的 Code 是同一套。

import (
	"errors"
	"net/http"
)

// Error 是接口返回给调用方的错误。
type Error struct {
	// Code 是稳定的机器可读代码：bad_request、unauthorized、not_found、conflict、already_finished、
	// session_busy、inbox_full、quota_below_used、insufficient_quota、internal。
	Code string
	// Message 是写给用户看的说明。
	Message string
	// Status 是 HTTP 接口对应的状态码。
	Status int
	// err 是内部原因，只写日志，不返回给调用方。
	err error
}

func (e *Error) Error() string {
	if e.err != nil {
		return "api: " + e.Code + ": " + e.err.Error()
	}
	return "api: " + e.Code + ": " + e.Message
}

// Unwrap 返回内部原因。
func (e *Error) Unwrap() error { return e.err }

// ErrBadRequest 表示请求不合法。
func ErrBadRequest(message string) *Error {
	return &Error{Code: "bad_request", Message: message, Status: http.StatusBadRequest}
}

// ErrUnauthorized 表示没有带调用凭据，或者凭据无效。
func ErrUnauthorized(message string) *Error {
	return &Error{Code: "unauthorized", Message: message, Status: http.StatusUnauthorized}
}

// ErrNotFound 表示记录不存在，或者不属于当前租户。两种情况给同一个回答，不透露它是否存在。
func ErrNotFound(message string) *Error {
	return &Error{Code: "not_found", Message: message, Status: http.StatusNotFound}
}

// ErrConflict 表示请求和已有的记录冲突，例如幂等键、租户名已经被使用。
func ErrConflict(message string) *Error {
	return &Error{Code: "conflict", Message: message, Status: http.StatusConflict}
}

// ErrAlreadyFinished 表示要操作的任务已经结束。
func ErrAlreadyFinished(message string) *Error {
	return &Error{Code: "already_finished", Message: message, Status: http.StatusConflict}
}

// ErrSessionBusy 表示会话里还有任务没有结束，此时不能接空内容的"继续"。
func ErrSessionBusy(message string) *Error {
	return &Error{Code: "session_busy", Message: message, Status: http.StatusConflict}
}

// ErrInboxFull 表示会话里排队的消息已经到了上限。
func ErrInboxFull(message string) *Error {
	return &Error{Code: "inbox_full", Message: message, Status: http.StatusConflict}
}

// ErrQuotaBelowUsed 表示要把额度上限调到已经用掉的额度以下。
func ErrQuotaBelowUsed(message string) *Error {
	return &Error{Code: "quota_below_used", Message: message, Status: http.StatusConflict}
}

// ErrInsufficientQuota 表示租户的可用额度为零：接了也发不出第一次模型请求。
func ErrInsufficientQuota(message string) *Error {
	return &Error{Code: "insufficient_quota", Message: message, Status: http.StatusPaymentRequired}
}

// ErrRateLimited 表示租户的请求超过了每分钟上限（Redis 限流，R1）。
// Redis 不可用时放行，不因为限流组件故障拒绝正常请求。
func ErrRateLimited(message string) *Error {
	return &Error{Code: "rate_limited", Message: message, Status: http.StatusTooManyRequests}
}

// InternalError 把内部错误包成返回给调用方的错误。原因只进日志。
// 不是接口错误的错误（比如存储层直接返回的错误）也用它包起来。
func InternalError(err error) *Error {
	if err == nil {
		err = errors.New("未知错误")
	}
	return &Error{Code: "internal", Message: "服务内部错误", Status: http.StatusInternalServerError, err: err}
}

// Cause 返回内部错误的原因，只用于写日志。
func (e *Error) Cause() error {
	if e.err != nil {
		return e.err
	}
	return e
}
