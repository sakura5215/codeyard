package api

// 本文件说明一个任务是怎么结束的。
//
// 任务没做完就结束时，调用方最需要分清的是"中途停下"和"出错"：
//   - 中途停下是平台按规则主动停的，不是哪里坏了：额度不够发起下一次请求、轮数或运行时间到了上限。
//     停下之前的进度都保留着，用户补上额度或提新的要求就能接着做。
//   - 出错是哪里坏了：模型服务出错、沙箱起不来、会话日志写不进去等。对话记录和工作区通常也还在，
//     用户也可以接着上一次的结果继续。
// 任务表里这两种都记为失败，区别写在任务结果里；这里把它整理成固定的字段，调用方不用去解析文字。

import (
	"encoding/json"

	"github.com/sakura5215/codeyard/internal/store"
)

// 结束方式。
const (
	outcomeCompleted = "completed"
	outcomeStopped   = "stopped"
	outcomeFailed    = "failed"
	outcomeCancelled = "cancelled"
)

// outcomeView 说明一个已经结束的任务是怎么结束的。
type outcomeView struct {
	// Kind 是结束的方式：completed（正常结束）、stopped（中途停下，不是出错）、failed（出错）、cancelled（被取消）。
	Kind string `json:"kind"`
	// ReasonCode 进一步说明停下或出错的原因：
	// 停下时是 quota_exhausted（额度不够）、max_turns（轮数达到上限）、timeout（运行时间达到上限）；出错时是 error。
	ReasonCode string `json:"reason_code,omitempty"`
	// Reason 是写给用户看的一句话说明。正常结束时为空。
	Reason string `json:"reason,omitempty"`
	// CanContinue 表示任务没有做完，用户可以接着上一次的结果继续提要求。
	CanContinue bool `json:"can_continue"`
}

// stoppedReasons 列出主循环里属于"中途停下"的结束方式。
var stoppedReasons = map[string]bool{"quota_exhausted": true, "max_turns": true, "timeout": true}

// outcomeOf 根据任务的状态和结果整理出它是怎么结束的。任务还没有结束时返回 nil。
func outcomeOf(t store.Task) *outcomeView {
	if !t.Status.Terminal() {
		return nil
	}
	switch t.Status {
	case store.StatusSucceeded:
		return &outcomeView{Kind: outcomeCompleted}
	case store.StatusCancelled:
		return &outcomeView{Kind: outcomeCancelled, Reason: "任务被取消", CanContinue: true}
	}
	// 失败的任务：结果里记着主循环的结束方式，据此区分"中途停下"和"出错"。
	// 结果为空时是任务没有运行就失败了（比如 worker 反复失联、重试次数用完），按出错处理。
	var result struct {
		Status string `json:"status"`
	}
	if t.Result != "" {
		_ = json.Unmarshal([]byte(t.Result), &result)
	}
	if stoppedReasons[result.Status] {
		return &outcomeView{Kind: outcomeStopped, ReasonCode: result.Status, Reason: t.LastError, CanContinue: true}
	}
	return &outcomeView{Kind: outcomeFailed, ReasonCode: "error", Reason: t.LastError, CanContinue: true}
}
