package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/sakura5215/codeyard/internal/harness/policy"
	"github.com/sakura5215/codeyard/internal/harness/sandbox"
	"github.com/sakura5215/codeyard/internal/llm"
)

// ErrDenied 表示这次调用被审批链拒绝，拒绝原因在错误信息里。
var ErrDenied = errors.New("tools: 操作被审批链拒绝")

// Outcome 是一次工具调用的执行结果。
type Outcome struct {
	Call llm.ToolCall
	// Output 是回填给模型的结果文本。出错或被拒绝时，Output 里写明原因。
	Output string
	// Err 非空表示工具没有执行或执行失败。
	Err    error
	Denied bool
	Took   time.Duration
}

// Observer 观察工具的执行过程，主循环用它把工具调用情况发成进度事件。
type Observer interface {
	// OnCalled 在工具真正开始执行前调用。被拒绝或无法识别的调用不会触发。
	OnCalled(call llm.ToolCall)
	// OnFinished 在每次调用结束时调用，包括被拒绝和无法识别的调用。
	OnFinished(out Outcome)
}

// ExecutorOptions 是执行器的参数。
type ExecutorOptions struct {
	// MaxOutput 是每个工具结果保留的最大字符数，0 表示 20000。
	MaxOutput int
	// Parallelism 是只读工具并发执行的最大数量，0 表示 4。
	Parallelism int
	// Access 说明这次运行可以用哪些工具（见 Access）。
	Access  Access
	Observe Observer
}

// Executor 负责一轮里多个工具调用的执行顺序和审批。
//
// 一轮里的调用如果全部是只读工具，就并发执行；只要有一个会改动工作区，就按顺序逐个执行，
// 避免后面的调用读到一半被前面的调用改掉的内容。每个调用执行前都先过审批链。
type Executor struct {
	reg  *Registry
	dec  policy.Decider
	opts ExecutorOptions
}

// NewExecutor 创建执行器。dec 为 nil 时放行全部有副作用的操作，只在测试里使用。
func NewExecutor(reg *Registry, dec policy.Decider, opts ExecutorOptions) *Executor {
	if opts.MaxOutput <= 0 {
		opts.MaxOutput = 20000
	}
	if opts.Parallelism <= 0 {
		opts.Parallelism = 4
	}
	return &Executor{reg: reg, dec: dec, opts: opts}
}

// Execute 执行一轮里的全部调用，返回结果与调用一一对应、顺序一致。
func (e *Executor) Execute(ctx context.Context, calls []llm.ToolCall, toolset string, ws sandbox.Workspace) []Outcome {
	outcomes := make([]Outcome, len(calls))
	e.ExecuteEach(ctx, calls, toolset, ws, func(o Outcome) { outcomes[indexOf(o.Call, calls)] = o })
	return outcomes
}

func indexOf(call llm.ToolCall, calls []llm.ToolCall) int {
	for i := range calls {
		if calls[i].ID == call.ID {
			return i
		}
	}
	return -1
}

// ExecuteEach 执行一轮里的全部调用，每个调用一结束就调用 done 交出它的结果。
//
// 调用之间并发执行时，done 的调用顺序是结束的先后，并且可能来自不同的协程；
// 需要保证顺序的地方由调用方自己加锁。
func (e *Executor) ExecuteEach(ctx context.Context, calls []llm.ToolCall, toolset string, ws sandbox.Workspace, done func(Outcome)) {
	if allReadOnly(e.reg, calls) {
		sem := make(chan struct{}, e.opts.Parallelism)
		var wg sync.WaitGroup
		for _, call := range calls {
			wg.Add(1)
			go func() {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				done(e.runOne(ctx, call, toolset, ws))
			}()
		}
		wg.Wait()
		return
	}
	for _, call := range calls {
		done(e.runOne(ctx, call, toolset, ws))
	}
}

func allReadOnly(reg *Registry, calls []llm.ToolCall) bool {
	for _, c := range calls {
		_, opts, ok := reg.Get(c.Name)
		if !ok || !opts.ReadOnly {
			return false
		}
	}
	return true
}

func (e *Executor) runOne(ctx context.Context, call llm.ToolCall, toolset string, ws sandbox.Workspace) Outcome {
	tool, opts, ok := e.reg.Get(call.Name)
	if !ok {
		return e.finish(failed(call, fmt.Errorf("tools: 没有名为 %s 的工具", call.Name)))
	}
	if !e.reg.InToolsetFor(call.Name, toolset, e.opts.Access) {
		if _, opts, ok := e.reg.Get(call.Name); ok && opts.MainOnly {
			if e.opts.Access.SubAgent {
				return e.finish(deniedOutcome(call, fmt.Sprintf("工具 %s 只有主智能体可以使用，子智能体不能再派出子智能体", call.Name)))
			}
			return e.finish(deniedOutcome(call, fmt.Sprintf("工具 %s 在这个任务里不可用：这个任务不允许派出子智能体", call.Name)))
		}
		return e.finish(deniedOutcome(call, fmt.Sprintf("工具 %s 不在本次任务的可用范围内", call.Name)))
	}
	verdict, err := e.approve(ctx, tool, opts, call)
	switch {
	case err != nil:
		// 审批链自己出错时按拒绝处理，不放过任何未经判断的操作。
		return e.finish(deniedOutcome(call, fmt.Sprintf("审批链无法判断这次操作: %v", err)))
	case !verdict.Allow:
		return e.finish(deniedOutcome(call, verdict.Reason))
	}
	if e.opts.Observe != nil {
		e.opts.Observe.OnCalled(call)
	}
	started := time.Now()
	res, err := tool.Run(ctx, ws, Call{ID: call.ID, Args: call.Args})
	out := Outcome{Call: call, Took: time.Since(started)}
	switch {
	case res.Err != nil:
		out.Err = res.Err
		out.Output = "错误: " + res.Err.Error()
	case err != nil:
		out.Err = err
		out.Output = "错误: " + err.Error()
	default:
		out.Output = truncate(res.Output, e.opts.MaxOutput)
	}
	return e.finish(out)
}

// finish 通知观察方这次调用已经结束。
func (e *Executor) finish(out Outcome) Outcome {
	if e.opts.Observe != nil {
		e.opts.Observe.OnFinished(out)
	}
	return out
}

// approve 按工具声明的风险等级决定是否需要交给审批链。
func (e *Executor) approve(ctx context.Context, tool Tool, opts RegisterOptions, call llm.ToolCall) (policy.Verdict, error) {
	switch opts.Risk {
	case policy.RiskSafe:
		return policy.Verdict{Allow: true}, nil
	case policy.RiskDangerous:
		return policy.Verdict{Allow: false, Reason: "这个操作属于平台禁止的危险操作"}, nil
	}
	if e.dec == nil {
		return policy.Verdict{Allow: true}, nil
	}
	req := policy.Request{Tool: call.Name, Args: call.Args, Risk: opts.Risk}
	if aware, ok := tool.(PolicyAware); ok {
		var err error
		req, err = aware.PolicyRequest(Call{ID: call.ID, Args: call.Args})
		if err != nil {
			return policy.Verdict{}, err
		}
	}
	return e.dec.Decide(ctx, req)
}

func failed(call llm.ToolCall, err error) Outcome {
	return Outcome{Call: call, Err: err, Output: "错误: " + err.Error()}
}

func deniedOutcome(call llm.ToolCall, reason string) Outcome {
	err := fmt.Errorf("%w: %s", ErrDenied, reason)
	return Outcome{Call: call, Err: err, Output: "操作被拒绝: " + reason + "\n", Denied: true}
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + fmt.Sprintf("\n[结果过长，已截断，原本共 %d 个字符]\n", len(s))
}

// ArgString 取出调用里某个字符串参数，用于日志。
func ArgString(args json.RawMessage, key string) string {
	var m map[string]any
	if err := json.Unmarshal(args, &m); err != nil {
		return ""
	}
	s, _ := m[key].(string)
	return strings.TrimSpace(s)
}
