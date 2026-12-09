// Package tools 是 harness 的工具系统：工具实现、注册表、执行器三部分。
//
//   - 工具实现：每个工具知道自己怎么执行，只通过 sandbox.Workspace 接触文件和进程。
//   - 注册表：登记有哪些工具、各自的风险等级、属于哪些工具集。
//   - 执行器：一轮里模型要求的多个工具调用，由它决定执行顺序，并在执行前过审批链。
package tools

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"

	"github.com/sakura5215/codeyard/internal/harness/policy"
	"github.com/sakura5215/codeyard/internal/harness/sandbox"
	"github.com/sakura5215/codeyard/internal/llm"
)

// Spec 是工具的名称、说明和参数格式，会原样交给模型。
type Spec struct {
	Name        string
	Description string
	// Parameters 是参数的 JSON Schema。
	Parameters json.RawMessage
}

// Call 是模型发起的一次工具调用。
type Call struct {
	ID   string
	Args json.RawMessage
}

// Result 是一次工具执行的结果。Err 表示工具本身没能执行。
type Result struct {
	Output string
	Err    error
}

// Tool 是一个工具。
type Tool interface {
	Spec() Spec
	Run(ctx context.Context, ws sandbox.Workspace, call Call) (Result, error)
}

// PolicyAware 由需要审批链按参数内容判断的工具实现。
// 目前只有执行命令的工具有这个需要：审批链要看到具体命令。
type PolicyAware interface {
	PolicyRequest(call Call) (policy.Request, error)
}

// RegisterOptions 是登记一个工具时的选项。
type RegisterOptions struct {
	// ReadOnly 为 true 的工具可以和其他只读工具并发执行。
	ReadOnly bool
	// Risk 是工具的风险等级；ReadOnly 为 true 时必须是 RiskSafe。
	Risk policy.Risk
	// Toolsets 列出这个工具属于哪些工具集，为空表示属于全部工具集。
	Toolsets []string
}

// ToolsetAll 是包含全部工具的工具集名。
const ToolsetAll = "all"

type registered struct {
	tool Tool
	opts RegisterOptions
}

// Registry 是工具注册表。
type Registry struct {
	mu       sync.RWMutex
	tools    map[string]registered
	order    []string
	toolsets map[string]map[string]bool
}

// NewRegistry 创建空的注册表。
func NewRegistry() *Registry {
	return &Registry{tools: map[string]registered{}, toolsets: map[string]map[string]bool{}}
}

// Register 登记一个工具。同名工具只能登记一次。
func (r *Registry) Register(tool Tool, opts RegisterOptions) error {
	spec := tool.Spec()
	if spec.Name == "" {
		return fmt.Errorf("tools: 工具名不能为空")
	}
	if opts.ReadOnly && opts.Risk != policy.RiskSafe {
		return fmt.Errorf("tools: 只读工具 %s 的风险等级必须是 RiskSafe", spec.Name)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.tools[spec.Name]; exists {
		return fmt.Errorf("tools: 工具 %s 重复登记", spec.Name)
	}
	r.tools[spec.Name] = registered{tool: tool, opts: opts}
	r.order = append(r.order, spec.Name)
	for _, set := range opts.Toolsets {
		if r.toolsets[set] == nil {
			r.toolsets[set] = map[string]bool{}
		}
		r.toolsets[set][spec.Name] = true
	}
	return nil
}

// InToolset 判断一个工具是否在指定工具集里。
func (r *Registry) InToolset(name, toolset string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.inToolsetLocked(name, toolset)
}

// Definitions 返回某个工具集里全部工具的定义，顺序与登记顺序一致。
func (r *Registry) Definitions(toolset string) ([]llm.ToolDef, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	defs := make([]llm.ToolDef, 0, len(r.order))
	for _, name := range r.order {
		if !r.inToolsetLocked(name, toolset) {
			continue
		}
		spec := r.tools[name].tool.Spec()
		defs = append(defs, llm.ToolDef{Name: spec.Name, Description: spec.Description, Parameters: spec.Parameters})
	}
	return defs, nil
}

func (r *Registry) inToolsetLocked(name, toolset string) bool {
	reg, ok := r.tools[name]
	if !ok {
		return false
	}
	if toolset == "" || toolset == ToolsetAll || len(reg.opts.Toolsets) == 0 {
		return true
	}
	return r.toolsets[toolset][name]
}

// Options 返回一个工具的登记选项。
func (r *Registry) Options(name string) (RegisterOptions, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	reg, ok := r.tools[name]
	if !ok {
		return RegisterOptions{}, false
	}
	return reg.opts, true
}

// Names 返回某个工具集里的工具名，按名字排序。
func (r *Registry) Names(toolset string) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var names []string
	for name := range r.tools {
		if r.inToolsetLocked(name, toolset) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

// Get 按名字取工具。
func (r *Registry) Get(name string) (Tool, RegisterOptions, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	reg, ok := r.tools[name]
	if !ok {
		return nil, RegisterOptions{}, false
	}
	return reg.tool, reg.opts, true
}
