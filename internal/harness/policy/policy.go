// Package policy 是 harness 的审批链。
//
// 模型每次要执行有副作用的操作，先经过这里判断放行还是拒绝。
// CodeYard 的 worker 无人值守，所以结论只有放行和拒绝两种，没有"问用户"。
//
// 命令审批分两级，沿用 codex execpolicy 的做法：
//  1. 结构校验：命令里如果有命令替换这类"结构上看不清内容"的写法，直接拒绝，
//     因为规则判断必须建立在能看清每一条子命令的前提上；
//  2. 规则判断：把命令拆成一条条子命令，逐条检查程序名、参数和重定向目标。
//
// 文件写入由工具自己保证不越出工作区，不经过这里。
package policy

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// Risk 是一次操作的风险等级，由工具在注册时声明。
type Risk int

const (
	// RiskSafe 是只读操作，不经审批链直接放行。
	RiskSafe Risk = iota
	// RiskWrite 是有副作用的操作，交给审批链判断。
	RiskWrite
	// RiskDangerous 是平台策略下一律拒绝的操作。
	RiskDangerous
)

func (r Risk) String() string {
	switch r {
	case RiskSafe:
		return "safe"
	case RiskWrite:
		return "write"
	default:
		return "dangerous"
	}
}

// Request 是一次待审批的操作。
type Request struct {
	// Tool 是工具名。
	Tool string
	// Args 是工具参数。
	Args json.RawMessage
	// Risk 是工具注册时声明的风险等级。
	Risk Risk
	// Command 是 run_command 工具要执行的命令，其他工具为空。
	Command string
}

// Verdict 是审批结论。
type Verdict struct {
	Allow  bool
	Reason string
}

// Decider 判断一次操作是否放行。
type Decider interface {
	Decide(ctx context.Context, req Request) (Verdict, error)
}

// DeciderFunc 把函数适配成 Decider。
type DeciderFunc func(ctx context.Context, req Request) (Verdict, error)

// Decide 实现 Decider。
func (f DeciderFunc) Decide(ctx context.Context, req Request) (Verdict, error) {
	return f(ctx, req)
}

// AllowAll 放行全部操作，只在测试里使用。
func AllowAll() Decider {
	return DeciderFunc(func(context.Context, Request) (Verdict, error) {
		return Verdict{Allow: true}, nil
	})
}

// DefaultDecider 是生产环境使用的审批链：只判断命令，命令为空则放行。
func DefaultDecider() Decider {
	return DeciderFunc(func(_ context.Context, req Request) (Verdict, error) {
		if req.Command == "" {
			return Verdict{Allow: true}, nil
		}
		return CheckShell(req.Command), nil
	})
}

// CheckShell 判断一条 shell 命令是否放行。
func CheckShell(cmd string) Verdict {
	pipelines, err := parseShell(cmd)
	if err != nil {
		return Verdict{Allow: false, Reason: err.Error()}
	}
	for _, p := range pipelines {
		if v := checkPipeline(p); !v.Allow {
			return v
		}
	}
	return Verdict{Allow: true}
}

// checkPipeline 检查一条管道。管道可能由多个子命令用竖线连接而成。
func checkPipeline(p pipeline) Verdict {
	var downloads bool
	for i, c := range p {
		words, v := effectiveWords(c)
		if !v.Allow {
			return v
		}
		if len(words) == 0 {
			continue
		}
		if strings.HasPrefix(words[0], "$") {
			return deny("命令名是变量 %s，无法提前看清要执行什么；请直接写出要运行的程序名", words[0])
		}
		program := programName(words[0])
		args := words[1:]

		if reason, bad := deniedPrograms[program]; bad {
			return deny("禁止运行 %s（%s）", program, reason)
		}
		if rule, ok := inlineScripts[program]; ok && rule(args) {
			return deny("%s 会直接执行后面那段字符串形式的代码，无法提前看清内容；请把要执行的步骤直接写成命令", program)
		}
		switch program {
		case "rm":
			if v := checkRM(args); !v.Allow {
				return v
			}
		case "dd":
			if v := checkDD(args); !v.Allow {
				return v
			}
		case "chmod", "chown", "chgrp":
			if v := checkChmodRoot(args); !v.Allow {
				return v
			}
		}
		if v := checkRedirects(c.redirects); !v.Allow {
			return v
		}
		if isDownloader(program) {
			downloads = true
		}
		// 下载到的内容不直接交给从标准输入读取脚本的解释器。
		if downloads && i > 0 && readsScriptFromStdin(program, args) {
			return deny("禁止把下载到的内容直接交给 %s 执行；请先保存成文件，看清内容后再运行", program)
		}
	}
	return Verdict{Allow: true}
}

func deny(format string, args ...any) Verdict {
	return Verdict{Allow: false, Reason: fmt.Sprintf(format, args...)}
}

// programName 取程序的短名：去掉路径前缀和 .exe 后缀，统一小写。
func programName(w string) string {
	if i := strings.LastIndexAny(w, "/\\"); i >= 0 {
		w = w[i+1:]
	}
	return strings.ToLower(strings.TrimSuffix(w, ".exe"))
}

// wrapperPrograms 是只改变后面命令运行方式的程序，判断时跳过它们。
var wrapperPrograms = map[string]bool{
	"env": true, "command": true, "nohup": true, "time": true, "exec": true, "nice": true,
}

// shellKeywords 是 shell 的关键字。
// 循环和条件语句的每个分支仍然会被逐条检查，所以这里只是跳过关键字本身。
var shellKeywords = map[string]bool{
	"for": true, "while": true, "until": true, "if": true, "then": true, "else": true,
	"elif": true, "fi": true, "do": true, "done": true, "case": true, "esac": true,
	"in": true, "select": true, "function": true, "!": true, "{": true, "}": true,
	"[[": true, "]]": true,
}

// effectiveWords 返回一条子命令里真正运行的程序和参数：
// 去掉开头的变量赋值、包装程序及其选项、关键字。
func effectiveWords(c simpleCommand) ([]string, Verdict) {
	words := c.words
	for len(words) > 0 {
		if isAssignment(words[0]) {
			words = words[1:]
			continue
		}
		if !wrapperPrograms[programName(words[0])] && !shellKeywords[words[0]] {
			break
		}
		words = words[1:]
		// 包装程序自己的选项不参与后续判断。
		for len(words) > 0 && strings.HasPrefix(words[0], "-") {
			words = words[1:]
		}
	}
	return words, Verdict{Allow: true}
}

// isAssignment 判断一个词是不是"名字=值"形式的变量赋值。
func isAssignment(w string) bool {
	i := strings.Index(w, "=")
	if i <= 0 {
		return false
	}
	for _, ch := range w[:i] {
		if !(ch == '_' || ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9') {
			return false
		}
	}
	return true
}
