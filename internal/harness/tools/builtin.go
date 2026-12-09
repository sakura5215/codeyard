package tools

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"strings"
	"time"

	"github.com/sakura5215/codeyard/internal/harness/policy"
	"github.com/sakura5215/codeyard/internal/harness/sandbox"
)

// maxReadBytes 是 read_file 一次最多返回的内容。
const maxReadBytes = 64 * 1024

// RegisterBuiltin 把内置工具登记进注册表，全部属于 ToolsetCoder 工具集。
func RegisterBuiltin(r *Registry) error {
	builtin := []struct {
		tool Tool
		opts RegisterOptions
	}{
		{&ReadFile{}, RegisterOptions{ReadOnly: true, Risk: policy.RiskSafe, Toolsets: []string{ToolsetCoder}}},
		{&ListDir{}, RegisterOptions{ReadOnly: true, Risk: policy.RiskSafe, Toolsets: []string{ToolsetCoder}}},
		{&WriteFile{}, RegisterOptions{Risk: policy.RiskWrite, Toolsets: []string{ToolsetCoder}}},
		{&ApplyPatch{}, RegisterOptions{Risk: policy.RiskWrite, Toolsets: []string{ToolsetCoder}}},
		{&RunCommand{}, RegisterOptions{Risk: policy.RiskWrite, Toolsets: []string{ToolsetCoder}}},
	}
	for _, b := range builtin {
		if err := r.Register(b.tool, b.opts); err != nil {
			return err
		}
	}
	return nil
}

// ToolsetCoder 是编码任务使用的工具集。
const ToolsetCoder = "coder"

// decodeArgs 把调用参数解析到结构里。
func decodeArgs(call Call, v any) error {
	if len(call.Args) == 0 {
		return fmt.Errorf("tools: 缺少参数")
	}
	if err := json.Unmarshal(call.Args, v); err != nil {
		return fmt.Errorf("tools: 参数格式不对: %w", err)
	}
	return nil
}

// ReadFile 读取工作区里的一个文件，带行号。
type ReadFile struct{}

type readFileArgs struct {
	Path string `json:"path"`
	// Offset 是起始行号，从 1 开始；为 0 表示从头开始。
	Offset int `json:"offset"`
	// Limit 是最多返回的行数；为 0 表示 500 行。
	Limit int `json:"limit"`
}

func (t *ReadFile) Spec() Spec {
	return Spec{
		Name: "read_file",
		Description: "读取工作区里一个文件的内容，每行前面带行号。" +
			"文件较大时只返回一部分，用 offset 和 limit 分段读取。",
		Parameters: json.RawMessage(`{"type":"object","properties":{` +
			`"path":{"type":"string","description":"相对工作区根目录的文件路径"},` +
			`"offset":{"type":"integer","description":"起始行号，从 1 开始"},` +
			`"limit":{"type":"integer","description":"最多返回的行数"}},"required":["path"]}`),
	}
}

func (t *ReadFile) Run(ctx context.Context, ws sandbox.Workspace, call Call) (Result, error) {
	var args readFileArgs
	if err := decodeArgs(call, &args); err != nil {
		return Result{Err: err}, nil
	}
	if args.Path == "" {
		return Result{Err: fmt.Errorf("tools: path 不能为空")}, nil
	}
	data, err := ws.ReadFile(ctx, args.Path)
	if err != nil {
		return Result{Err: err}, nil
	}
	lines := splitLines(string(data))
	start := max(args.Offset, 1) - 1
	if start > len(lines) {
		start = len(lines)
	}
	limit := args.Limit
	if limit <= 0 {
		limit = 500
	}
	end := min(start+limit, len(lines))

	var b strings.Builder
	size := 0
	last := start
	for i := start; i < end; i++ {
		line := fmt.Sprintf("%6d\t%s\n", i+1, lines[i])
		if size+len(line) > maxReadBytes {
			break
		}
		b.WriteString(line)
		size += len(line)
		last = i + 1
	}
	if last < len(lines) {
		fmt.Fprintf(&b, "\n[还有 %d 行未显示，用 offset=%d 继续读取]\n", len(lines)-last, last+1)
	}
	return Result{Output: b.String()}, nil
}

// ListDir 列出一个目录的内容。
type ListDir struct{}

type listDirArgs struct {
	Path string `json:"path"`
}

func (t *ListDir) Spec() Spec {
	return Spec{
		Name:        "list_dir",
		Description: "列出一个目录里的文件和子目录。路径为空表示工作区根目录。",
		Parameters: json.RawMessage(`{"type":"object","properties":{` +
			`"path":{"type":"string","description":"相对工作区根目录的目录路径"}}}`),
	}
}

func (t *ListDir) Run(ctx context.Context, ws sandbox.Workspace, call Call) (Result, error) {
	var args listDirArgs
	if err := decodeArgs(call, &args); err != nil {
		return Result{Err: err}, nil
	}
	entries, err := ws.ListDir(ctx, args.Path)
	if err != nil {
		return Result{Err: err}, nil
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.IsDir {
			names = append(names, e.Name+"/")
		} else {
			names = append(names, fmt.Sprintf("%s (%d 字节)", e.Name, e.Size))
		}
	}
	if len(names) == 0 {
		return Result{Output: "(空目录)\n"}, nil
	}
	return Result{Output: strings.Join(names, "\n") + "\n"}, nil
}

// WriteFile 把内容整体写入一个文件，会覆盖已有内容。
type WriteFile struct{}

type writeFileArgs struct {
	Path    string `json:"path"`
	Content string `json:"content"`
}

func (t *WriteFile) Spec() Spec {
	return Spec{
		Name: "write_file",
		Description: "把内容整体写入一个文件，文件已存在时覆盖。" +
			"修改已有文件时优先使用 apply_patch，只有新建文件时才用这个工具。",
		Parameters: json.RawMessage(`{"type":"object","properties":{` +
			`"path":{"type":"string","description":"相对工作区根目录的文件路径"},` +
			`"content":{"type":"string","description":"文件的完整内容"}},"required":["path","content"]}`),
	}
}

func (t *WriteFile) Run(ctx context.Context, ws sandbox.Workspace, call Call) (Result, error) {
	var args writeFileArgs
	if err := decodeArgs(call, &args); err != nil {
		return Result{Err: err}, nil
	}
	if args.Path == "" {
		return Result{Err: fmt.Errorf("tools: path 不能为空")}, nil
	}
	if err := ws.WriteFile(ctx, args.Path, []byte(args.Content)); err != nil {
		return Result{Err: err}, nil
	}
	return Result{Output: fmt.Sprintf("已写入 %s（%d 字节）\n", args.Path, len(args.Content))}, nil
}

// RunCommand 在工作区里执行一条 shell 命令。
type RunCommand struct{}

type runCommandArgs struct {
	Command string `json:"command"`
	// TimeoutSeconds 是命令的最长运行时间；为 0 表示 120 秒。
	TimeoutSeconds int `json:"timeout_seconds"`
	// WorkDir 是相对工作区根目录的目录；为空表示根目录。
	WorkDir string `json:"workdir"`
}

func (t *RunCommand) Spec() Spec {
	return Spec{
		Name: "run_command",
		Description: "在工作区里执行一条 shell 命令，返回合并后的输出和退出码。" +
			"命令会先经过安全审批，被拒绝时会返回拒绝原因。" +
			"命令里不要使用 $(...) 命令替换或把命令包在引号里交给 sh -c，这类写法会被拒绝。",
		Parameters: json.RawMessage(`{"type":"object","properties":{` +
			`"command":{"type":"string","description":"要执行的 shell 命令"},` +
			`"timeout_seconds":{"type":"integer","description":"最长运行时间（秒）"},` +
			`"workdir":{"type":"string","description":"相对工作区根目录的工作目录"}},"required":["command"]}`),
	}
}

// PolicyRequest 把命令交给审批链。
func (t *RunCommand) PolicyRequest(call Call) (policy.Request, error) {
	var args runCommandArgs
	if err := decodeArgs(call, &args); err != nil {
		return policy.Request{}, err
	}
	return policy.Request{Tool: "run_command", Args: call.Args, Risk: policy.RiskWrite, Command: args.Command}, nil
}

func (t *RunCommand) Run(ctx context.Context, ws sandbox.Workspace, call Call) (Result, error) {
	var args runCommandArgs
	if err := decodeArgs(call, &args); err != nil {
		return Result{Err: err}, nil
	}
	if strings.TrimSpace(args.Command) == "" {
		return Result{Err: fmt.Errorf("tools: command 不能为空")}, nil
	}
	out, err := ws.Run(ctx, args.Command, sandbox.RunOptions{
		Timeout: seconds(args.TimeoutSeconds),
		WorkDir: args.WorkDir,
	})
	if err != nil {
		return Result{Err: err}, nil
	}
	var b strings.Builder
	b.WriteString(out.Stdout)
	if out.Truncated {
		b.WriteString("\n[输出过长，已截断；请把输出写到文件后再分段读取]\n")
	}
	fmt.Fprintf(&b, "\n[退出码 %d，用时 %.1f 秒]\n", out.ExitCode, out.Duration.Seconds())
	return Result{Output: b.String()}, nil
}

func seconds(n int) time.Duration {
	if n <= 0 {
		return 0
	}
	return time.Duration(n) * time.Second
}

// splitLines 把文本按行切开，末尾的换行不产生空行。
func splitLines(s string) []string {
	s = strings.TrimSuffix(s, "\n")
	if s == "" {
		return nil
	}
	return strings.Split(strings.ReplaceAll(s, "\r\n", "\n"), "\n")
}

// cleanRel 清理相对路径并拒绝逃出工作区的写法。
func cleanRel(p string) (string, error) {
	p = strings.ReplaceAll(p, "\\", "/")
	if strings.HasPrefix(p, "/") {
		return "", fmt.Errorf("tools: 不允许绝对路径 %s", p)
	}
	clean := path.Clean(p)
	if clean == ".." || strings.HasPrefix(clean, "../") {
		return "", fmt.Errorf("tools: 不允许访问工作区之外的路径 %s", p)
	}
	if clean == "." {
		return "", fmt.Errorf("tools: 路径不能是目录本身 %s", p)
	}
	return clean, nil
}
