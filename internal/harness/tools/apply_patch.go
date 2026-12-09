package tools

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/sakura5215/codeyard/internal/harness/sandbox"
)

// ApplyPatch 用补丁格式修改文件，格式沿用 codex 的做法。
//
//	*** Begin Patch
//	*** Update File: path/to/file.go
//	@@ func foo() {
//	 context line
//	-old line
//	+new line
//	*** Add File: path/to/new.go
//	+content
//	*** Delete File: path/to/old.go
//	*** End Patch
//
// 一个补丁里的全部修改先在内存里算好，任何一处对不上就整体放弃，不写任何文件；
// 全部算对之后才统一写入。这样模型给出的补丁有错时，工作区不会停在改了一半的状态。
type ApplyPatch struct{}

type applyPatchArgs struct {
	Patch string `json:"patch"`
}

func (t *ApplyPatch) Spec() Spec {
	return Spec{
		Name: "apply_patch",
		Description: "用补丁修改文件，一次可以改多个文件，要么全部生效，要么全部不生效。" +
			"修改已有文件用 Update File：每个修改块以 @@ 开头，" +
			"用空格开头的行表示原文件里不变的上下文，减号开头的行表示要删除的行，加号开头的行表示要新增的行。" +
			"新建文件用 Add File，内容每行以加号开头。删除文件用 Delete File。" +
			"上下文必须与原文件逐字一致。",
		Parameters: json.RawMessage(`{"type":"object","properties":{` +
			`"patch":{"type":"string","description":"补丁内容"}},"required":["patch"]}`),
	}
}

func (t *ApplyPatch) Run(ctx context.Context, ws sandbox.Workspace, call Call) (Result, error) {
	var args applyPatchArgs
	if err := decodeArgs(call, &args); err != nil {
		return Result{Err: err}, nil
	}
	changes, err := parsePatch(args.Patch)
	if err != nil {
		return Result{Err: err}, nil
	}
	for i := range changes {
		if err := changes[i].resolve(ctx, ws); err != nil {
			return Result{Err: err}, nil
		}
	}
	// 全部修改都算对了，才开始写文件。
	for i := range changes {
		if err := changes[i].apply(ctx, ws); err != nil {
			return Result{Err: fmt.Errorf("tools: 补丁只应用了一部分: %w", err)}, nil
		}
	}
	return Result{Output: summarize(changes)}, nil
}

// change 是补丁里针对一个文件的一处修改。
type change struct {
	kind    changeKind
	path    string
	hunks   []hunk
	content string
	// newContent 是算出来的新内容；删除文件时为空。
	newContent string
}

type changeKind int

const (
	changeUpdate changeKind = iota
	changeAdd
	changeDelete
)

// hunk 是一处修改：在原文件里找到 oldLines，替换成 newLines。
type hunk struct {
	oldLines []string
	newLines []string
}

func parsePatch(text string) ([]*change, error) {
	lines := strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n")
	var changes []*change
	var cur *change
	inHunk := false
	sawBegin := false
	sawEnd := false

	add := func() {
		changes = append(changes, cur)
	}
	for n, raw := range lines {
		line := strings.TrimRight(raw, " \t\r")
		switch {
		case line == "":
			// 修改块外面的空行跳过；修改块里面的空行当作一行空的上下文。
			if inHunk && cur != nil && cur.kind == changeUpdate && len(cur.hunks) > 0 {
				h := &cur.hunks[len(cur.hunks)-1]
				h.oldLines = append(h.oldLines, "")
				h.newLines = append(h.newLines, "")
			}
		case strings.HasPrefix(line, "*** Begin Patch"):
			sawBegin = true
		case strings.HasPrefix(line, "*** Update File: "):
			if cur != nil {
				add()
			}
			cur = &change{kind: changeUpdate, path: strings.TrimSpace(strings.TrimPrefix(line, "*** Update File: "))}
			inHunk = false
		case strings.HasPrefix(line, "*** Add File: "):
			if cur != nil {
				add()
			}
			cur = &change{kind: changeAdd, path: strings.TrimSpace(strings.TrimPrefix(line, "*** Add File: "))}
			inHunk = true
		case strings.HasPrefix(line, "*** Delete File: "):
			if cur != nil {
				add()
			}
			cur = &change{kind: changeDelete, path: strings.TrimSpace(strings.TrimPrefix(line, "*** Delete File: "))}
			inHunk = false
		case strings.HasPrefix(line, "*** End Patch"):
			if cur != nil {
				add()
				cur = nil
			}
			sawEnd = true
		case strings.HasPrefix(line, "*** Move to:"):
			return nil, fmt.Errorf("tools: 补丁第 %d 行：暂不支持移动文件，请拆成新建和删除", n+1)
		case strings.HasPrefix(line, "***"):
			return nil, fmt.Errorf("tools: 补丁第 %d 行：无法识别的指令 %q", n+1, line)
		case strings.HasPrefix(line, "@@"):
			if cur == nil || cur.kind != changeUpdate {
				return nil, fmt.Errorf("tools: 补丁第 %d 行：@@ 只能出现在 Update File 里", n+1)
			}
			// @@ 后面的文字只是给人看的定位说明，匹配时以实际的上下文行为准。
			cur.hunks = append(cur.hunks, hunk{})
			inHunk = true
		case strings.HasPrefix(line, "\\ No newline at end of file"):
			// 只是提示文件末尾没有换行，不影响内容。
		default:
			if cur == nil {
				if !sawBegin && !sawEnd && strings.TrimSpace(line) != "" {
					return nil, fmt.Errorf("tools: 补丁第 %d 行：缺少文件指令", n+1)
				}
				continue
			}
			switch {
			case strings.HasPrefix(line, "+"):
				if cur.kind == changeDelete {
					return nil, fmt.Errorf("tools: 补丁第 %d 行：Delete File 里不能有内容行", n+1)
				}
				text := strings.TrimPrefix(line, "+")
				if cur.kind == changeAdd {
					cur.content += text + "\n"
				} else {
					if len(cur.hunks) == 0 {
						return nil, fmt.Errorf("tools: 补丁第 %d 行：修改块必须以 @@ 开头", n+1)
					}
					h := &cur.hunks[len(cur.hunks)-1]
					h.newLines = append(h.newLines, text)
				}
			case strings.HasPrefix(line, "-"):
				if cur.kind != changeUpdate || len(cur.hunks) == 0 {
					return nil, fmt.Errorf("tools: 补丁第 %d 行：减号开头的行只能出现在 Update File 的修改块里", n+1)
				}
				h := &cur.hunks[len(cur.hunks)-1]
				h.oldLines = append(h.oldLines, strings.TrimPrefix(line, "-"))
			case strings.HasPrefix(line, " "):
				if cur.kind == changeDelete {
					return nil, fmt.Errorf("tools: 补丁第 %d 行：Delete File 里不能有内容行", n+1)
				}
				text := strings.TrimPrefix(line, " ")
				if cur.kind == changeAdd {
					cur.content += text + "\n"
				} else {
					if len(cur.hunks) == 0 {
						return nil, fmt.Errorf("tools: 补丁第 %d 行：修改块必须以 @@ 开头", n+1)
					}
					h := &cur.hunks[len(cur.hunks)-1]
					h.oldLines = append(h.oldLines, text)
					h.newLines = append(h.newLines, text)
				}
			default:
				return nil, fmt.Errorf("tools: 补丁第 %d 行：修改块里的行必须以空格、加号或减号开头", n+1)
			}
		}
	}
	if cur != nil {
		add()
	}
	if len(changes) == 0 {
		return nil, fmt.Errorf("tools: 补丁里没有任何文件修改")
	}
	for c := range changes {
		if changes[c].path == "" {
			return nil, fmt.Errorf("tools: 补丁里有缺少文件路径的指令")
		}
	}
	return changes, nil
}

// resolve 读取原文件并在内存里算出新内容，不写任何文件。
func (c *change) resolve(ctx context.Context, ws sandbox.Workspace) error {
	rel, err := cleanRel(c.path)
	if err != nil {
		return err
	}
	c.path = rel
	switch c.kind {
	case changeAdd:
		if _, err := ws.ReadFile(ctx, rel); err == nil {
			return fmt.Errorf("tools: 新建文件 %s 失败：文件已存在，请改用 Update File", rel)
		}
		c.newContent = c.content
		return nil
	case changeDelete:
		if _, err := ws.ReadFile(ctx, rel); err != nil {
			return fmt.Errorf("tools: 删除文件 %s 失败：%w", rel, err)
		}
		return nil
	}
	data, err := ws.ReadFile(ctx, rel)
	if err != nil {
		return fmt.Errorf("tools: 修改文件 %s 失败: %w", rel, err)
	}
	text := string(data)
	endsWithNewline := strings.HasSuffix(text, "\n")
	lines := splitLines(text)
	pos := 0
	for i, h := range c.hunks {
		idx, ok := findSeq(lines, h.oldLines, pos)
		if !ok {
			return fmt.Errorf("tools: 修改 %s 失败：第 %d 个修改块的上下文对不上，从 %q 这一行开始找不到", rel, i+1, firstLine(h.oldLines))
		}
		replaced := make([]string, 0, len(lines)-len(h.oldLines)+len(h.newLines))
		replaced = append(replaced, lines[:idx]...)
		replaced = append(replaced, h.newLines...)
		replaced = append(replaced, lines[idx+len(h.oldLines):]...)
		lines = replaced
		pos = idx + len(h.newLines)
	}
	if len(lines) == 0 {
		c.newContent = ""
		return nil
	}
	c.newContent = strings.Join(lines, "\n")
	if endsWithNewline {
		c.newContent += "\n"
	}
	return nil
}

// findSeq 在 lines 里从 from 开始查找 sub，找到返回起始下标。
// 先按原样匹配；匹配不到时忽略每行末尾的空白再匹配一次。
func findSeq(lines, sub []string, from int) (int, bool) {
	if len(sub) == 0 {
		if from > len(lines) {
			return 0, false
		}
		return from, true
	}
	for i := from; i+len(sub) <= len(lines); i++ {
		if equalSeq(lines[i:i+len(sub)], sub, false) {
			return i, true
		}
	}
	for i := from; i+len(sub) <= len(lines); i++ {
		if equalSeq(lines[i:i+len(sub)], sub, true) {
			return i, true
		}
	}
	return 0, false
}

func equalSeq(a, b []string, trim bool) bool {
	for k := range b {
		x, y := a[k], b[k]
		if trim {
			x, y = strings.TrimRight(x, " \t"), strings.TrimRight(y, " \t")
		}
		if x != y {
			return false
		}
	}
	return true
}

func firstLine(lines []string) string {
	if len(lines) == 0 {
		return ""
	}
	return lines[0]
}

// apply 把算好的新内容写入文件。
func (c *change) apply(ctx context.Context, ws sandbox.Workspace) error {
	if c.kind == changeDelete {
		return ws.Delete(ctx, c.path)
	}
	return ws.WriteFile(ctx, c.path, []byte(c.newContent))
}

func summarize(changes []*change) string {
	var b strings.Builder
	for _, c := range changes {
		switch c.kind {
		case changeUpdate:
			fmt.Fprintf(&b, "已修改 %s（%d 处）\n", c.path, len(c.hunks))
		case changeAdd:
			fmt.Fprintf(&b, "已新建 %s\n", c.path)
		case changeDelete:
			fmt.Fprintf(&b, "已删除 %s\n", c.path)
		}
	}
	b.WriteString("补丁已应用。\n")
	return b.String()
}
