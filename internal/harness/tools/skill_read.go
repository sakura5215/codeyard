package tools

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/sakura5215/codeyard/internal/harness/sandbox"
)

// Skill 是注入一次运行的可复用技能（RSI 记忆+技能层）。
// 渐进披露：系统提示词里只有索引（名字+一句话说明），正文（做法、陷阱、验证）经 skill_read 按需读取，
// 不相关的技能不占上下文。
type Skill struct {
	Name        string
	Description string
	Body        string
}

// SkillRead 按名字读取一条技能的正文。它不接触工作区，数据在装配时注入。
// OnUsed 在成功读到一条技能时回调一次（可为空），worker 用它记录 skill_usage 留痕。
type SkillRead struct {
	Skills []Skill
	OnUsed func(name string)
}

// skillArgs 是 skill_read 的参数。
type skillArgs struct {
	Name string `json:"name"`
}

// Spec 实现 Tool。
func (t *SkillRead) Spec() Spec {
	const desc = `按名字读取一条可复用技能的完整内容。
系统提示词的"可复用技能"一节列出了每条技能的名字和一句话说明；判断某条技能和当前任务相关时，
用这个工具读它的完整做法（步骤、陷阱、验证方法），照着做。名字必须与索引里的完全一致。`
	params := `{"type":"object","properties":{"name":{"type":"string","description":"技能名，与索引里的完全一致"}},"required":["name"],"additionalProperties":false}`
	return Spec{Name: "skill_read", Description: desc, Parameters: json.RawMessage(params)}
}

// Run 实现 Tool。
func (t *SkillRead) Run(_ context.Context, _ sandbox.Workspace, call Call) (Result, error) {
	var args skillArgs
	if err := json.Unmarshal(call.Args, &args); err != nil {
		return Result{}, fmt.Errorf("tools: skill_read 参数不是合法 JSON")
	}
	name := strings.TrimSpace(args.Name)
	for _, sk := range t.Skills {
		if sk.Name == name {
			if t.OnUsed != nil {
				t.OnUsed(name)
			}
			return Result{Output: sk.Body}, nil
		}
	}
	names := make([]string, 0, len(t.Skills))
	for _, sk := range t.Skills {
		names = append(names, sk.Name)
	}
	return Result{Output: fmt.Sprintf("没有叫 %q 的技能。可用的技能：%s", name, strings.Join(names, "、"))}, nil
}
