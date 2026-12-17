package tools

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

// skill_read 按名字读技能正文（渐进披露 Level 1）；读到的记一次使用回调。
func TestSkillRead(t *testing.T) {
	var used []string
	sr := &SkillRead{
		Skills: []Skill{
			{Name: "fix-timeout", Description: "修复超时。", Body: "## 何时使用\n超时。"},
			{Name: "migrate-db", Description: "迁移库。", Body: "## 何时使用\n迁移。"},
		},
		OnUsed: func(name string) { used = append(used, name) },
	}
	res, err := sr.Run(context.Background(), nil, Call{Args: json.RawMessage(`{"name":"fix-timeout"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(res.Output, "超时") {
		t.Fatalf("应读到技能正文: %q", res.Output)
	}
	if len(used) != 1 || used[0] != "fix-timeout" {
		t.Fatalf("应回调一次使用记录: %+v", used)
	}
	// 名字带空格也应命中。
	res, err = sr.Run(context.Background(), nil, Call{Args: json.RawMessage(`{"name":" migrate-db "}`)})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(res.Output, "迁移") {
		t.Fatalf("去空格后应命中: %q", res.Output)
	}
	// 不存在的名字给出可用列表，不是错误。
	res, _ = sr.Run(context.Background(), nil, Call{Args: json.RawMessage(`{"name":"nope"}`)})
	if !strings.Contains(res.Output, "fix-timeout") || !strings.Contains(res.Output, "migrate-db") {
		t.Fatalf("未命中时应列出可用技能: %q", res.Output)
	}
	if len(used) != 2 {
		t.Fatalf("两次合法命中应各记一次: %+v", used)
	}
	// 参数不是合法 JSON 时报错。
	if _, err := sr.Run(context.Background(), nil, Call{Args: json.RawMessage(`not json`)}); err == nil {
		t.Fatalf("非法参数应报错")
	}
}
