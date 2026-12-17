package loop

import (
	"strings"
	"testing"

	"github.com/sakura5215/codeyard/internal/harness/tools"
)

// 技能索引进系统提示词（渐进披露 Level 0）：名字和一句话说明，不给正文。
func TestAppendSkillsIndex(t *testing.T) {
	if got := appendSkillsIndex("基础提示词", nil); got != "基础提示词" {
		t.Fatalf("没有技能时不应改动提示词: %q", got)
	}
	skills := []tools.Skill{
		{Name: "fix-timeout", Description: "修复超时。"},
		{Name: "migrate-db", Description: "迁移数据库。"},
	}
	got := appendSkillsIndex("基础提示词", skills)
	if !strings.Contains(got, "基础提示词") {
		t.Fatalf("原有提示词应保留")
	}
	for _, sk := range skills {
		if !strings.Contains(got, sk.Name) || !strings.Contains(got, sk.Description) {
			t.Fatalf("索引里应有技能 %s 的名字和说明: %q", sk.Name, got)
		}
	}
	// 正文不进索引：那是 skill_read 按需读的。
	if strings.Contains(got, "何时使用") {
		t.Fatalf("索引不应包含技能正文")
	}
}
