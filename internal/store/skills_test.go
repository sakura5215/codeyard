package store

import (
	"context"
	"testing"
)

// 这一组测试技能库（RSI 记忆+技能层）：创建、检索、状态机、使用留痕、租户隔离。
// 需要真实的 MySQL（见 testStore），否则跳过。

func TestSkillsLifecycle(t *testing.T) {
	st := testStore(t)
	cleanTables(t, st)
	ctx := context.Background()
	tenant := newTenant(t, st, ctx, "skills-租户-甲", 1000)

	// 创建草稿。
	in := SkillInput{Name: "fix-timeout", Description: "修复超时的做法。", Body: "## 何时使用\n出现超时。", Tags: "超时"}
	sk, err := st.CreateSkill(ctx, SkillInput{TenantID: tenant.ID, Name: "fix-timeout", Description: in.Description, Body: in.Body, Tags: in.Tags})
	if err != nil {
		t.Fatal(err)
	}
	if sk.Status != SkillCandidate {
		t.Fatalf("新技能应是 candidate，实际 %s", sk.Status)
	}
	// 重名被拒。
	if _, err := st.CreateSkill(ctx, SkillInput{TenantID: tenant.ID, Name: "fix-timeout", Description: in.Description, Body: in.Body, Tags: in.Tags}); err == nil {
		t.Fatalf("重名技能应被拒绝")
	}

	// candidate 不被检索：晋升门之前不进模型上下文。
	hits, err := st.SearchSkills(ctx, tenant.ID, "超时怎么修", 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 0 {
		t.Fatalf("candidate 不应被检索到: %+v", hits)
	}

	// 晋升为 active 后可检索。
	if err := st.SetSkillStatus(ctx, tenant.ID, sk.ID, SkillActive); err != nil {
		t.Fatal(err)
	}
	hits, err = st.SearchSkills(ctx, tenant.ID, "超时怎么修", 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].ID != sk.ID {
		t.Fatalf("active 技能应被检索到: %+v", hits)
	}

	// 状态机：active 不能直接变 rejected（只能归档）。
	if err := st.SetSkillStatus(ctx, tenant.ID, sk.ID, SkillRejected); err == nil {
		t.Fatalf("active → rejected 应被拒绝")
	}
	// 归档后不再被检索；重新启用后恢复。
	if err := st.SetSkillStatus(ctx, tenant.ID, sk.ID, SkillArchived); err != nil {
		t.Fatal(err)
	}
	hits, _ = st.SearchSkills(ctx, tenant.ID, "超时怎么修", 3)
	if len(hits) != 0 {
		t.Fatalf("归档后不应被检索到: %+v", hits)
	}
	if err := st.SetSkillStatus(ctx, tenant.ID, sk.ID, SkillActive); err != nil {
		t.Fatal(err)
	}

	// 使用留痕与计数。
	if err := st.RecordSkillUse(ctx, tenant.ID, sk.ID, "task-1"); err != nil {
		t.Fatal(err)
	}
	fresh, err := st.GetSkill(ctx, tenant.ID, sk.ID)
	if err != nil {
		t.Fatal(err)
	}
	if fresh.UseCount != 1 || fresh.LastUsedAt == nil {
		t.Fatalf("使用后计数与时间应更新: %+v", fresh)
	}

	// 租户隔离：乙租户看不见甲的技能，也晋升不了它。
	other := newTenant(t, st, ctx, "skills-租户-乙", 1000)
	hits, err = st.SearchSkills(ctx, other.ID, "超时怎么修", 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 0 {
		t.Fatalf("技能不应跨租户泄漏: %+v", hits)
	}
	if err := st.SetSkillStatus(ctx, other.ID, sk.ID, SkillActive); err == nil {
		t.Fatalf("不应能操作别的租户的技能")
	}
}
