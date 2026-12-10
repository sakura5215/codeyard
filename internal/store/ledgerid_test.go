package store

import "testing"

func TestUsageEventIDDistinguishesAgents(t *testing.T) {
	// 主智能体的标识和没有子智能体时一样。
	if got, want := UsageEventID("t1", UsageModel, 3), "t1:m:3"; got != want {
		t.Errorf("主智能体: 得到 %s，期望 %s", got, want)
	}
	// 子智能体的轮数和主智能体各自从 1 数起：标识里带上子智能体，两条用量才不会撞在一起。
	main := UsageEventID("t1", UsageModel, 1)
	agent := UsageEventID("t1", UsageModel, 1, "a1")
	if main == agent || agent != "t1:m:a1:1" {
		t.Errorf("主智能体 %s 与子智能体 %s 的标识应不同", main, agent)
	}
	if got := UsageEventID("t1", UsageCompaction, 2, "a2"); got != "t1:c:a2:2" {
		t.Errorf("得到 %s", got)
	}
	// 传了空的子智能体标识，等同主智能体。
	if UsageEventID("t1", UsageModel, 1, "") != main {
		t.Error("空的子智能体标识应等同主智能体")
	}
}
