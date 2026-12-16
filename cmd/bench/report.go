package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// taskResult 是一个评测任务的完整结果：怎么结束的、断言过没过、效率数据。
type taskResult struct {
	Name     string `json:"name"`
	Category string `json:"category"`

	// 运行结果
	RunStatus string `json:"run_status"` // completed / max_turns / timeout / quota_exhausted / error …
	Output    string `json:"output,omitempty"`
	Error     string `json:"error,omitempty"`

	// 断言
	VerifyPassed bool   `json:"verify_passed"`
	VerifyOutput string `json:"verify_output,omitempty"`

	// 效率数据（session.Analyze）
	Turns         int            `json:"turns"`
	PromptTokens  int            `json:"prompt_tokens"`
	CompletionTok int            `json:"completion_tokens"`
	CachedTokens  int            `json:"cached_tokens"`
	CachedRatio   float64        `json:"cached_ratio"`
	Compactions   int            `json:"compactions"`
	TokensSaved   int            `json:"tokens_saved"`
	ContextPeak   int            `json:"context_peak"`
	ContextWindow int            `json:"context_window"`
	ToolCalls     map[string]int `json:"tool_calls,omitempty"`
	ElapsedMS     int64          `json:"elapsed_ms"`
	AgentTurns    map[string]int `json:"agent_turns,omitempty"`
}

// runReport 是一次跑批的全部结果。
type runReport struct {
	Label        string       `json:"label"`
	Stamp        string       `json:"stamp"`
	Mode         string       `json:"mode"`
	Model        string       `json:"model"`
	Sandbox      string       `json:"sandbox"`
	LLMURL       string       `json:"llm_url"`
	NoCompaction bool         `json:"no_compaction"`
	SubAgents    bool         `json:"subagents"`
	StartedAt    time.Time    `json:"started_at"`
	DurationMS   int64        `json:"duration_ms"`
	Tasks        []taskResult `json:"tasks"`
}

func (r runReport) passed() int {
	n := 0
	for _, t := range r.Tasks {
		if t.VerifyPassed {
			n++
		}
	}
	return n
}

// renderMarkdown 把报告排成 Markdown 文本（人看的），JSON 是机器看的。
func (r runReport) renderMarkdown() string {
	var b strings.Builder
	passed, total := r.passed(), len(r.Tasks)
	fmt.Fprintf(&b, "# CodeYard 评测报告：%s\n\n", r.Label)
	fmt.Fprintf(&b, "- 时间：%s；模式 %s；模型 %s；沙箱 %s\n", r.StartedAt.Format("2006-01-02 15:04"), r.Mode, r.Model, r.Sandbox)
	fmt.Fprintf(&b, "- 压缩：%s；子智能体：%s\n", onOff(!r.NoCompaction), onOff(r.SubAgents))
	rate := 0.0
	if total > 0 {
		rate = float64(passed) / float64(total) * 100
	}
	fmt.Fprintf(&b, "- 通过断言 %d/%d（%.1f%%）；总耗时 %s\n\n", passed, total, rate, time.Duration(r.DurationMS)*time.Millisecond)

	// 分类别汇总
	cats := map[string][]taskResult{}
	var order []string
	for _, t := range r.Tasks {
		if _, ok := cats[t.Category]; !ok {
			order = append(order, t.Category)
		}
		cats[t.Category] = append(cats[t.Category], t)
	}
	sort.Strings(order)
	b.WriteString("## 分类别汇总\n\n| 分类 | 通过 | 总数 | 成功率 | 平均轮数 | 平均输入 token | 平均输出 token | 平均压缩次数 | 平均耗时 |\n|---|---|---|---|---|---|---|---|---|\n")
	for _, c := range order {
		ts := cats[c]
		var pass, turns, prompt, completion, compactions int
		var elapsed int64
		for _, t := range ts {
			if t.VerifyPassed {
				pass++
			}
			turns += t.Turns
			prompt += t.PromptTokens
			completion += t.CompletionTok
			compactions += t.Compactions
			elapsed += t.ElapsedMS
		}
		n := len(ts)
		fmt.Fprintf(&b, "| %s | %d | %d | %.0f%% | %.1f | %d | %d | %.1f | %s |\n",
			c, pass, n, float64(pass)/float64(n)*100, float64(turns)/float64(n),
			prompt/n, completion/n, float64(compactions)/float64(n),
			time.Duration(elapsed/int64(n))*time.Millisecond)
	}

	// 任务明细
	b.WriteString("\n## 任务明细\n\n“断言”列是 ✓/✗（verify.sh 的退出码）；“结束”是主循环的结束方式。\n\n")
	b.WriteString("| 任务 | 分类 | 结束 | 断言 | 轮数 | 输入 | 输出 | 缓存命中 | 压缩 | 省 token | 峰值 | 耗时 |\n|---|---|---|---|---|---|---|---|---|---|---|---|\n")
	for _, t := range r.Tasks {
		mark := "✗"
		if t.VerifyPassed {
			mark = "✓"
		}
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %d | %d | %d | %.0f%% | %d | %d | %d | %s |\n",
			t.Name, t.Category, t.RunStatus, mark, t.Turns, t.PromptTokens, t.CompletionTok,
			t.CachedRatio*100, t.Compactions, t.TokensSaved, t.ContextPeak,
			time.Duration(t.ElapsedMS)*time.Millisecond)
	}

	// 未通过任务的原因
	var failed []taskResult
	for _, t := range r.Tasks {
		if !t.VerifyPassed {
			failed = append(failed, t)
		}
	}
	if len(failed) > 0 {
		b.WriteString("\n## 未通过任务的说明\n\n")
		for _, t := range failed {
			fmt.Fprintf(&b, "### %s（%s，结束方式 %s）\n\n", t.Name, t.Category, t.RunStatus)
			if t.Error != "" {
				fmt.Fprintf(&b, "- 运行错误：%s\n", t.Error)
			}
			if t.VerifyOutput != "" {
				fmt.Fprintf(&b, "- 断言输出（截尾）：\n\n```\n%s\n```\n", t.VerifyOutput)
			}
			b.WriteString("\n")
		}
	}
	return b.String()
}

func onOff(v bool) string {
	if v {
		return "开"
	}
	return "关"
}

// writeReport 把 JSON 与 Markdown 各写一份，路径在 outDir 下。
func (r runReport) write(outDir string) (jsonPath, mdPath string, err error) {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return "", "", err
	}
	raw, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return "", "", err
	}
	jsonPath = fmt.Sprintf("%s%c%s.json", outDir, os.PathSeparator, r.Label)
	if err := os.WriteFile(jsonPath, raw, 0o644); err != nil {
		return "", "", err
	}
	mdPath = fmt.Sprintf("%s%c%s.md", outDir, os.PathSeparator, r.Label)
	if err := os.WriteFile(mdPath, []byte(r.renderMarkdown()), 0o644); err != nil {
		return "", "", err
	}
	return filepath.ToSlash(jsonPath), filepath.ToSlash(mdPath), nil
}

// compareReports 把两份报告并排成对比表：A 是基线，B 是新跑批。
func compareReports(a, b runReport) string {
	var bd strings.Builder
	pa, pb := a.passed(), b.passed()
	fmt.Fprintf(&bd, "# 对比：%s → %s\n\n", a.Label, b.Label)
	fmt.Fprintf(&bd, "- A：%s（模型 %s，压缩 %s，子智能体 %s），通过 %d/%d\n", a.Label, a.Model, onOff(!a.NoCompaction), onOff(a.SubAgents), pa, len(a.Tasks))
	fmt.Fprintf(&bd, "- B：%s（模型 %s，压缩 %s，子智能体 %s），通过 %d/%d\n\n", b.Label, b.Model, onOff(!b.NoCompaction), onOff(b.SubAgents), pb, len(b.Tasks))
	bd.WriteString("| 任务 | 分类 | A 断言 | B 断言 | A 轮数 | B 轮数 | A 输入 | B 输入 | 输入变化 | A 耗时 | B 耗时 |\n|---|---|---|---|---|---|---|---|---|---|---|\n")
	am := map[string]taskResult{}
	for _, t := range a.Tasks {
		am[t.Name] = t
	}
	var aOnly, bOnly []string
	for _, t := range b.Tasks {
		base, ok := am[t.Name]
		if !ok {
			bOnly = append(bOnly, t.Name)
			fmt.Fprintf(&bd, "| %s | %s | — | %s | — | %d | — | %d | — | — | %s |\n",
				t.Name, t.Category, mark(t.VerifyPassed), t.Turns, t.PromptTokens,
				time.Duration(t.ElapsedMS)*time.Millisecond)
			continue
		}
		delete(am, t.Name)
		delta := ""
		if base.PromptTokens > 0 && t.PromptTokens > 0 {
			d := float64(t.PromptTokens-base.PromptTokens) / float64(base.PromptTokens) * 100
			delta = fmt.Sprintf("%+.0f%%", d)
		}
		fmt.Fprintf(&bd, "| %s | %s | %s | %s | %d | %d | %d | %d | %s | %s | %s |\n",
			t.Name, t.Category, mark(base.VerifyPassed), mark(t.VerifyPassed),
			base.Turns, t.Turns, base.PromptTokens, t.PromptTokens, delta,
			time.Duration(base.ElapsedMS)*time.Millisecond, time.Duration(t.ElapsedMS)*time.Millisecond)
	}
	for name := range am {
		aOnly = append(aOnly, name)
	}
	sort.Strings(aOnly)
	sort.Strings(bOnly)
	if len(aOnly) > 0 {
		fmt.Fprintf(&bd, "\n只在 A 里的任务：%s\n", strings.Join(aOnly, "、"))
	}
	if len(bOnly) > 0 {
		fmt.Fprintf(&bd, "\n只在 B 里的任务：%s\n", strings.Join(bOnly, "、"))
	}
	return bd.String()
}

func mark(ok bool) string {
	if ok {
		return "✓"
	}
	return "✗"
}
