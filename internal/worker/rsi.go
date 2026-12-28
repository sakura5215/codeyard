package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/sakura5215/codeyard/internal/events"
	"github.com/sakura5215/codeyard/internal/harness/policy"
	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/harness/tools"
	"github.com/sakura5215/codeyard/internal/llm"
	"github.com/sakura5215/codeyard/internal/store"
)

// rsiInfo 是写进任务结果的提炼情况。提炼是附加动作：
// 失败不影响任务的成功状态，原因记在这里（同交付的语义）。
type rsiInfo struct {
	// Status：distilled（已产出草稿入库）、skipped（没有值得提炼的）、rejected（没过规则门）、failed（反思调用出错）。
	Status string `json:"status"`
	// Skill 是技能名（distilled 时给出）。
	Skill string `json:"skill,omitempty"`
	// Error 是失败或被拒原因。
	Error string `json:"error,omitempty"`
}

// skillMaxNameLen / skillMaxDescLen 是规则门对名字和一句话说明的长度上限，与表结构一致。
const (
	skillMaxNameLen = 64
	skillMaxDescLen = 128
)

// skillNamePattern 限定技能名只能用小写字母、数字和连字符：技能名会被注入系统提示词和
// skill_read 的参数，收窄字符集等于收窄注入面。
var skillNamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)

// distillSystemPrompt 是反思调用的系统提示词。提炼者与执行者分离：
// 它看不到主循环的上下文，只拿到执行轨迹的文本，独立判断有没有值得沉淀的做法。
const distillSystemPrompt = `你是一名工程师的复盘助手。你面前是一次已经成功的编码任务的完整执行记录。
你的工作是从中提炼一条"技能"：这类任务应该怎么做的可复用经验，供以后的相似任务直接参考。

规则：
1. 只有当这次任务的解法对同类任务有复用价值时才提炼；简单的任务（比如只是改一行、跑一个命令）没有可提炼的，
   这时输出 {"skill": false}。
2. 技能写"怎么做"，不写"这次发生了什么"。不要出现具体的文件名、日期、报错原文；把它们归纳成一般化的步骤和陷阱。
3. 正文用中文 Markdown，固定四段：## 何时使用、## 步骤、## 陷阱、## 验证。
4. 只输出一个 JSON 对象，不要输出其他任何内容。字段：
   {"skill": true, "name": "小写字母数字连字符", "description": "一句话说明这类任务该怎么做，60字以内",
    "tags": "逗号分隔的关键词", "body": "四段结构的正文"}
   或者 {"skill": false}`

// distillSkill 在任务成功后做一次反思提炼：把执行轨迹交给一个独立的模型调用，
// 产出技能草稿（candidate），过规则门后入库。全平台动作，模型没有参与。
//
// 提炼失败（模型没答好、没过规则门）不影响任务的成功状态：产出记进任务结果与 run_distilled 事件。
func (w *Worker) distillSkill(ctx context.Context, task store.Task, entries []session.Entry, sink *taskSink) *rsiInfo {
	out := &rsiInfo{}
	// 按需复盘的第一道门：零信号任务直接跳过，连反思调用都省。
	// 整个任务没有一次工具调用（纯问答式"成功"）就没有可提炼的做法——没动手就没经验，
	// 纯代码判定，零成本。更细的门（前置判重、首次成功、租户预算）见待改进清单。
	if !hasToolActivity(entries) {
		out.Status, out.Error = "skipped", "零信号任务：轨迹没有工具调用，不反思"
		return out
	}
	// 反思输入：指令 + 执行轨迹摘要 + 最终说明。轨迹做了截断：中间轮的工具输出只留开头，
	// 头尾两轮保留得多——先做了什么、最后怎么收尾对提炼最有价值。
	var b strings.Builder
	fmt.Fprintf(&b, "任务指令：%s\n\n执行记录：\n", task.Instruction)
	b.WriteString(traceSummary(entries))
	fmt.Fprintf(&b, "\n\n任务的最终说明：\n%s", lastOutput(entries))
	input := b.String()

	stream, err := w.provider(task.Model).ChatStream(ctx, &llm.Request{
		Model: task.Model, System: distillSystemPrompt,
		Messages: []llm.Message{{Role: llm.RoleUser, Content: input}},
	})
	if err != nil {
		out.Status, out.Error = "failed", err.Error()
		return out
	}
	text, err := readAll(stream)
	if err != nil {
		out.Status, out.Error = "failed", err.Error()
		return out
	}
	w.log.InfoContext(ctx, "技能提炼反思完成", "task", task.ID, "chars", len(text))

	draft, ok := parseSkillDraft(text)
	if !ok {
		out.Status, out.Error = "skipped", "反思认为没有值得提炼的经验"
		return out
	}
	if reason := draft.gate(); reason != "" {
		out.Status, out.Error = "rejected", reason
		return out
	}
	// 凭据不进技能库：轨迹里可能混进 token，一律擦掉。
	if _, err := w.st.CreateSkill(ctx, store.SkillInput{
		TenantID: task.TenantID, Name: draft.Name, Description: draft.Description,
		Body: w.scrubSecrets(draft.Body), Tags: w.scrubSecrets(draft.Tags), ProvenanceTaskID: task.ID,
	}); err != nil {
		out.Status, out.Error = "rejected", err.Error()
		return out
	}
	out.Status, out.Skill = "distilled", draft.Name
	return out
}

// hasToolActivity 判断轨迹里是否发生过工具调用，以有工具结果为准——被审批拒绝的也算动过手。
func hasToolActivity(entries []session.Entry) bool {
	for _, e := range entries {
		if e.Kind == session.KindToolResult {
			return true
		}
	}
	return false
}

// readAll 收完一次流式回复的文字。
func readAll(stream <-chan llm.StreamEvent) (string, error) {
	var b strings.Builder
	for ev := range stream {
		switch ev.Type {
		case llm.StreamText:
			b.WriteString(ev.Text)
		case llm.StreamError:
			return b.String(), ev.Err
		}
	}
	return b.String(), nil
}

// scrubSecrets 把 worker 掌握的凭据从文本里擦掉：技能库会被注入以后的模型上下文，
// 任何形态的 token 都不能落进去。
func (w *Worker) scrubSecrets(s string) string {
	out := s
	if w.cfg.GitToken != "" {
		out = strings.ReplaceAll(out, w.cfg.GitToken, "***")
	}
	return out
}

// skillDraft 是反思调用产出的技能草稿。
type skillDraft struct {
	Skill       bool   `json:"skill"`
	Name        string `json:"name"`
	Description string `json:"description"`
	Tags        string `json:"tags"`
	Body        string `json:"body"`
}

// gate 是规则门：格式、长度、字符集。不在这里做"内容好不好"的判断——那由晋升门的人审环节做。
func (d skillDraft) gate() string {
	name := strings.TrimSpace(d.Name)
	if !skillNamePattern.MatchString(name) {
		return "技能名只能用小写字母、数字和连字符"
	}
	desc := strings.TrimSpace(d.Description)
	if desc == "" || len([]rune(desc)) > skillMaxDescLen {
		return fmt.Sprintf("一句话说明为空或超过 %d 字", skillMaxDescLen)
	}
	body := strings.TrimSpace(d.Body)
	if body == "" || !strings.Contains(body, "##") {
		return "正文为空或没有分节"
	}
	for _, need := range []string{"何时使用", "步骤", "陷阱", "验证"} {
		if !strings.Contains(body, need) {
			return "正文缺少段落：" + need
		}
	}
	return ""
}

// parseSkillDraft 从模型的回复里解析技能草稿。模型偶尔会在 JSON 前后加话，取第一个 JSON 对象。
// skill=false 或解析不出都算"没有值得提炼的"，不算错误。
func parseSkillDraft(text string) (skillDraft, bool) {
	var draft skillDraft
	start := strings.Index(text, "{")
	end := strings.LastIndex(text, "}")
	if start < 0 || end <= start {
		return draft, false
	}
	if err := json.Unmarshal([]byte(text[start:end+1]), &draft); err != nil || !draft.Skill {
		return draft, false
	}
	draft.Name = strings.TrimSpace(draft.Name)
	draft.Description = strings.TrimSpace(draft.Description)
	draft.Tags = strings.TrimSpace(draft.Tags)
	draft.Body = strings.TrimSpace(draft.Body)
	return draft, true
}

// traceSummary 把会话日志文本化成反思输入。只保留模型的文字、工具调用的名字与结果摘要、
// 压缩摘要，跳过 start/notice 等过程记录。总长度超预算时，中间轮的工具结果被截得更短。
func traceSummary(entries []session.Entry) string {
	const budget = 24000
	var b strings.Builder
	for _, e := range entries {
		switch e.Kind {
		case session.KindUserMessage:
			var p session.UserMessagePayload
			if json.Unmarshal(e.Payload, &p) == nil {
				fmt.Fprintf(&b, "[用户] %s\n", p.Content)
			}
		case session.KindAssistantMessage:
			var p session.AssistantMessagePayload
			if json.Unmarshal(e.Payload, &p) == nil {
				if p.Message.Content != "" {
					fmt.Fprintf(&b, "[模型] %s\n", p.Message.Content)
				}
				for _, c := range p.Message.ToolCalls {
					fmt.Fprintf(&b, "[调用工具] %s %s\n", c.Name, clip(string(c.Args), 160))
				}
			}
		case session.KindToolResult:
			var p session.ToolResultPayload
			if json.Unmarshal(e.Payload, &p) == nil {
				switch {
				case p.Err != "":
					fmt.Fprintf(&b, "[工具结果:%s] 出错 %s\n", p.Name, clip(p.Err, 200))
				case p.Denied:
					fmt.Fprintf(&b, "[工具结果:%s] 被审批拒绝\n", p.Name)
				default:
					fmt.Fprintf(&b, "[工具结果:%s] %s\n", p.Name, clip(p.Output, 240))
				}
			}
		case session.KindCompaction:
			var p session.CompactionPayload
			if json.Unmarshal(e.Payload, &p) == nil {
				fmt.Fprintf(&b, "[上下文被压缩，此前摘要] %s\n", clip(p.Summary, 800))
			}
		}
		if b.Len() > budget {
			return b.String()[:budget] + "\n（执行记录过长，已截断）"
		}
	}
	return b.String()
}

// lastOutput 取会话日志里模型的最后一次有文字的回复。
func lastOutput(entries []session.Entry) string {
	for i := len(entries) - 1; i >= 0; i-- {
		if entries[i].Kind != session.KindAssistantMessage {
			continue
		}
		var p session.AssistantMessagePayload
		if json.Unmarshal(entries[i].Payload, &p) == nil && strings.TrimSpace(p.Message.Content) != "" {
			return p.Message.Content
		}
	}
	return "（没有留下最终说明）"
}

// clip 截断一段文本。
func clip(s string, n int) string {
	r := []rune(strings.TrimSpace(s))
	if len(r) <= n {
		return string(r)
	}
	return string(r[:n]) + "…"
}

// emitDistilled 发技能提炼结果的事件。它在结束事件之后，调用方拿到结果时事件可能还没有走完，
// 与交付事件的做法一致。
func (w *Worker) emitDistilled(ctx context.Context, sink *taskSink, taskID string, info *rsiInfo) {
	if sink == nil || info == nil {
		return
	}
	ev, err := events.New(taskID, 0, events.TypeRunDistilled, time.Now(), events.RunDistilledPayload{
		Status: info.Status, Skill: info.Skill, Error: info.Error,
	})
	if err != nil {
		return
	}
	_ = sink.Emit(ctx, ev)
}

// injectSkills 在装配 harness 前做两件事：把与任务指令相关的 active 技能检索出来
// （渐进披露 Level 0：索引进系统提示词），并登记 skill_read 工具供模型按需读正文（Level 1）。
// 每条被读过的技能记一次使用留痕，晋升门与后续评测裁决靠它归因。
func (w *Worker) injectSkills(ctx context.Context, reg *tools.Registry, task store.Task) []tools.Skill {
	skills, err := w.st.SearchSkills(ctx, task.TenantID, task.Instruction, 3)
	if err != nil {
		w.log.WarnContext(ctx, "技能检索失败，本次任务不注入技能", "task", task.ID, "err", err)
		return nil
	}
	if len(skills) == 0 {
		return nil
	}
	injected := make([]tools.Skill, 0, len(skills))
	byName := map[string]store.ID{}
	for _, sk := range skills {
		injected = append(injected, tools.Skill{Name: sk.Name, Description: sk.Description, Body: sk.Body})
		byName[sk.Name] = sk.ID
	}
	if err := reg.Register(&tools.SkillRead{
		Skills: injected,
		OnUsed: func(name string) {
			if id, ok := byName[name]; ok {
				if err := w.st.RecordSkillUse(context.Background(), task.TenantID, id, task.ID); err != nil {
					w.log.WarnContext(ctx, "技能使用留痕失败", "task", task.ID, "skill", name, "err", err)
				}
			}
		},
	}, tools.RegisterOptions{ReadOnly: true, Risk: policy.RiskSafe, Toolsets: []string{tools.ToolsetCoder}}); err != nil {
		w.log.WarnContext(ctx, "登记 skill_read 失败，本次任务不注入技能", "task", task.ID, "err", err)
		return nil
	}
	return injected
}
