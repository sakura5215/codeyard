package session

import (
	"fmt"
	"time"

	"github.com/sakura5215/codeyard/internal/llm"
)

// Report 是从一个任务的会话日志统计出来的用量与效率数据。
//
// 它回答三个问题：这个任务一共花了多少 token；上下文每轮有多大、压缩省了多少；
// 哪些工具往上下文里塞的东西最多。
type Report struct {
	// Turns 是模型回复的次数（不含生成摘要的请求）。
	Turns int
	// Total 是全部用量，包括压缩对话时生成摘要的用量。
	Total llm.Usage
	// CompactionUsage 是生成摘要用掉的用量，已经包含在 Total 里。
	CompactionUsage llm.Usage
	// Context 是每一轮实际发给模型的上下文大小，下标是轮数减一。
	Context []int
	// ContextWindow 是运行时假定的上下文窗口大小。
	ContextWindow int
	// ContextPeak 是 Context 里的最大值。
	ContextPeak int
	// CachedRatio 是命中提示词缓存的输入 token 占全部输入 token 的比例。
	CachedRatio float64
	// Compactions 是压缩次数。
	Compactions int
	// TruncatedReplies 是因为达到输出长度上限而被截断的回复次数。它偏多说明模型一次输出的内容太长。
	TruncatedReplies int
	// PromptTokensSaved 是估算值：如果不压缩，各轮的上下文会比实际大多少，全部轮次加起来。
	PromptTokensSaved int
	// ToolCalls 是每个工具被调用的次数。
	ToolCalls map[string]int
	// ToolTokens 是每个工具的结果送进上下文时估算占用的 token 数，按工具累加。
	ToolTokens map[string]int
	// Elapsed 是从第一条记录到最后一条记录经过的时间。
	Elapsed time.Duration
	// Agents 是每个子智能体各自的轮数和用量，按子智能体的名字汇总。Total 包含它们。
	Agents map[string]AgentUsage
}

// AgentUsage 是一个子智能体的轮数和用量。
type AgentUsage struct {
	Turns int
	Usage llm.Usage
}

// Analyze 统计一个任务的用量与效率。
func Analyze(entries []Entry) (Report, error) {
	var rep Report
	rep.ToolCalls = map[string]int{}
	rep.ToolTokens = map[string]int{}
	rep.Agents = map[string]AgentUsage{}
	names := map[string]string{}
	// saved 是到当前这一轮为止，压缩让主智能体的上下文缩小了多少 token。子智能体的对话是独立的，不算在内。
	var saved int
	for _, e := range entries {
		if e.Kind == KindAgentStart {
			var p AgentStartPayload
			if err := decode(e, &p); err != nil {
				return rep, err
			}
			names[p.ID] = p.Name
		}
		agent := names[e.Agent]
		if d := e.At.Sub(entries[0].At); d > rep.Elapsed {
			rep.Elapsed = d
		}
		switch e.Kind {
		case KindStart:
			var p StartPayload
			if err := decode(e, &p); err != nil {
				return rep, err
			}
			rep.ContextWindow = p.ContextWindow
		case KindAssistantMessage:
			var p AssistantMessagePayload
			if err := decode(e, &p); err != nil {
				return rep, err
			}
			if p.ContextWindow > 0 {
				rep.ContextWindow = p.ContextWindow
			}
			rep.Turns++
			if p.Truncated {
				rep.TruncatedReplies++
			}
			if p.Usage == nil {
				continue
			}
			u := *p.Usage
			rep.Total.Add(u)
			if e.Agent != "" {
				// 子智能体的对话是独立的：它的上下文大小不进主智能体的每轮上下文，只汇总用量。
				a := rep.Agents[agent]
				a.Turns++
				a.Usage.Add(u)
				rep.Agents[agent] = a
				continue
			}
			rep.Context = append(rep.Context, u.PromptTokens)
			if u.PromptTokens > rep.ContextPeak {
				rep.ContextPeak = u.PromptTokens
			}
			rep.PromptTokensSaved += saved
		case KindToolResult:
			var p ToolResultPayload
			if err := decode(e, &p); err != nil {
				return rep, err
			}
			rep.ToolCalls[p.Name]++
			rep.ToolTokens[p.Name] += p.Tokens
		case KindCompaction:
			var p CompactionPayload
			if err := decode(e, &p); err != nil {
				return rep, err
			}
			rep.Compactions++
			rep.CompactionUsage.Add(p.Cost)
			rep.Total.Add(p.Cost)
			if e.Agent != "" {
				a := rep.Agents[agent]
				a.Usage.Add(p.Cost)
				rep.Agents[agent] = a
				continue
			}
			if p.BeforeTokens > p.AfterTokens {
				saved += p.BeforeTokens - p.AfterTokens
			}
		}
	}
	in := rep.Total.PromptTokens
	if in > 0 {
		rep.CachedRatio = float64(rep.Total.CachedTokens) / float64(in)
	}
	return rep, nil
}

// String 输出一行一行的统计结果。
func (r Report) String() string {
	s := fmt.Sprintf("轮数 %d，上下文窗口 %d，耗时 %s\n", r.Turns, r.ContextWindow, r.Elapsed.Round(time.Second))
	s += fmt.Sprintf("输入 %d（缓存命中 %.1f%%），输出 %d", r.Total.PromptTokens, r.CachedRatio*100, r.Total.CompletionTokens)
	if r.Total.ReasoningTokens > 0 {
		s += fmt.Sprintf("，其中推理 %d", r.Total.ReasoningTokens)
	}
	if r.Compactions > 0 {
		s += fmt.Sprintf("\n压缩 %d 次，摘要本身花费输入 %d、输出 %d，估算省下输入 %d",
			r.Compactions, r.CompactionUsage.PromptTokens, r.CompactionUsage.CompletionTokens, r.PromptTokensSaved)
	}
	s += fmt.Sprintf("\n每轮上下文大小 %v，峰值 %d", r.Context, r.ContextPeak)
	if r.TruncatedReplies > 0 {
		s += fmt.Sprintf("\n回复被截断 %d 次", r.TruncatedReplies)
	}
	if len(r.Agents) > 0 {
		s += "\n子智能体（各自单独计）："
		for name, a := range r.Agents {
			s += fmt.Sprintf("\n  %s：回复 %d 次，输入 %d，输出 %d", name, a.Turns, a.Usage.PromptTokens, a.Usage.CompletionTokens)
		}
	}
	if len(r.ToolCalls) > 0 {
		s += "\n工具调用次数与送入上下文的 token（估算）："
		for name, n := range r.ToolCalls {
			s += fmt.Sprintf("\n  %s：调用 %d 次，约 %d token", name, n, r.ToolTokens[name])
		}
	}
	return s
}
