// Package history 管理模型看到的对话内容，并在内容接近上限时压缩。
//
// 压缩的做法：把较早的对话换成一段摘要，最近的消息原样保留。
// 系统提示词和工具列表不在这里，它们由主循环在每次请求时固定提供。
package history

import (
	"context"
	"fmt"
	"strings"
	"unicode"

	"github.com/sakura5215/codeyard/internal/llm"
)

// Config 是上下文管理的参数，单位都是 token。
type Config struct {
	// CompactThreshold 是触发压缩的大小：上一轮结束后对话超过这个数就压缩。
	CompactThreshold int
	// KeepTokens 是压缩时尽量原样保留的最近对话的大小。
	KeepTokens int
}

// DefaultConfig 按模型的上下文窗口给出一组默认参数。
//
// 窗口的一半用来触发压缩：留出的余量要容纳最长的一次工具输出和模型的一轮回复。
func DefaultConfig(contextWindow int) Config {
	return Config{CompactThreshold: contextWindow / 2, KeepTokens: contextWindow / 8}
}

// Manager 保存一个任务的对话内容。
type Manager struct {
	cfg Config
	// messages 是模型下一次请求要看到的对话。
	messages []llm.Message
	// observedTokens 是最近一次请求的实际大小，由服务端返回的用量给出。
	observedTokens int
	// observedLen 是拿到 observedTokens 时对话的消息条数。
	observedLen int
	// observedValid 表示 observedTokens 是否可用。
	observedValid bool
}

// New 创建一个空的对话管理器。
func New(cfg Config) *Manager {
	return &Manager{cfg: cfg}
}

// Replace 用给定的消息替换全部对话，恢复任务和压缩之后使用。
func (m *Manager) Replace(msgs []llm.Message) {
	m.messages = append([]llm.Message(nil), msgs...)
	m.observedValid = false
}

// Append 在对话末尾追加消息。
func (m *Manager) Append(msgs ...llm.Message) {
	m.messages = append(m.messages, msgs...)
}

// Messages 返回当前对话的副本。
func (m *Manager) Messages() []llm.Message {
	return append([]llm.Message(nil), m.messages...)
}

// Len 返回当前对话的消息条数。
func (m *Manager) Len() int { return len(m.messages) }

// ObserveUsage 记录服务端返回的最近一次请求用量，它给出对话的准确大小。
func (m *Manager) ObserveUsage(u llm.Usage) {
	m.observedTokens = u.PromptTokens + u.CompletionTokens
	m.observedLen = len(m.messages)
	m.observedValid = true
}

// Tokens 返回当前对话的估算大小。
//
// 刚拿到服务端返回的用量时以它为准，再按估算补上之后新增的消息；
// 否则完全按估算。
func (m *Manager) Tokens() int {
	if !m.observedValid {
		return EstimateTokens(m.messages)
	}
	if m.observedLen > len(m.messages) {
		return EstimateTokens(m.messages)
	}
	return m.observedTokens + EstimateTokens(m.messages[m.observedLen:])
}

// ShouldCompact 判断下一轮请求之前是否需要压缩。
func (m *Manager) ShouldCompact() bool {
	if m.cfg.CompactThreshold <= 0 {
		return false
	}
	return m.Tokens() > m.cfg.CompactThreshold
}

// Threshold 返回触发压缩的大小。
func (m *Manager) Threshold() int { return m.cfg.CompactThreshold }

// Split 把对话分成要压缩的较早部分和原样保留的最近部分。
//
// 切点选在一条完整消息的边界上：不会把一次工具调用和它的结果切开。
// 找不到合适的切点，或者较早部分为空时，ok 为 false。
func (m *Manager) Split() (older, recent []llm.Message, ok bool) {
	total := len(m.messages)
	if total < 2 {
		return nil, nil, false
	}
	keep := m.cfg.KeepTokens
	if keep <= 0 {
		keep = 2000
	}
	// 从末尾往前数，一直数到保留量够了为止。
	cut := total
	size := 0
	for cut > 0 && size < keep {
		cut--
		size += EstimateTokens(m.messages[cut : cut+1])
	}
	// 把切点往后挪到最近的完整消息边界。
	for cut < total && !m.isBoundary(cut) {
		cut++
	}
	if cut >= total || cut == 0 {
		return nil, nil, false
	}
	return m.messages[:cut], m.messages[cut:], true
}

// SplitTail 把对话分成两部分：除最后一组之外的全部，和最后一组。
//
// 最后一组是一条用户消息，或者一条助手消息连同它的全部工具结果。
// 它用在这样的情况：对话放不进模型的上下文窗口，需要压缩之后重试，但对话总共也没有多少内容，
// 按保留量找不到切点。这时能做的只有把前面的全部换成摘要，只留最后一组。
// 没有可压缩的前面部分时 ok 为 false。
func (m *Manager) SplitTail() (older, recent []llm.Message, ok bool) {
	total := len(m.messages)
	start := total - 1
	// 末尾是工具结果时，往前找到发起这些调用的助手消息。
	for start > 0 && m.messages[start].Role == llm.RoleTool {
		start--
	}
	if start <= 0 {
		return nil, nil, false
	}
	return m.messages[:start], m.messages[start:], true
}

// isBoundary 判断第 i 条消息能否作为保留部分的起点。
//
// 一组"助手消息加它的工具结果"必须整体保留或整体压缩，所以切点只能落在
// 用户消息或助手消息上，不能落在工具结果上。
func (m *Manager) isBoundary(i int) bool {
	if i == 0 {
		return true
	}
	if m.messages[i-1].Role == llm.RoleTool && m.messages[i].Role == llm.RoleTool {
		return false
	}
	switch m.messages[i].Role {
	case llm.RoleUser, llm.RoleAssistant:
		return true
	default:
		return false
	}
}

// EstimateTokens 估算一组消息的 token 数。
//
// 没有分词器时的近似算法：ASCII 字符约 4 个算 1 个 token，其他文字按 1 个字算 1 个 token，
// 每条消息另加少量固定开销。
func EstimateTokens(msgs []llm.Message) int {
	total := 0
	for _, msg := range msgs {
		total += 4 + estimateText(msg.Content)
		for _, c := range msg.ToolCalls {
			total += 4 + estimateText(c.Name) + estimateText(string(c.Args))
		}
	}
	return total
}

func estimateText(s string) int {
	ascii, other := 0, 0
	for _, r := range s {
		if r < unicode.MaxASCII {
			ascii++
		} else {
			other++
		}
	}
	return (ascii+3)/4 + other
}

// Compact 让模型把较早的对话写成摘要。
func Compact(ctx context.Context, p llm.Provider, model string, older []llm.Message) (string, llm.Usage, error) {
	req := &llm.Request{
		Model:       model,
		System:      summarizeSystemPrompt,
		Messages:    []llm.Message{{Role: llm.RoleUser, Content: renderTranscript(older)}},
		Temperature: 0,
	}
	stream, err := p.ChatStream(ctx, req)
	if err != nil {
		return "", llm.Usage{}, fmt.Errorf("history: 请求摘要: %w", err)
	}
	var text strings.Builder
	var usage llm.Usage
	for ev := range stream {
		switch ev.Type {
		case llm.StreamText:
			text.WriteString(ev.Text)
		case llm.StreamUsage:
			if ev.Usage != nil {
				usage = *ev.Usage
			}
		case llm.StreamError:
			return "", usage, fmt.Errorf("history: 生成摘要: %w", ev.Err)
		}
	}
	summary := strings.TrimSpace(text.String())
	if summary == "" {
		return "", usage, fmt.Errorf("history: 摘要为空")
	}
	return summary, usage, nil
}

const summarizeSystemPrompt = `你在压缩一个编码任务的历史对话。你会看到此前的对话记录，请把它写成一段摘要，供模型在后续工作中参考。
摘要必须保留对继续工作有用的信息，按下面的结构写：
1. 任务目标：用户要求做什么。
2. 已完成的修改：改了哪些文件、每处改动的要点。
3. 关键发现：读过的文件、运行过的命令及其结果、遇到过的报错和解决办法。
4. 尚未完成的事项和下一步计划。
只写事实，不要推测。文件路径、命令、报错信息要原样保留。`

// renderTranscript 把对话记录渲染成文本，过长的内容截断。
func renderTranscript(msgs []llm.Message) string {
	var b strings.Builder
	b.WriteString("以下是此前的对话记录：\n\n")
	for i, msg := range msgs {
		switch msg.Role {
		case llm.RoleUser:
			fmt.Fprintf(&b, "[第 %d 条 · 用户]\n%s\n\n", i+1, clip(msg.Content, 3000))
		case llm.RoleAssistant:
			fmt.Fprintf(&b, "[第 %d 条 · 模型]\n", i+1)
			if msg.Content != "" {
				b.WriteString(clip(msg.Content, 3000) + "\n")
			}
			for _, c := range msg.ToolCalls {
				fmt.Fprintf(&b, "（调用工具 %s，参数 %s）\n", c.Name, clip(string(c.Args), 600))
			}
			b.WriteString("\n")
		case llm.RoleTool:
			fmt.Fprintf(&b, "[第 %d 条 · 工具结果]\n%s\n\n", i+1, clip(msg.Content, 1500))
		}
	}
	b.WriteString("请按要求的结构写出摘要。")
	return b.String()
}

// clip 把文本截断到最多 n 个字符（按字符数计，不会截坏多字节字符）。
func clip(s string, n int) string {
	runes := []rune(s)
	if len(runes) <= n {
		return s
	}
	return string(runes[:n]) + fmt.Sprintf("\n…（省略 %d 个字符）", len(runes)-n)
}

// BriefSummary 在模型生成摘要失败时使用：只列出被省略的消息数量和最后一条模型回复。
func BriefSummary(older []llm.Message) string {
	last := ""
	for i := len(older) - 1; i >= 0; i-- {
		if older[i].Role == llm.RoleAssistant && older[i].Content != "" {
			last = older[i].Content
			break
		}
	}
	if last == "" {
		return fmt.Sprintf("（此前的 %d 条消息因超出长度被省略，且没有可用的摘要。）", len(older))
	}
	return fmt.Sprintf("（此前的 %d 条消息因超出长度被省略，没有生成摘要。以下是其中最后一条模型回复：）\n%s", len(older), clip(last, 2000))
}
