package llm

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

// HTTPOptions 是 OpenAI 兼容接口的连接参数。
type HTTPOptions struct {
	// RequestTimeout 是单次请求从发出到流结束的最长时间，0 表示 10 分钟。
	RequestTimeout time.Duration
	// Headers 是附加到每个请求上的 HTTP 头。
	Headers map[string]string
	// Client 为 nil 时使用默认客户端。
	Client *http.Client
}

// openAIProvider 通过 OpenAI 兼容的 /chat/completions 接口访问推理服务。
//
// vLLM 和 SGLang 都实现了这套协议，因此一个适配器可以对接两个引擎。
type openAIProvider struct {
	name    string
	baseURL string
	apiKey  string
	opts    HTTPOptions
	client  *http.Client
}

// NewOpenAICompatible 创建一个 OpenAI 兼容接口的模型接入。
//
// baseURL 形如 http://localhost:8000/v1；apiKey 可以为空。
func NewOpenAICompatible(name, baseURL, apiKey string, opts HTTPOptions) Provider {
	if opts.RequestTimeout <= 0 {
		opts.RequestTimeout = 10 * time.Minute
	}
	client := opts.Client
	if client == nil {
		client = &http.Client{}
	}
	return &openAIProvider{name: name, baseURL: strings.TrimRight(baseURL, "/"), apiKey: apiKey, opts: opts, client: client}
}

func (p *openAIProvider) Name() string { return p.name }

func (p *openAIProvider) ChatStream(ctx context.Context, req *Request) (<-chan StreamEvent, error) {
	body, err := p.buildBody(req)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, p.opts.RequestTimeout)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, p.baseURL+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		cancel()
		return nil, fmt.Errorf("llm: 构造请求: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "text/event-stream")
	if p.apiKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+p.apiKey)
	}
	for k, v := range p.opts.Headers {
		httpReq.Header.Set(k, v)
	}

	resp, err := p.client.Do(httpReq)
	if err != nil {
		cancel()
		if errors.Is(err, context.Canceled) {
			return nil, ErrContextCanceled
		}
		return nil, fmt.Errorf("llm: 请求 %s: %w", p.name, err)
	}
	if resp.StatusCode/100 != 2 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		cancel()
		httpErr := &HTTPError{StatusCode: resp.StatusCode, Body: string(raw), RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After"))}
		if overflow := overflowError(httpErr, ""); overflow != nil {
			return nil, overflow
		}
		return nil, httpErr
	}

	ch := make(chan StreamEvent)
	go func() {
		defer close(ch)
		defer resp.Body.Close()
		defer cancel()
		p.readStream(resp.Body, ch)
	}()
	return ch, nil
}

// 以下是与 OpenAI 接口对应的 JSON 结构。

type wireRequest struct {
	Model         string          `json:"model"`
	Messages      []wireMessage   `json:"messages"`
	Tools         []wireTool      `json:"tools,omitempty"`
	Stream        bool            `json:"stream"`
	StreamOptions *wireStreamOpts `json:"stream_options,omitempty"`
	MaxTokens     int             `json:"max_tokens,omitempty"`
	Temperature   float64         `json:"temperature"`
}

type wireStreamOpts struct {
	IncludeUsage bool `json:"include_usage"`
}

type wireMessage struct {
	Role       string         `json:"role"`
	Content    string         `json:"content"`
	ToolCalls  []wireToolCall `json:"tool_calls,omitempty"`
	ToolCallID string         `json:"tool_call_id,omitempty"`
}

type wireToolCall struct {
	ID       string       `json:"id"`
	Type     string       `json:"type"`
	Function wireFunction `json:"function"`
}

type wireFunction struct {
	Name      string `json:"name,omitempty"`
	Arguments string `json:"arguments"`
}

type wireTool struct {
	Type     string       `json:"type"`
	Function wireToolSpec `json:"function"`
}

type wireToolSpec struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Parameters  json.RawMessage `json:"parameters"`
}

func (p *openAIProvider) buildBody(req *Request) ([]byte, error) {
	if req.Model == "" {
		return nil, fmt.Errorf("llm: 请求缺少模型名")
	}
	w := wireRequest{
		Model:         req.Model,
		Messages:      make([]wireMessage, 0, len(req.Messages)+1),
		Stream:        true,
		StreamOptions: &wireStreamOpts{IncludeUsage: true},
		MaxTokens:     req.MaxTokens,
		Temperature:   req.Temperature,
	}
	if req.System != "" {
		w.Messages = append(w.Messages, wireMessage{Role: string(RoleSystem), Content: req.System})
	}
	for i, m := range req.Messages {
		wm := wireMessage{Role: string(m.Role), Content: m.Content, ToolCallID: m.ToolCallID}
		for _, tc := range m.ToolCalls {
			args := tc.Args
			if len(args) == 0 {
				args = json.RawMessage("{}")
			}
			wm.ToolCalls = append(wm.ToolCalls, wireToolCall{
				ID:       tc.ID,
				Type:     "function",
				Function: wireFunction{Name: tc.Name, Arguments: string(args)},
			})
		}
		if m.Role == RoleAssistant && m.Content == "" && len(m.ToolCalls) == 0 {
			return nil, fmt.Errorf("llm: 第 %d 条助手消息既没有内容也没有工具调用", i)
		}
		w.Messages = append(w.Messages, wm)
	}
	for _, t := range req.Tools {
		params := t.Parameters
		if len(params) == 0 {
			params = json.RawMessage(`{"type":"object","properties":{}}`)
		}
		w.Tools = append(w.Tools, wireTool{
			Type:     "function",
			Function: wireToolSpec{Name: t.Name, Description: t.Description, Parameters: params},
		})
	}
	return json.Marshal(w)
}

// 以下是流式返回的解析。

type wireChunk struct {
	Choices []wireChoice `json:"choices"`
	Usage   *wireUsage   `json:"usage"`
	Error   *wireError   `json:"error"`
}

type wireChoice struct {
	Index        int       `json:"index"`
	Delta        wireDelta `json:"delta"`
	FinishReason *string   `json:"finish_reason"`
}

type wireDelta struct {
	Content   string              `json:"content"`
	ToolCalls []wireToolCallDelta `json:"tool_calls"`
}

type wireToolCallDelta struct {
	Index    *int          `json:"index"`
	ID       string        `json:"id"`
	Function wireFuncDelta `json:"function"`
}

type wireFuncDelta struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

type wireUsage struct {
	PromptTokens            int                    `json:"prompt_tokens"`
	CompletionTokens        int                    `json:"completion_tokens"`
	PromptTokensDetails     *wirePromptDetails     `json:"prompt_tokens_details"`
	CompletionTokensDetails *wireCompletionDetails `json:"completion_tokens_details"`
}

type wirePromptDetails struct {
	CachedTokens int `json:"cached_tokens"`
}

type wireCompletionDetails struct {
	ReasoningTokens int `json:"reasoning_tokens"`
}

type wireError struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Code    any    `json:"code"`
}

func (p *openAIProvider) readStream(body io.Reader, ch chan<- StreamEvent) {
	reader := bufio.NewReaderSize(body, 64*1024)
	acc := newToolAccumulator()
	// reason 是服务端给出的结束原因，随结束事件一起发出。
	reason := ""
	finish := func() {
		calls := acc.take()
		for i := range calls {
			ch <- StreamEvent{Type: StreamToolCall, Tool: &calls[i]}
		}
	}
	done := func() {
		finish()
		ch <- StreamEvent{Type: StreamDone, Finish: reason}
	}
	for {
		line, err := reader.ReadString('\n')
		if trimmed := strings.TrimRight(line, "\r\n"); strings.HasPrefix(trimmed, "data:") {
			data := strings.TrimSpace(strings.TrimPrefix(trimmed, "data:"))
			if data == "[DONE]" {
				done()
				return
			}
			var chunk wireChunk
			if jerr := json.Unmarshal([]byte(data), &chunk); jerr != nil {
				ch <- StreamEvent{Type: StreamError, Err: fmt.Errorf("llm: 解析 %s 返回的片段: %w", p.name, jerr)}
				return
			}
			if chunk.Error != nil {
				err := fmt.Errorf("llm: %s 返回错误: %s", p.name, chunk.Error.Message)
				// 输入太长时，有的服务不返回状态码，而是在流里给出错误。
				if overflow := overflowError(err, fmt.Sprint(chunk.Error.Code)); overflow != nil {
					err = overflow
				}
				ch <- StreamEvent{Type: StreamError, Err: err}
				return
			}
			for _, choice := range chunk.Choices {
				if choice.Index != 0 {
					continue
				}
				if choice.Delta.Content != "" {
					ch <- StreamEvent{Type: StreamText, Text: choice.Delta.Content}
				}
				acc.add(choice.Delta.ToolCalls)
				if choice.FinishReason != nil && *choice.FinishReason != "" {
					reason = *choice.FinishReason
				}
			}
			if chunk.Usage != nil {
				u := Usage{PromptTokens: chunk.Usage.PromptTokens, CompletionTokens: chunk.Usage.CompletionTokens}
				if d := chunk.Usage.PromptTokensDetails; d != nil {
					u.CachedTokens = d.CachedTokens
				}
				if d := chunk.Usage.CompletionTokensDetails; d != nil {
					u.ReasoningTokens = d.ReasoningTokens
				}
				finish()
				ch <- StreamEvent{Type: StreamUsage, Usage: &u}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				done()
				return
			}
			ch <- StreamEvent{Type: StreamError, Err: fmt.Errorf("llm: 读取 %s 的返回流: %w", p.name, err)}
			return
		}
	}
}

// toolAccumulator 把分片到达的工具调用拼成完整调用。
//
// 流式接口里，一次工具调用的 ID、名称、参数分成多个片段陆续到达，
// take 会清空累积状态，所以流的结尾即使在多处触发 finish，同一个调用也只会发出一次。
type toolAccumulator struct {
	builders map[int]*toolCallBuilder
}

type toolCallBuilder struct {
	id   string
	name string
	args strings.Builder
}

func newToolAccumulator() *toolAccumulator {
	return &toolAccumulator{builders: map[int]*toolCallBuilder{}}
}

func (a *toolAccumulator) add(deltas []wireToolCallDelta) {
	for _, d := range deltas {
		idx := 0
		if d.Index != nil {
			idx = *d.Index
		}
		b := a.builders[idx]
		if b == nil {
			b = &toolCallBuilder{}
			a.builders[idx] = b
		}
		if d.ID != "" {
			b.id = d.ID
		}
		b.name += d.Function.Name
		b.args.WriteString(d.Function.Arguments)
	}
}

// take 返回按调用顺序排好的完整调用，并清空累积状态。
func (a *toolAccumulator) take() []ToolCall {
	if len(a.builders) == 0 {
		return nil
	}
	indexes := make([]int, 0, len(a.builders))
	for idx := range a.builders {
		indexes = append(indexes, idx)
	}
	sort.Ints(indexes)
	calls := make([]ToolCall, 0, len(indexes))
	for _, idx := range indexes {
		b := a.builders[idx]
		args := strings.TrimSpace(b.args.String())
		if args == "" {
			args = "{}"
		}
		calls = append(calls, ToolCall{ID: b.id, Name: b.name, Args: json.RawMessage(args)})
	}
	a.builders = map[int]*toolCallBuilder{}
	return calls
}

// parseRetryAfter 解析 Retry-After 响应头，支持秒数和 HTTP 日期两种写法。
func parseRetryAfter(v string) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	if secs, err := strconv.Atoi(v); err == nil {
		if secs < 0 {
			return 0
		}
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 0
}
