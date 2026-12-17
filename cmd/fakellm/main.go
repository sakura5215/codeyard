// 命令 fakellm 是一个假的推理服务，实现 OpenAI 兼容的流式接口，用来在没有真实模型时联调整条链路。
//
// 它不调用任何模型，而是按对话进展决定下一步：
//
//	对话里还没有工具结果 → 要求创建 hello.py
//	已有 1 条工具结果     → 要求执行 cat hello.py 核对内容
//	已有 2 条以上         → 给出最终回答，任务结束
//
// 用法：go run ./cmd/fakellm -port 8001
// 可选 -fail-times N：前 N 个请求返回 500，用来验证重试。
//
// 按请求里的模型名区分几种表现（提交任务时在批次的 model 字段里指定）：
//
//	fake-coder           正常表现，见上面的脚本
//	fake-coder-truncate  第一次回复被截断：工具调用只写到一半就结束了（结束原因是 length）
//	fake-coder-overflow  第二次请求被拒绝：对话放不进模型的上下文窗口（返回 400）
//	fake-coder-agents    主智能体派出两个子智能体，各写一个文件，等它们做完后给出最终回答；
//	                    子智能体自己按"在 a.txt 里写入 A"这样的任务写文件
//
// 生成摘要的请求（系统提示词以"你在压缩"开头）返回一段固定的摘要文字，不调用工具。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"regexp"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

type request struct {
	Model    string `json:"model"`
	Messages []struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	} `json:"messages"`
}

// 一次工具调用在流式接口里分三个片段到达：编号、名称、参数。
type toolCallDelta struct {
	Index    int    `json:"index"`
	ID       string `json:"id,omitempty"`
	Function struct {
		Name      string `json:"name,omitempty"`
		Arguments string `json:"arguments,omitempty"`
	} `json:"function"`
}

type delta struct {
	Content   string          `json:"content,omitempty"`
	ToolCalls []toolCallDelta `json:"tool_calls,omitempty"`
}

type chunk struct {
	Choices []chunkChoice `json:"choices"`
	Usage   *usage        `json:"usage,omitempty"`
}

type chunkChoice struct {
	Index        int    `json:"index"`
	Delta        delta  `json:"delta"`
	FinishReason string `json:"finish_reason,omitempty"`
}

type usage struct {
	PromptTokens            int                `json:"prompt_tokens"`
	CompletionTokens        int                `json:"completion_tokens"`
	TotalTokens             int                `json:"total_tokens"`
	PromptTokensDetails     *promptDetails     `json:"prompt_tokens_details"`
	CompletionTokensDetails *completionDetails `json:"completion_tokens_details"`
}

type promptDetails struct {
	CachedTokens int `json:"cached_tokens"`
}

type completionDetails struct {
	ReasoningTokens int `json:"reasoning_tokens"`
}

func main() {
	port := flag.Int("port", 8001, "监听端口")
	// 默认只接受本机的连接；部署在集群里时设为 0.0.0.0，让别的程序也能访问它。
	host := flag.String("host", "127.0.0.1", "监听地址")
	failTimes := flag.Int("fail-times", 0, "前几个请求返回 500，用来验证重试")
	slow := flag.Duration("slow", 0, "每次响应前 artificially 等待的时间")
	flag.Parse()
	var served atomic.Int64
	var failed atomic.Int64

	http.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		var req request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		if int(failed.Load()) < *failTimes {
			failed.Add(1)
			log.Printf("第 %d 个请求：故意返回 500", served.Load()+1)
			w.WriteHeader(500)
			fmt.Fprint(w, `{"error":{"message":"mock failure","type":"server_error"}}`)
			return
		}
		toolResults := 0
		// skipped 是"没有执行"的工具结果：模型的回复被截断时，主循环给它要求的每个调用回一条说明。
		skipped := 0
		promptChars := 0
		// summarizing 表示这是生成摘要的请求。compacted 表示对话里已经有摘要：之前压缩过。
		summarizing, compacted := false, false
		// 用户在任务开始之后又说的话：第一条用户消息之后的用户消息，系统说明（以方括号开头）不算。
		// 真实的模型会根据这些话调整工作；假模型不调整做法，只在最终回答里复述它们，
		// 用来验证任务运行期间发的消息确实到了模型手里。
		var later []string
		users := 0
		distilling, skillIndexed := false, false
		for _, m := range req.Messages {
			if m.Role == "system" && strings.HasPrefix(m.Content, "你在压缩") {
				summarizing = true
			}
			// RSI 技能提炼的反思请求：回一条技能草稿 JSON，供任务成功后的沉淀链走完全程。
			if m.Role == "system" && strings.Contains(m.Content, "复盘助手") {
				distilling = true
			}
			// 任务请求带技能索引（RSI 复用链注入）时：第一轮读技能正文，读完给出最终回答。
			if m.Role == "system" && strings.Contains(m.Content, "可复用技能") {
				skillIndexed = true
			}
			if m.Role == "user" && strings.HasPrefix(m.Content, "[以下是此前对话的摘要") {
				compacted = true
			}
			if m.Role == "tool" {
				if strings.HasPrefix(m.Content, "这次调用没有执行") {
					skipped++
				} else {
					toolResults++
				}
			}
			if m.Role == "user" {
				users++
				if users > 1 && !strings.HasPrefix(m.Content, "[") {
					later = append(later, m.Content)
				}
			}
			promptChars += len(m.Content)
		}
		var text string
		var calls []call
		truncated, refused := false, false
		switch {
		case distilling:
			text = `{"skill": true, "name": "fake-hello-check", "description": "创建并核对文件的通用做法。", "tags": "创建,核对,文件", "body": "## 何时使用\n需要创建文件并核对内容时。\n## 步骤\n先写文件，再用对应命令核对。\n## 陷阱\n写完不核对等于没做完。\n## 验证\n命令输出与要求一致。"}`
		case summarizing:
			text = "用户要求创建 hello.py 并核对内容；已经完成的步骤见上面。"
		case req.Model == "fake-coder-overflow" && toolResults == 1 && !compacted:
			// 对话已经有一条执行过的工具结果、还没有压缩过：拒绝这一次请求。
			refused = true
		case req.Model == "fake-coder-agents":
			text, calls = agentScript(req, toolResults)
		case skillIndexed:
			// 复用链：第一轮读技能正文，之后照技能的验证方式给出最终回答。
			if toolResults == 0 {
				text, calls = "先读技能正文。", []call{{ID: "call_skill", Name: "skill_read", Args: `{"name":"fake-hello-check"}`}}
			} else {
				text = "按技能的步骤完成：创建文件并核对了内容。"
			}
		default:
			text, calls = script(toolResults, later)
			if req.Model == "fake-coder-truncate" && toolResults == 0 && skipped == 0 && !compacted {
				// 这个任务的第一条回复：工具调用写到一半就结束。
				truncated = true
			}
		}
		if refused {
			n := served.Add(1)
			log.Printf("第 %d 个请求：模型=%s 消息=%d 工具结果=%d → 拒绝：对话超出了上下文窗口", n, req.Model, len(req.Messages), toolResults)
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, `{"error":{"message":"This model's maximum context length is 2048 tokens. However, you requested 3000 tokens (3000 in the messages, 0 in the completion).","type":"BadRequestError","code":400}}`)
			return
		}
		n := served.Add(1)
		log.Printf("第 %d 个请求：模型=%s 消息=%d 工具结果=%d 没有执行=%d 用户后续的话=%d → %s", n, req.Model, len(req.Messages), toolResults, skipped, len(later), describe(text, calls))
		if truncated {
			log.Printf("第 %d 个请求：这一条回复被截断", n)
		}

		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		send := func(c chunk) {
			raw, _ := json.Marshal(c)
			fmt.Fprintf(w, "data: %s\n\n", raw)
			if flusher != nil {
				flusher.Flush()
			}
		}
		pause := func() {
			if *slow > 0 {
				time.Sleep(*slow)
			}
		}
		if truncated {
			// 工具调用只发出编号、名称和半截参数，然后以 length 结束：参数不是合法的 JSON。
			pause()
			var head toolCallDelta
			head.ID = "call_write"
			head.Function.Name = "write_file"
			send(chunk{Choices: []chunkChoice{{Index: 0, Delta: delta{ToolCalls: []toolCallDelta{head}}}}})
			pause()
			var cut toolCallDelta
			cut.Function.Arguments = `{"path":"hello.py","conte`
			send(chunk{Choices: []chunkChoice{{Index: 0, Delta: delta{ToolCalls: []toolCallDelta{cut}}}}})
			calls = []call{{ID: "call_write", Name: "write_file", Args: cut.Function.Arguments}}
		}
		for i, c := range calls {
			if truncated {
				break
			}
			pause()
			var first toolCallDelta
			first.Index = i
			first.ID = c.ID
			first.Function.Name = c.Name
			send(chunk{Choices: []chunkChoice{{Index: 0, Delta: delta{ToolCalls: []toolCallDelta{first}}}}})
			pause()
			var second toolCallDelta
			second.Index = i
			second.Function.Arguments = c.Args
			send(chunk{Choices: []chunkChoice{{Index: 0, Delta: delta{ToolCalls: []toolCallDelta{second}}}}})
		}
		if text != "" {
			// 文字分两段发出，模拟逐字返回。按字符而不是按字节切，中间的汉字不会被切成两半。
			half := len(text) / 2
			for half > 0 && !utf8.RuneStart(text[half]) {
				half--
			}
			pause()
			send(chunk{Choices: []chunkChoice{{Index: 0, Delta: delta{Content: text[:half]}}}})
			pause()
			send(chunk{Choices: []chunkChoice{{Index: 0, Delta: delta{Content: text[half:]}}}})
		}
		completion := len(text)
		for _, c := range calls {
			completion += len(c.Args) + len(c.Name)
		}
		pause()
		reason := "stop"
		if truncated {
			reason = "length"
		}
		send(chunk{Choices: []chunkChoice{{Index: 0, Delta: delta{}, FinishReason: reason}}, Usage: &usage{
			PromptTokens: promptChars/4 + 120, CompletionTokens: completion, TotalTokens: promptChars/4 + 120 + completion,
			PromptTokensDetails: &promptDetails{CachedTokens: 64}, CompletionTokensDetails: &completionDetails{ReasoningTokens: 0},
		}})
		fmt.Fprint(w, "data: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	})
	http.HandleFunc("/v1/models", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"object":"list","data":[{"id":"fake-coder","object":"model"}]}`)
	})
	addr := fmt.Sprintf("%s:%d", *host, *port)
	log.Printf("假推理服务已启动：http://%s/v1", addr)
	log.Fatal(http.ListenAndServe(addr, nil))
}

type call struct {
	ID   string
	Name string
	Args string
}

// script 按已有的工具结果数量决定这一轮怎么回复。用户在任务开始之后说的话在最终回答里复述。
func script(toolResults int, later []string) (string, []call) {
	switch {
	case toolResults == 0:
		return "我先创建 hello.py。", []call{{ID: "call_write", Name: "write_file",
			Args: `{"path":"hello.py","content":"print('hello from codeyard')\n"}`}}
	case toolResults == 1:
		return "再执行一下确认内容。", []call{{ID: "call_run", Name: "run_command", Args: `{"command":"cat hello.py"}`}}
	}
	if len(later) == 0 {
		return "任务完成：已创建 hello.py，并确认它的内容是 print('hello from codeyard')。", nil
	}
	return fmt.Sprintf("任务完成：已创建 hello.py，并确认它的内容是 print('hello from codeyard')。任务进行期间你另外说了：%s。",
		strings.Join(later, "；")), nil
}

// agentScript 是 fake-coder-agents 的脚本。同一个假服务同时扮演主智能体和它的子智能体，靠对话的第一条用户消息区分：
// 子智能体的对话以主智能体交给它的任务开头，主智能体的对话以用户的要求开头。（第一条消息是系统提示词，所以要找第一条用户消息。）
func agentScript(req request, toolResults int) (string, []call) {
	first := ""
	for _, m := range req.Messages {
		if m.Role == "user" {
			first = m.Content
			break
		}
	}
	if strings.HasPrefix(first, "[主智能体交给你的任务]") {
		// 子智能体：任务说明是"在 a.txt 里写入 A"。
		file, text := "a.txt", "A"
		if m := regexp.MustCompile(`在 (\S+) 里写入 ([^，。]+)`).FindStringSubmatch(first); m != nil {
			file, text = m[1], m[2]
		}
		switch toolResults {
		case 0:
			return "我先写文件。", []call{{ID: "call_write", Name: "write_file", Args: fmt.Sprintf(`{"path":%q,"content":%q}`, file, text)}}
		case 1:
			return "再读一遍确认内容。", []call{{ID: "call_read", Name: "read_file", Args: fmt.Sprintf(`{"path":%q}`, file)}}
		}
		return fmt.Sprintf("已在 %s 里写入 %s，并确认了内容。", file, text), nil
	}
	switch toolResults {
	case 0:
		return "我把两个文件分给两个子智能体同时写。", []call{
			{ID: "call_spawn_1", Name: "spawn_agent", Args: `{"task":"在 a.txt 里写入 A，然后读一遍确认内容。","name":"写甲"}`},
			{ID: "call_spawn_2", Name: "spawn_agent", Args: `{"task":"在 b.txt 里写入 B，然后读一遍确认内容。"}`},
		}
	case 2:
		return "等它们做完。", []call{{ID: "call_wait", Name: "wait_agent", Args: `{}`}}
	}
	return "任务完成：两个子智能体分别写好了 a.txt（内容 A）和 b.txt（内容 B）。", nil
}

func describe(text string, calls []call) string {
	if len(calls) == 0 {
		return fmt.Sprintf("最终回答（%d 字）", len([]rune(text)))
	}
	names := make([]string, 0, len(calls))
	for _, c := range calls {
		names = append(names, c.Name)
	}
	return "调用工具 " + strings.Join(names, ", ")
}
