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
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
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
		promptChars := 0
		// 用户在任务开始之后又说的话：第一条用户消息之后的用户消息，系统说明（以方括号开头）不算。
		// 真实的模型会根据这些话调整工作；假模型不调整做法，只在最终回答里复述它们，
		// 用来验证任务运行期间发的消息确实到了模型手里。
		var later []string
		users := 0
		for _, m := range req.Messages {
			if m.Role == "tool" {
				toolResults++
			}
			if m.Role == "user" {
				users++
				if users > 1 && !strings.HasPrefix(m.Content, "[") {
					later = append(later, m.Content)
				}
			}
			promptChars += len(m.Content)
		}
		text, calls := script(toolResults, later)
		n := served.Add(1)
		log.Printf("第 %d 个请求：模型=%s 消息=%d 工具结果=%d 用户后续的话=%d → %s", n, req.Model, len(req.Messages), toolResults, len(later), describe(text, calls))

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
		for i, c := range calls {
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
			// 文字分两段发出，模拟逐字返回。
			half := len(text) / 2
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
		send(chunk{Choices: []chunkChoice{{Index: 0, Delta: delta{}, FinishReason: "stop"}}, Usage: &usage{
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
	addr := fmt.Sprintf("127.0.0.1:%d", *port)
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
