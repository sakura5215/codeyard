package loop

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"errors"
	"github.com/sakura5215/codeyard/internal/events"
	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/harness/tools"
	"github.com/sakura5215/codeyard/internal/llm"
	"github.com/sakura5215/codeyard/internal/llm/llmtest"
)

// router 是按对话区分脚本的假模型。主智能体和几个子智能体同时请求模型，
// 按"第几次请求"排队的假模型分不清谁是谁；这里按每条对话的第一条消息（任务说明）找脚本，
// 每条对话有自己的脚本。
type router struct {
	mu      sync.Mutex
	scripts map[string]*route
	// requests 按脚本的关键字记下各条对话收到的请求。
	requests map[string][]*llm.Request
	// before 在一条对话第 n 次请求之前调用（从 1 数起），用来让一条对话停在某一步等别的对话。
	before func(key string, n int, ctx context.Context)
}

type route struct {
	keyword string
	turns   []llmtest.Turn
	n       int
}

func newRouter() *router {
	return &router{scripts: map[string]*route{}, requests: map[string][]*llm.Request{}}
}

// add 登记一条对话的脚本。keyword 是这条对话的第一条消息里一定含有的文字。
func (r *router) add(keyword string, turns ...llmtest.Turn) *router {
	r.scripts[keyword] = &route{keyword: keyword, turns: turns}
	return r
}

// calls 返回某条对话被请求了几次。
func (r *router) calls(keyword string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.requests[keyword])
}

func (r *router) requestsFor(keyword string) []*llm.Request {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]*llm.Request(nil), r.requests[keyword]...)
}

func (r *router) ChatStream(ctx context.Context, req *llm.Request) (<-chan llm.StreamEvent, error) {
	r.mu.Lock()
	var found *route
	for _, rt := range r.scripts {
		if strings.Contains(req.Messages[0].Content, rt.keyword) && (found == nil || len(rt.keyword) > len(found.keyword)) {
			found = rt
		}
	}
	if found == nil {
		r.mu.Unlock()
		return nil, fmt.Errorf("router: 没有匹配的脚本: %q", req.Messages[0].Content)
	}
	found.n++
	n := found.n
	var turn llmtest.Turn
	if n <= len(found.turns) {
		turn = found.turns[n-1]
	}
	r.requests[found.keyword] = append(r.requests[found.keyword], req)
	r.mu.Unlock()

	if r.before != nil {
		r.before(found.keyword, n, ctx)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if turn.Err != nil {
		return nil, turn.Err
	}
	ch := make(chan llm.StreamEvent, 8)
	go func() {
		defer close(ch)
		for _, call := range turn.ToolCalls {
			c := call
			ch <- llm.StreamEvent{Type: llm.StreamToolCall, Tool: &c}
		}
		if turn.Text != "" {
			ch <- llm.StreamEvent{Type: llm.StreamText, Text: turn.Text}
		}
		prompt := 0
		for _, m := range req.Messages {
			prompt += len(m.Content)
		}
		ch <- llm.StreamEvent{Type: llm.StreamUsage, Usage: &llm.Usage{PromptTokens: prompt, CompletionTokens: len(turn.Text)}}
		finish := turn.Finish
		if finish == "" {
			finish = llm.FinishStop
			if len(turn.ToolCalls) > 0 {
				finish = llm.FinishToolCalls
			}
		}
		ch <- llm.StreamEvent{Type: llm.StreamDone, Finish: finish}
	}()
	return ch, nil
}

func (*router) Name() string { return "router" }

const (
	taskA = "调查甲模块"
	taskB = "调查乙模块"
)

func agentRegistry(t *testing.T) *tools.Registry {
	t.Helper()
	reg := tools.NewRegistry()
	if err := tools.RegisterBuiltin(reg); err != nil {
		t.Fatal(err)
	}
	if err := RegisterAgentTools(reg); err != nil {
		t.Fatal(err)
	}
	return reg
}

func newAgentHarness(t *testing.T, provider llm.Provider, cfg Config, sink events.Sink, allow bool) *Harness {
	t.Helper()
	return New(cfg, provider, agentRegistry(t), sink, Options{Logger: slog.New(slog.DiscardHandler), SubAgents: allow})
}

// toolResults 返回一次请求里最后一批工具结果（上一条助手消息之后的那一批），也就是这一轮工具调用的结果。
func toolResults(req *llm.Request) []llm.Message {
	var out []llm.Message
	for i := len(req.Messages) - 1; i >= 0; i-- {
		if req.Messages[i].Role != llm.RoleTool {
			break
		}
		out = append([]llm.Message{req.Messages[i]}, out...)
	}
	return out
}

func hasTool(defs []llm.ToolDef, name string) bool {
	for _, d := range defs {
		if d.Name == name {
			return true
		}
	}
	return false
}

func toolNames(defs []llm.ToolDef) string {
	names := make([]string, len(defs))
	for i, d := range defs {
		names[i] = d.Name
	}
	return strings.Join(names, ",")
}

// 常用的主智能体脚本：派出甲乙两个子智能体，等它们做完，写最终回答。
func rootScript() []llmtest.Turn {
	return []llmtest.Turn{
		{ToolCalls: []llm.ToolCall{llmtest.Call("s1", "spawn_agent", map[string]string{"task": taskA, "name": "甲"})}},
		{ToolCalls: []llm.ToolCall{llmtest.Call("s2", "spawn_agent", map[string]string{"task": taskB})}},
		{ToolCalls: []llm.ToolCall{llmtest.Call("w1", "wait_agent", map[string]any{})}},
		{Text: "两个模块都调查完了。"},
	}
}

func TestSpawnAndWaitRunsAgentsInParallel(t *testing.T) {
	ctx := context.Background()
	model := newRouter().
		add("notes.txt", rootScript()...).
		add(taskA,
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("a1", "write_file", map[string]string{"path": "a.txt", "content": "甲"})}},
			llmtest.Turn{Text: "甲模块结论"},
		).
		add(taskB, llmtest.Turn{Text: "乙模块结论"})
	// 甲写完文件之后停在第二次请求之前，直到乙已经请求过模型：证明两个子智能体确实在同时运行。
	bStarted := make(chan struct{})
	model.before = func(key string, n int, cctx context.Context) {
		if key == taskA && n == 2 {
			select {
			case <-bStarted:
			case <-cctx.Done():
			}
		}
		if key == taskB {
			close(bStarted)
		}
	}
	sink := &memSink{}
	h := newAgentHarness(t, model, Config{Model: "router"}, sink, true)
	sess := session.NewMemLog("task-1")
	defer sess.Close()
	ws := testWorkspace(t)

	res, err := h.Start(ctx, "task-1", sess, ws, startPayload)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if res.Status != StatusCompleted || res.Turns != 4 {
		t.Fatalf("运行结果不对: %+v", res)
	}

	// 主智能体第四次请求时，"等待"的结果里有甲乙两份报告。
	rootReqs := model.requestsFor("notes.txt")
	if len(rootReqs) != 4 {
		t.Fatalf("主智能体应被请求 4 次，实际 %d", len(rootReqs))
	}
	results := toolResults(rootReqs[3])
	if len(results) != 1 || !strings.Contains(results[0].Content, "甲模块结论") || !strings.Contains(results[0].Content, "乙模块结论") {
		t.Fatalf("等待的结果应包含两个子智能体的报告: %+v", results)
	}
	// 等待取走的结果不再重复加进主智能体的对话。
	for _, m := range rootReqs[3].Messages {
		if m.Role == llm.RoleAssistant && strings.Contains(m.Content, "交来的报告") {
			t.Fatalf("在等待里取到的结果不应再作为一条消息加进对话: %+v", m)
		}
	}
	// 派出时不起名字的子智能体有一个自动编号。
	if !strings.Contains(toolResults(rootReqs[2])[0].Content, "子智能体2") {
		t.Errorf("第二个子智能体应有自动编号: %+v", toolResults(rootReqs[2]))
	}

	// 子智能体看不到派出子智能体的工具，主智能体看得到；两边的系统提示词不同。
	aReqs := model.requestsFor(taskA)
	if len(aReqs) != 2 {
		t.Fatalf("甲应被请求 2 次，实际 %d", len(aReqs))
	}
	if hasTool(aReqs[0].Tools, "spawn_agent") || len(aReqs[0].Tools) != 5 {
		t.Errorf("子智能体不应看到派出子智能体的工具: %s", toolNames(aReqs[0].Tools))
	}
	if !hasTool(rootReqs[0].Tools, "spawn_agent") || !hasTool(rootReqs[0].Tools, "wait_agent") {
		t.Errorf("主智能体应看到派出子智能体的工具: %s", toolNames(rootReqs[0].Tools))
	}
	if strings.Contains(aReqs[0].System, "spawn_agent") || !strings.Contains(rootReqs[0].System, "## 子智能体") {
		t.Errorf("系统提示词不对：子智能体 %q，主智能体 %q", aReqs[0].System, rootReqs[0].System)
	}
	if !strings.Contains(aReqs[0].System, "子智能体") || strings.Contains(aReqs[0].System, "由你按任务来判断") {
		t.Errorf("子智能体的系统提示词应说明它的身份，不应包含主智能体的派出说明: %q", aReqs[0].System)
	}
	// 子智能体的第一条消息是主智能体交给它的任务，不是用户最初的要求。
	if !strings.Contains(aReqs[0].Messages[0].Content, taskA) || strings.Contains(aReqs[0].Messages[0].Content, startPayload.Instruction) {
		t.Errorf("子智能体应只看到自己的任务: %q", aReqs[0].Messages[0].Content)
	}
	if data, _ := ws.ReadFile(ctx, "a.txt"); string(data) != "甲" {
		t.Errorf("子智能体应在同一个工作区里写入文件: %q", data)
	}

	// 用量包含子智能体的：主智能体 4 次请求的输入之和小于结果里的输入。
	own := 0
	for _, r := range rootReqs {
		for _, m := range r.Messages {
			own += len(m.Content)
		}
	}
	if res.Usage.PromptTokens <= own {
		t.Errorf("任务的用量应包含子智能体的用量: 结果 %d，主智能体自己约 %d", res.Usage.PromptTokens, own)
	}

	// 事件：子智能体的事件标着来源，序号和主智能体的连续；有两份"子智能体结果"事件。
	sink.mu.Lock()
	defer sink.mu.Unlock()
	reports, tagged, other := 0, 0, 0
	// 几个智能体同时发事件：先编号的稍微晚到是正常的，但编号不能重复、不能缺。
	seqs := map[int]bool{}
	for _, ev := range sink.events {
		if seqs[ev.Seq] {
			t.Fatalf("事件序号重复: %d", ev.Seq)
		}
		seqs[ev.Seq] = true
		id, name := ev.AgentOf()
		if id != "" {
			tagged++
			if name == "" || (id != "a1" && id != "a2") {
				t.Errorf("子智能体事件的来源不对: %s %s", id, name)
			}
			// 结果事件之外，子智能体自己的事件（一轮开始、文字片段、工具调用、扣费）也要带来源。
			if ev.Type != events.TypeAgentReport {
				other++
			}
		}
		if ev.Type == events.TypeAgentReport {
			reports++
		}
	}
	if other == 0 || reports != 2 {
		t.Errorf("子智能体自己的事件应带来源（实际 %d 条），结果事件应有 2 条（实际 %d）", other, reports)
	}
	for i := 1; i <= len(sink.events); i++ {
		if !seqs[i] {
			t.Fatalf("事件序号不连续，缺 %d", i)
		}
	}

	// 日志：子智能体的记录带着标识；重放时主智能体的对话里没有子智能体的内容。
	entries, _ := sess.Entries()
	state, err := session.Replay(entries)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range state.Messages {
		if m.Role != llm.RoleTool && strings.Contains(m.Content, "甲模块结论") {
			t.Errorf("等待取到的结果不应作为一条消息进入主智能体的对话记录（它在工具结果里）: %q", m.Content)
		}
	}
	records, err := session.ReplayAgents(entries)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 2 || records[0].Tasks != 1 || records[0].Ends != 1 || !records[0].Reported[1] || records[0].Injected[1] {
		// 在等待里取到的结果记为已交付，但不是作为一条消息进入对话的。
		t.Errorf("子智能体的重放结果不对: %+v", records)
	}
	if records[0].Name != "甲" || records[1].Name != "子智能体2" {
		t.Errorf("子智能体的名字不对: %s %s", records[0].Name, records[1].Name)
	}
}

func TestReportArrivesBeforeNextRequestWithoutWaiting(t *testing.T) {
	ctx := context.Background()
	// 第二次运行里子智能体先做一步别的，主智能体在它做完这一步之前发的补充要求，应在它下一次请求前送到。
	model := newRouter().
		add("notes.txt",
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("s1", "spawn_agent", map[string]string{"task": taskA})}},
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("w1", "wait_agent", map[string]any{})}},
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("m1", "send_message", map[string]string{"agent": "a1", "message": "再看一下丙"})}},
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("m2", "send_message", map[string]string{"agent": "a1", "message": "顺便看丁"})}},
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("w2", "wait_agent", map[string]any{"timeout_seconds": 5})}},
			llmtest.Turn{Text: "完成。"},
		).
		add(taskA,
			llmtest.Turn{Text: "甲模块结论"},
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("a2", "list_dir", map[string]string{"path": "."})}},
			llmtest.Turn{Text: "丙丁模块结论"},
		)
	sink := &memSink{}
	h := newAgentHarness(t, model, Config{Model: "router"}, sink, true)
	sess := session.NewMemLog("task-1")
	defer sess.Close()

	res, err := h.Start(ctx, "task-1", sess, testWorkspace(t), startPayload)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if res.Status != StatusCompleted {
		t.Fatalf("运行结果不对: %+v", res)
	}
	reqs := model.requestsFor(taskA)
	if len(reqs) != 3 {
		t.Fatalf("子智能体应被请求 3 次（第一个任务 1 次，第二个任务 2 次），实际 %d", len(reqs))
	}
	// 第二次运行接着原来的对话：前面是第一次任务的对话，后面是主智能体交给它的新任务。
	second := reqs[1].Messages
	// 主智能体的补充要求可能在这次请求之前就到了（那样对话里还会多一条），所以只要求前面这几条存在。
	if len(second) < 3 || second[1].Role != llm.RoleAssistant || second[1].Content != "甲模块结论" || second[2].Role != llm.RoleUser ||
		!strings.Contains(second[2].Content, "再看一下丙") || !strings.Contains(second[2].Content, "新任务") {
		t.Errorf("子智能体的新任务应接着它原来的对话: %+v", second)
	}
	// 主智能体在它运行期间发的补充要求，在它的请求里出现，并标明是补充要求。
	joined := ""
	for _, m := range reqs[2].Messages {
		joined += m.Content
	}
	if !strings.Contains(joined, "顺便看丁") || !strings.Contains(joined, "补充要求") {
		t.Errorf("补充要求应交给子智能体: %+v", reqs[2].Messages)
	}
	// 第二次等待只拿到第二个任务的结果。
	w2 := toolResults(model.requestsFor("notes.txt")[5])
	if len(w2) != 1 || !strings.Contains(w2[0].Content, "丙丁模块结论") || strings.Contains(w2[0].Content, "甲模块结论") {
		t.Errorf("第二次等待应只返回新任务的结果: %+v", w2)
	}

	entries, _ := sess.Entries()
	records, _ := session.ReplayAgents(entries)
	if len(records) != 1 || records[0].Tasks != 2 || records[0].Ends != 2 {
		t.Errorf("子智能体应做过两个任务: %d 个记录，第一个做过 %d 个任务、结束 %d 次", len(records), records[0].Tasks, records[0].Ends)
	}
}

func TestCloseAgentAndLimits(t *testing.T) {
	ctx := context.Background()
	model := newRouter().
		add("notes.txt",
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("s1", "spawn_agent", map[string]string{"task": taskA})}},
			// 同时运行的上限是 1：第二个派不出去。
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("s2", "spawn_agent", map[string]string{"task": taskB})}},
			// 甲走错了方向，关掉它。
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("c1", "close_agent", map[string]string{"agent": "a1"})}},
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("w1", "wait_agent", map[string]any{"timeout_seconds": 1})}},
			// 再派一个：这次没有同时运行的了。
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("s3", "spawn_agent", map[string]string{"task": taskB})}},
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("w2", "wait_agent", map[string]any{"timeout_seconds": 5})}},
			llmtest.Turn{Text: "完成。"},
		).
		// 甲一直有事做（还没做完），直到被关闭：它之后的回答不会交给主智能体。
		add(taskA, manyTurns(50)...)
	sink := &memSink{}
	h := newAgentHarness(t, model, Config{Model: "router", MaxConcurrentAgents: 1}, sink, true)
	sess := session.NewMemLog("task-1")
	defer sess.Close()

	res, err := h.Start(ctx, "task-1", sess, testWorkspace(t), startPayload)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if res.Status != StatusCompleted {
		t.Fatalf("运行结果不对: %+v", res)
	}
	reqs := model.requestsFor("notes.txt")
	if r := toolResults(reqs[2]); !strings.Contains(r[0].Content, "上限") {
		t.Errorf("超过同时运行上限时应派出失败: %+v", r)
	}
	// 被关闭的子智能体不再交结果：没有可等的，等待直接说明这一点。
	w1 := toolResults(reqs[4])[0].Content
	if !strings.Contains(w1, "没有正在运行的子智能体") || strings.Contains(w1, "不会交回的结论") {
		t.Errorf("关闭的子智能体不应再交结果: %s", w1)
	}
	// 甲停住时被关闭：它之后的回答不再进入主智能体的对话。
	for _, r := range reqs {
		for _, m := range r.Messages {
			if m.Content == "结论" {
				t.Errorf("被关闭的子智能体的回答不应交给主智能体: %q", m.Content)
			}
		}
	}
	entries, _ := sess.Entries()
	records, _ := session.ReplayAgents(entries)
	if len(records) != 2 {
		t.Fatalf("应有两个子智能体的记录: %+v", records)
	}
	if !records[0].Reported[1] {
		t.Errorf("被关闭的子智能体这一次的任务应记为已处理，恢复后不会再当成结果未知: %+v", records[0])
	}
}

func TestSubAgentCannotSpawnAndToolsAreHiddenWhenDisabled(t *testing.T) {
	ctx := context.Background()
	// 子智能体的脚本里调用派出工具：它看不到这个工具，调用会被拒绝。
	model := newRouter().
		add("notes.txt",
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("s1", "spawn_agent", map[string]string{"task": taskA})}},
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("w1", "wait_agent", map[string]any{"timeout_seconds": 5})}},
			llmtest.Turn{Text: "完成。"},
		).
		add(taskA,
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("x1", "spawn_agent", map[string]string{"task": "再派一个"})}},
			llmtest.Turn{Text: "甲模块结论"},
		)
	h := newAgentHarness(t, model, Config{Model: "router", MaxAgentTurns: 2}, &memSink{}, true)
	if _, err := h.Start(ctx, "task-1", session.NewMemLog("t"), testWorkspace(t), startPayload); err != nil {
		t.Fatalf("Start: %v", err)
	}
	first := model.requestsFor(taskA)[0].Messages
	res := toolResults(model.requestsFor(taskA)[1])[0].Content
	if !strings.Contains(res, "只有主智能体可以使用") {
		t.Errorf("子智能体派出子智能体应被拒绝: %s", res)
	}
	if len(first) != 1 {
		t.Errorf("子智能体的对话只应有主智能体交给它的任务: %+v", first)
	}

	// 任务不允许派出子智能体时，主智能体看不到这些工具，系统提示词里也没有相关说明。
	model = newRouter().
		add("notes.txt", llmtest.Turn{Text: "完成。"})
	h = newAgentHarness(t, model, Config{Model: "router"}, &memSink{}, false)
	if _, err := h.Start(ctx, "task-2", session.NewMemLog("t2"), testWorkspace(t), startPayload); err != nil {
		t.Fatalf("Start: %v", err)
	}
	req := model.requestsFor("notes.txt")[0]
	if hasTool(req.Tools, "spawn_agent") || strings.Contains(req.System, "子智能体") {
		t.Errorf("不允许派出子智能体时不应向模型提供这些工具: %s\n%s", toolNames(req.Tools), req.System)
	}
}

// filteredStore 用一份删减过的记录模拟进程在某一刻崩溃：崩溃之后本该写入的记录都没有了，
// 之后写进来的记录接着这份删减过的日志往后排。
type filteredStore struct {
	mu      sync.Mutex
	entries []session.Entry
}

func newFilteredStore(all []session.Entry, keep func(e session.Entry) bool) *filteredStore {
	var f filteredStore
	for _, e := range all {
		if keep(e) {
			// 去掉一些记录之后序号要重排：崩溃时日志里就是连续的。
			e.Seq = uint64(len(f.entries) + 1)
			f.entries = append(f.entries, e)
		}
	}
	return &f
}

func (f *filteredStore) Append(ctx context.Context, e session.Entry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.entries) > 0 && f.entries[len(f.entries)-1].Seq >= e.Seq {
		return fmt.Errorf("第 %d 条记录已经存在", e.Seq)
	}
	e.Payload = append(json.RawMessage(nil), e.Payload...)
	f.entries = append(f.entries, e)
	return nil
}

func (f *filteredStore) Entries(ctx context.Context) ([]session.Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]session.Entry(nil), f.entries...), nil
}

// TestResumeAfterCrashWithAgents 覆盖执行器在子智能体运行期间崩溃后的三种情况：
//   - 子智能体已经做完、结果还没交给主智能体：恢复后补交；
//   - 子智能体正在运行：恢复后不再运行，结果记为"结果未知"，主智能体重新派出；
//   - 已经交付过结果的子智能体：恢复后主智能体还可以再给它新任务，它接着原来的对话做。
//
// agentHasEnded 判断日志里甲（a1）是否已经写了自己的结束记录。
func agentHasEnded(t *testing.T, store *session.MemStore) bool {
	t.Helper()
	entries, err := store.Log("task-1").Entries(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.Agent == "a1" && e.Kind == session.KindRunEnd {
			return true
		}
	}
	return false
}

func TestResumeAfterCrashWithAgents(t *testing.T) {
	ctx := context.Background()
	crash := errors.New("执行器崩溃")
	model := newRouter().
		add("notes.txt",
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("s1", "spawn_agent", map[string]string{"task": taskA})}},
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("s2", "spawn_agent", map[string]string{"task": taskB})}},
			llmtest.Turn{Err: crash},
			// 恢复之后：甲的结果（做完时主智能体已经不在了）补交，乙的结果未知；再派一个做乙的事。
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("m1", "send_message", map[string]string{"agent": "a1", "message": "再看一下丙"})}},
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("s3", "spawn_agent", map[string]string{"task": taskB})}},
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("w1", "wait_agent", map[string]any{"timeout_seconds": 5})}},
			llmtest.Turn{Text: "完成。"},
		).
		add(taskA,
			llmtest.Turn{Text: "甲模块结论"},
			llmtest.Turn{Text: "丙模块结论"},
		).
		add(taskB, llmtest.Turn{Text: "乙模块结论"})
	store := session.NewMemStore()
	// 乙停在自己第一次请求之前，直到上下文结束（主智能体崩溃后它被关闭）。主智能体在崩溃的那次请求之前，
	// 先等甲做完：甲的结果已经放进待交的列表，但主智能体还没来得及取。
	bStarted := make(chan struct{})
	model.before = func(key string, n int, cctx context.Context) {
		switch {
		case key == taskB && n == 1:
			close(bStarted)
			<-cctx.Done()
		case key == "notes.txt" && n == 3:
			// 等乙已经开始请求模型，再等甲做完。
			select {
			case <-bStarted:
			case <-cctx.Done():
				return
			}
			for !agentHasEnded(t, store) {
				select {
				case <-cctx.Done():
					return
				case <-time.After(5 * time.Millisecond):
				}
			}
		}
	}
	sink := &memSink{}
	h := newAgentHarness(t, model, Config{Model: "router"}, sink, true)
	ws := testWorkspace(t)
	sess, err := session.Open(ctx, store.Log("task-1"))
	if err != nil {
		t.Fatal(err)
	}
	res, err := h.Start(ctx, "task-1", sess, ws, startPayload)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if res.Status != StatusFailed {
		t.Fatalf("主智能体应以失败结束（模拟崩溃）: %+v", res)
	}
	sess.Close()

	// 模拟崩溃：去掉主智能体的结束记录（它是"失败结束"，不是真的崩溃），以及乙的结束记录
	// （它是在主智能体结束、关闭子智能体时被中断的；真的崩溃时进程直接没了，这条记录不存在）。
	all, _ := store.Log("task-1").Entries(ctx)
	var dropped int
	kept := newFilteredStore(all, func(e session.Entry) bool {
		if e.Kind != session.KindRunEnd {
			return true
		}
		if e.Agent == "" {
			dropped++
			return false
		}
		var p session.RunEndPayload
		if err := json.Unmarshal(e.Payload, &p); err != nil || p.Status != string(StatusCompleted) {
			dropped++
			return false
		}
		return true
	})
	sess2, err := session.Open(ctx, kept)
	if err != nil {
		t.Fatal(err)
	}
	defer sess2.Close()

	// 崩溃前：甲做完了一次，乙停在请求之前。
	if model.calls(taskA) != 1 || model.calls(taskB) != 1 || dropped != 2 {
		t.Fatalf("崩溃前的情况不对: 甲 %d 乙 %d 去掉 %d 条结束记录", model.calls(taskA), model.calls(taskB), dropped)
	}
	model.before = nil
	// 重新派出的乙从脚本的头上开始。
	model.add(taskB, llmtest.Turn{Text: "乙模块结论"})
	h2 := newAgentHarness(t, model, Config{Model: "router"}, sink, true)
	res, err = h2.Resume(ctx, "task-1", sess2, ws)
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if res.Status != StatusCompleted {
		t.Fatalf("恢复后的运行结果不对: %+v", res)
	}
	reqs := model.requestsFor("notes.txt")
	// 恢复后第一次请求：甲的结果已经补交进对话，乙的结果未知。
	first := reqs[3].Messages
	var gotA, gotB bool
	for _, m := range first {
		if strings.Contains(m.Content, "甲模块结论") {
			gotA = true
		}
		if strings.Contains(m.Content, "结果未知") {
			gotB = true
		}
	}
	if !gotA || !gotB {
		t.Errorf("恢复后应补交甲的结果、说明乙的结果未知: %+v", first[len(first)-4:])
	}
	// 甲接着原来的对话做新任务；重新派出的乙做完后交回结果。
	aReqs := model.requestsFor(taskA)
	if len(aReqs) != 2 || !strings.Contains(aReqs[1].Messages[len(aReqs[1].Messages)-1].Content, "再看一下丙") {
		t.Errorf("恢复后甲应接着原来的对话做新任务，实际请求 %d 次", len(aReqs))
	}
	// 甲的新结果可能在这次等待之前就已经自动加进对话（它做得快），等待里一定有重新派出的乙的结果。
	seen6 := ""
	for _, m := range reqs[6].Messages {
		seen6 += m.Content
	}
	if w := toolResults(reqs[6]); len(w) != 1 || !strings.Contains(w[0].Content, "乙模块结论") {
		t.Errorf("等待应拿到重新派出的乙的结果: %+v", w)
	}
	if !strings.Contains(seen6, "丙模块结论") {
		t.Errorf("甲的新结果应在等待前后交给主智能体: %q", seen6[len(seen6)-200:])
	}
}

func TestAgentFailsAndReportsReason(t *testing.T) {
	ctx := context.Background()
	model := newRouter().
		add("notes.txt",
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("s1", "spawn_agent", map[string]string{"task": taskA})}},
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("w1", "wait_agent", map[string]any{"timeout_seconds": 5})}},
			llmtest.Turn{Text: "知道了。"},
		).
		add(taskA,
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("a1", "list_dir", map[string]string{"path": "."})}},
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("a2", "list_dir", map[string]string{"path": "."})}},
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("a3", "list_dir", map[string]string{"path": "."})}},
		)
	h := newAgentHarness(t, model, Config{Model: "router", MaxAgentTurns: 2}, &memSink{}, true)
	if _, err := h.Start(ctx, "task-1", session.NewMemLog("t"), testWorkspace(t), startPayload); err != nil {
		t.Fatalf("Start: %v", err)
	}
	w := toolResults(model.requestsFor("notes.txt")[2])[0].Content
	if !strings.Contains(w, "轮数") || strings.Contains(w, "list_dir") {
		t.Errorf("子智能体到达轮数上限时结果应说明原因: %s", w)
	}
}

func TestWriteOverlapIsReported(t *testing.T) {
	ctx := context.Background()
	model := newRouter().
		add("notes.txt",
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("r0", "write_file", map[string]string{"path": "shared.txt", "content": "主"})}},
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("s1", "spawn_agent", map[string]string{"task": taskA})}},
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("w1", "wait_agent", map[string]any{"timeout_seconds": 5})}},
			llmtest.Turn{Text: "完成。"},
		).
		add(taskA,
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("a1", "write_file", map[string]string{"path": "shared.txt", "content": "甲"})}},
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("a2", "run_command", map[string]string{"command": "true"})}},
			llmtest.Turn{Text: "甲模块结论"},
		)
	h := newAgentHarness(t, model, Config{Model: "router"}, &memSink{}, true)
	if _, err := h.Start(ctx, "task-1", session.NewMemLog("t"), testWorkspace(t), startPayload); err != nil {
		t.Fatalf("Start: %v", err)
	}
	w := toolResults(model.requestsFor("notes.txt")[3])[0].Content
	if !strings.Contains(w, "shared.txt") || !strings.Contains(w, "运行过命令") {
		t.Errorf("结果应提示两个智能体都改过 shared.txt，并说明它运行过命令: %s", w)
	}
}

func TestAgentReportEventPayload(t *testing.T) {
	raw, err := json.Marshal(events.AgentReportPayload{Turn: 3, Agent: "a1", AgentName: "甲", Status: "completed"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"agent_name":"甲"`) {
		t.Errorf("事件内容不对: %s", raw)
	}
}

func TestAgentUsageIsCountedSeparatelyInStats(t *testing.T) {
	ctx := context.Background()
	model := newRouter().
		add("notes.txt", rootScript()...).
		add(taskA, llmtest.Turn{Text: "甲模块结论"}).
		add(taskB, llmtest.Turn{Text: "乙模块结论"})
	h := newAgentHarness(t, model, Config{Model: "router"}, &memSink{}, true)
	sess := session.NewMemLog("task-1")
	defer sess.Close()
	if _, err := h.Start(ctx, "task-1", sess, testWorkspace(t), startPayload); err != nil {
		t.Fatal(err)
	}
	entries, _ := sess.Entries()
	report, err := session.Analyze(entries)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Agents) != 2 {
		t.Fatalf("统计里应有 2 个子智能体: %+v", report.Agents)
	}
	var sum int
	for _, a := range report.Agents {
		sum += a.Usage.PromptTokens
		if a.Turns != 1 {
			t.Errorf("每个子智能体应回复 1 次: %+v", a)
		}
	}
	if sum == 0 || report.Total.PromptTokens < sum {
		t.Errorf("总用量应包含子智能体的用量: 总 %d，子智能体 %d", report.Total.PromptTokens, sum)
	}
}

func TestConcurrentAgentsDoNotWriteEventsWithSameSeq(t *testing.T) {
	ctx := context.Background()
	turns := make([]llmtest.Turn, 0, 5)
	for i := 0; i < 4; i++ {
		turns = append(turns, llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call(fmt.Sprintf("s%d", i), "spawn_agent", map[string]string{"task": fmt.Sprintf("任务%d", i)})}})
	}
	turns = append(turns, llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("w", "wait_agent", map[string]any{"timeout_seconds": 10})}}, llmtest.Turn{Text: "完成。"})
	model := newRouter().add("notes.txt", turns...)
	for i := 0; i < 4; i++ {
		model.add(fmt.Sprintf("任务%d", i),
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("a", "list_dir", map[string]string{"path": "."})}},
			llmtest.Turn{Text: "结论"},
		)
	}
	sink := &memSink{}
	h := newAgentHarness(t, model, Config{Model: "router"}, sink, true)
	if _, err := h.Start(ctx, "task-1", session.NewMemLog("t"), testWorkspace(t), startPayload); err != nil {
		t.Fatal(err)
	}
	sink.mu.Lock()
	defer sink.mu.Unlock()
	seen := map[int]bool{}
	for _, ev := range sink.events {
		if seen[ev.Seq] {
			t.Fatalf("事件序号重复: %d", ev.Seq)
		}
		seen[ev.Seq] = true
	}
	for i := 1; i <= len(sink.events); i++ {
		if !seen[i] {
			t.Fatalf("事件序号不连续，缺 %d（共 %d 条）", i, len(sink.events))
		}
	}
}

// manyTurns 造出 n 轮只读的工具调用，让子智能体一直有事做。
func manyTurns(n int) []llmtest.Turn {
	turns := make([]llmtest.Turn, 0, n+1)
	for i := 0; i < n; i++ {
		turns = append(turns, llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call(fmt.Sprintf("a%d", i), "list_dir", map[string]string{"path": "."})}})
	}
	return append(turns, llmtest.Turn{Text: "结论"})
}

func TestAgentRuntimeLimit(t *testing.T) {
	ctx := context.Background()
	model := newRouter().
		add("notes.txt",
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("s1", "spawn_agent", map[string]string{"task": taskA})}},
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("w1", "wait_agent", map[string]any{"timeout_seconds": 5})}},
			llmtest.Turn{Text: "完成。"},
		).
		add(taskA, manyTurns(200)...)
	h := newAgentHarness(t, model, Config{Model: "router", AgentRuntime: 50 * time.Millisecond, MaxAgentTurns: 1000}, &memSink{}, true)
	if _, err := h.Start(ctx, "task-1", session.NewMemLog("t"), testWorkspace(t), startPayload); err != nil {
		t.Fatal(err)
	}
	w := toolResults(model.requestsFor("notes.txt")[2])[0].Content
	if !strings.Contains(w, "运行时间") {
		t.Errorf("子智能体超过时间上限时结果应说明原因: %s", w)
	}
}

func TestWaitTimeoutKeepsAgentRunning(t *testing.T) {
	ctx := context.Background()
	model := newRouter().
		add("notes.txt",
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("s1", "spawn_agent", map[string]string{"task": taskA})}},
			// 等得太短：子智能体还在做，这次等待到时间就返回；它的结果以后照样交给主智能体。
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("w1", "wait_agent", map[string]any{"timeout_seconds": 1})}},
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("w2", "wait_agent", map[string]any{"timeout_seconds": 20})}},
			llmtest.Turn{Text: "完成。"},
		).
		add(taskA, llmtest.Turn{Text: "甲模块结论"})
	// 子智能体停在自己第一次请求之前；主智能体第二次等待之前才放它继续。
	release := make(chan struct{})
	model.before = func(key string, n int, cctx context.Context) {
		switch {
		case key == taskA && n == 1:
			select {
			case <-release:
			case <-cctx.Done():
			}
		case key == "notes.txt" && n == 3:
			close(release)
		}
	}
	h := newAgentHarness(t, model, Config{Model: "router"}, &memSink{}, true)
	if _, err := h.Start(ctx, "task-1", session.NewMemLog("t"), testWorkspace(t), startPayload); err != nil {
		t.Fatal(err)
	}
	reqs := model.requestsFor("notes.txt")
	first := toolResults(reqs[2])[0].Content
	if !strings.Contains(first, "还在做") || strings.Contains(first, "甲模块结论") {
		t.Errorf("等待到时间时不应拿到结果: %s", first)
	}
	// 超时的结果不写日志：日志里只有第二次等待交来的那一份。
	second := toolResults(reqs[3])[0].Content
	if !strings.Contains(second, "甲模块结论") {
		t.Errorf("第二次等待应拿到结果: %s", second)
	}
}

// 任务被取消时，正在运行的子智能体一并停下，它们之后的结果不再写进主智能体的对话。
func TestCancelStopsRunningAgents(t *testing.T) {
	ctx := context.Background()
	model := newRouter().
		add("notes.txt",
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("s1", "spawn_agent", map[string]string{"task": taskA})}},
			llmtest.Turn{ToolCalls: []llm.ToolCall{llmtest.Call("w1", "wait_agent", map[string]any{"timeout_seconds": 30})}},
			llmtest.Turn{Text: "不会走到这里。"},
		).add(taskA, llmtest.Turn{Text: "甲模块结论"})
	// 子智能体停在自己第一次请求之前，直到它的上下文结束。
	exited := make(chan struct{})
	model.before = func(key string, n int, cctx context.Context) {
		if key == taskA && n == 1 {
			<-cctx.Done()
			close(exited)
		}
	}
	// 主智能体在等待里等子智能体时，任务被取消（半秒之后）。等待本身可能要等很久，所以它得自己发现取消。
	cancelAt := time.Now().Add(500 * time.Millisecond)
	h := New(Config{Model: "router"}, model, agentRegistry(t), &memSink{}, Options{
		Logger: slog.New(slog.DiscardHandler), SubAgents: true,
		Control: ControlFunc(func(context.Context) (bool, error) {
			return time.Now().After(cancelAt), nil
		}),
	})
	sess := session.NewMemLog("t")
	defer sess.Close()
	started := time.Now()
	res, err := h.Start(ctx, "t", sess, testWorkspace(t), startPayload)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != StatusCancelled || time.Since(started) > 10*time.Second {
		t.Fatalf("任务应及时以取消结束: %+v（用了 %s）", res, time.Since(started))
	}
	select {
	case <-exited:
	case <-time.After(5 * time.Second):
		t.Fatal("子智能体应在任务取消后退出")
	}
	entries, _ := sess.Entries()
	state, _ := session.Replay(entries)
	for _, m := range state.Messages {
		if m.Role != llm.RoleTool && strings.Contains(m.Content, "甲模块结论") {
			t.Errorf("任务取消后子智能体的结果不应再交给主智能体: %q", m.Content)
		}
	}
}
