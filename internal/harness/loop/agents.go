package loop

// 本文件实现任务内的子智能体：主智能体把一块独立的工作派给一个或几个子智能体，它们在同一个执行器、
// 同一个工作区里同时运行，各有自己的一份对话。
//
// 它解决三个问题：
//   - 主智能体的对话被撑爆：为了弄清一个小问题读几十个文件，这些内容都堆进主智能体的对话，压缩时细节就丢了。
//     子智能体自己去读，只把结论带回来。
//   - 只能一件件做：互相独立的小工作交给多个子智能体同时做。
//   - 换一个角度看问题：子智能体不知道主智能体之前的思路。
//
// 做法（对照 codex、Hermes、DSH 的共同点）：
//   - 子智能体从空白开始，只有主智能体交给它的任务说明；工具、审批链、工作区和主智能体相同，
//     但没有派出子智能体的工具，所以它不能再往下派。
//   - 用不用子智能体由模型自己判断，规矩写在工具说明里，不写成硬规则。
//   - 子智能体在后台运行。它做完之后结果自动加进主智能体的对话（下一次请求模型之前），
//     主智能体下一步就要用结果时也可以用"等待"直接取。
//   - 子智能体做完后保留，主智能体可以再给它新任务，它接着原来的对话继续做；主智能体结束时全部关闭。
//
// 限制与对应的处理：
//   - 同时运行的子智能体数量有上限，一个任务里派出的总数也有上限；每个子智能体有自己的轮数和时间上限。
//   - 子智能体请求模型和主智能体走同一个额度检查，扣的是同一个租户的额度。
//   - 几个子智能体和主智能体共用一个工作区。每个智能体用文件工具写过的文件都记下来，有重叠时在结果里
//     提示主智能体。命令改了哪些文件无法追踪，所以运行过命令的子智能体在结果里会说明这一点。
//   - 执行器在子智能体运行时中断：恢复之后正在运行的子智能体不再运行，这一次的结果记为"结果未知"并告诉主智能体；
//     已经做完的子智能体连同它们的对话一起恢复，主智能体可以接着给它们新任务；
//     已经得出、还没来得及交给主智能体的结果，恢复后补交。

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/sakura5215/codeyard/internal/events"
	"github.com/sakura5215/codeyard/internal/harness/history"
	"github.com/sakura5215/codeyard/internal/harness/policy"
	"github.com/sakura5215/codeyard/internal/harness/sandbox"
	"github.com/sakura5215/codeyard/internal/harness/session"
	"github.com/sakura5215/codeyard/internal/harness/tools"
)

// 子智能体工具的名字。
const (
	toolSpawnAgent = "spawn_agent"
	toolSendMsg    = "send_message"
	toolWaitAgent  = "wait_agent"
	toolCloseAgent = "close_agent"
)

// RegisterAgentTools 把派出子智能体的四个工具登记进注册表。它们只给允许派出子智能体的主智能体运行使用
// （见 tools.Access）；任务不允许派出时，模型看不到它们。
func RegisterAgentTools(reg *tools.Registry) error {
	list := []struct {
		tool tools.Tool
		risk policy.Risk
	}{
		{&spawnTool{}, policy.RiskWrite},
		{&sendTool{}, policy.RiskWrite},
		{&waitTool{}, policy.RiskSafe},
		{&closeTool{}, policy.RiskSafe},
	}
	for _, t := range list {
		if err := reg.Register(t.tool, tools.RegisterOptions{Risk: t.risk, Toolsets: []string{tools.ToolsetCoder}, MainOnly: true}); err != nil {
			return err
		}
	}
	return nil
}

type agentStatus string

const (
	agentRunning agentStatus = "running"
	agentIdle    agentStatus = "idle"
	agentClosed  agentStatus = "closed"
)

// agent 是一个子智能体。
type agent struct {
	id   string
	name string
	// turn 是派出它时主智能体在第几轮。
	turn int

	// 以下字段由所属的 agentPool 的锁保护。
	status agentStatus
	// assign 是主智能体一共交给它几个任务。
	assign int
	// inputs 是主智能体发来的、还没交给它的补充要求。
	inputs []session.AgentInputPayload
	cancel context.CancelFunc
	// gone 在它当前这次运行结束时关闭。
	gone chan struct{}
	// pool 是管理它的子智能体管理。
	pool *agentPool
	// hist 是它自己的对话，做完之后保留，主智能体再给任务时接着用。
	hist *history.Manager
	// writes 是它用文件工具写过的文件，ranCommands 表示它运行过命令。
	writes      map[string]bool
	ranCommands bool
	// report 是它最近一次交来的结果。
	report session.AgentReportPayload
	// injected 为 true 表示最近这一次的结果已经作为一条消息加进了主智能体的对话。
	injected bool
	// reported 记录哪些任务的结果已经交到主智能体手里（在对话里，或者在"等待"的结果里）。
	reported map[int]bool
}

// agentPool 管理一个任务里的全部子智能体。只有主智能体的运行才有它。
type agentPool struct {
	root *run
	ctx  context.Context
	ws   sandbox.Workspace
	cfg  Config

	mu     sync.Mutex
	next   int
	agents map[string]*agent
	order  []string
	// inbox 是子智能体交来、还没交给主智能体的结果，按交来的先后排列。
	inbox []session.AgentReportPayload
	// notify 每次有子智能体的状态变化时关闭并换一个新的，等待者据此醒来。
	notify chan struct{}
	closed bool
	// rootWrites 是主智能体自己用文件工具写过的文件。
	rootWrites map[string]bool
}

type poolKey struct{}

func poolFrom(ctx context.Context) *agentPool {
	p, _ := ctx.Value(poolKey{}).(*agentPool)
	return p
}

// newAgentPool 为主智能体的运行建立子智能体的管理，并按日志把它恢复到上次运行中断时的样子：
//   - 已经做完的子智能体连同它们的对话一起恢复，主智能体可以再给它们新任务（接着原来的对话做）；
//   - 还没交给主智能体的结果放进待交的列表，第一次请求模型之前交给主智能体；
//   - 正在运行时被中断的子智能体关闭，这一次的结果记为"结果未知"。
//
// 用文件工具改过哪些文件没有记在日志里，恢复后不再做写集重叠的提示。
func newAgentPool(ctx context.Context, r *run, ws sandbox.Workspace) (*agentPool, error) {
	p := &agentPool{
		root: r, ctx: ctx, ws: ws, cfg: r.h.cfg,
		agents: map[string]*agent{}, notify: make(chan struct{}), rootWrites: map[string]bool{},
	}
	entries, err := r.sess.Entries()
	if err != nil {
		return nil, err
	}
	records, err := session.ReplayAgents(entries)
	if err != nil {
		return nil, err
	}
	for _, rec := range records {
		a := &agent{id: rec.ID, name: rec.Name, assign: rec.Tasks, reported: rec.Reported, writes: map[string]bool{}, pool: p,
			status: agentIdle, hist: history.New(r.h.hist)}
		a.hist.Replace(rec.State.Messages)
		p.agents[a.id] = a
		p.order = append(p.order, a.id)
		p.next++
		if rec.Tasks > rec.Ends {
			// 还在运行时执行器中断了：这一次没有结果，这个子智能体不能再接着用。
			a.status = agentClosed
			p.inbox = append(p.inbox, session.AgentReportPayload{
				AgentID: rec.ID, Name: rec.Name, Assignment: rec.Tasks, Status: session.StatusInterrupted, Interrupted: true,
			})
			p.waitReported([]session.AgentReportPayload{{AgentID: a.id, Assignment: rec.Tasks}})
			continue
		}
		if rec.Ends == 0 {
			continue
		}
		// 最近一次做完的任务，结果还没交出去的，补交。更早的结果一定已经交过：
		// 主智能体只有拿到结果，才会再给这个子智能体新任务。
		last := rec.State.Ended
		a.injected = rec.Injected[rec.Ends]
		rep := session.AgentReportPayload{AgentID: rec.ID, Name: rec.Name, Assignment: rec.Ends, Status: last.Status, Err: last.Err}
		if last.Status == string(StatusCompleted) {
			rep.Text, rep.Err = last.Output, ""
		}
		a.report = rep
		if !rec.Reported[rec.Ends] {
			p.inbox = append(p.inbox, rep)
		}
	}
	return p, nil
}

// changedLocked 通知等待者：有子智能体的状态变了。调用方持有锁。
func (p *agentPool) changedLocked() {
	close(p.notify)
	p.notify = make(chan struct{})
}

// spawn 派出一个子智能体，交给它第一个任务。同时运行的（或者一共派出的）子智能体达到上限时返回错误。
func (p *agentPool) spawn(name, task string) (*agent, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, errors.New("任务正在结束，不能再派出子智能体")
	}
	running, live := 0, len(p.agents)
	for _, a := range p.agents {
		if a.status == agentRunning {
			running++
		}
	}
	if running >= p.cfg.maxConcurrentAgents() {
		return nil, fmt.Errorf("同时运行的子智能体已经达到上限（%d 个）。先用 wait_agent 等其中一些做完，再派出新的", p.cfg.maxConcurrentAgents())
	}
	if live >= p.cfg.maxAgentsTotal() {
		return nil, fmt.Errorf("这个任务里派出的子智能体已经达到上限（%d 个），剩下的工作请自己完成", p.cfg.maxAgentsTotal())
	}
	p.next++
	a := &agent{
		id: fmt.Sprintf("a%d", p.next), name: name, turn: p.root.turns,
		status: agentRunning, assign: 1, writes: map[string]bool{}, reported: map[int]bool{}, pool: p,
	}
	p.agents[a.id] = a
	p.order = append(p.order, a.id)
	p.startLocked(a, task, false)
	return a, nil
}

// send 把一句话交给一个子智能体。它正在运行时，这句话作为对当前任务的补充要求，在它下一次请求模型之前送到；
// 它已经做完时，这句话作为新的任务交给它，它接着原来的对话继续做。
func (p *agentPool) send(id, text string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	a := p.agents[id]
	if a == nil {
		return "", fmt.Errorf("没有标识为 %s 的子智能体", id)
	}
	switch a.status {
	case agentClosed:
		return "", fmt.Errorf("子智能体 %s 已经关闭，不能再给它任务；需要的话重新派出一个", a.name)
	case agentRunning:
		a.inputs = append(a.inputs, session.AgentInputPayload{Text: text})
		return fmt.Sprintf("补充要求会在子智能体 %s 下一次请求模型之前送到", a.name), nil
	}
	running := 0
	for _, b := range p.agents {
		if b.status == agentRunning {
			running++
		}
	}
	if running >= p.cfg.maxConcurrentAgents() {
		return "", fmt.Errorf("同时运行的子智能体已经达到上限（%d 个）。先用 wait_agent 等其中一些做完，再给它新任务", p.cfg.maxConcurrentAgents())
	}
	a.assign++
	p.startLocked(a, text, true)
	return fmt.Sprintf("已经把新任务交给子智能体 %s，它在后台运行", a.name), nil
}

// startLocked 让一个子智能体开始运行：新派出的带上它的第一个任务，已做完的带上新任务。调用方持有锁。
func (p *agentPool) startLocked(a *agent, task string, followUp bool) {
	ctx, cancel := context.WithCancel(p.ctx)
	a.cancel, a.gone = cancel, make(chan struct{})
	a.status = agentRunning
	// 子智能体的运行状态在锁内建好，之后只有它自己的协程使用。
	r := p.root.newChild(a)
	p.changedLocked()
	go func() {
		defer close(a.gone)
		if err := r.begin(ctx, task, followUp); err != nil {
			// 任务说明写不进日志，这次运行不能开始。结果照样交给主智能体。
			r.finish(ctx, StatusFailed, "", err)
			return
		}
		r.loop(ctx, p.ws)
	}()
}

// wait 等一批子智能体做完当前的任务，返回它们的结果。ids 为空时等待全部正在运行的子智能体。
// 返回的第二个结果是每份结果对应的布尔值：为 true 表示这份结果的正文已经在主智能体的对话里，
// 这里不再重复正文，只说明状态。
//
// 超过 timeout 还没做完的不等了，按当时的状态返回（它们的结果以后照常交给主智能体）。
// 返回的错误只在等待本身被取消时出现。
func (p *agentPool) wait(ctx context.Context, ids []string, timeout time.Duration) ([]session.AgentReportPayload, []bool, error) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	// 等待期间也要留意任务是否被取消：取消是在每一轮开始之前查的，而主智能体可能在这里等很久。
	// 这里定期替它查一次（运行时间的上限由主智能体自己的循环检查，这里传一个很远的时间）。
	tick := time.NewTicker(waitPollEvery)
	defer tick.Stop()
	for {
		p.mu.Lock()
		targets, err := p.waitTargetsLocked(ids)
		if err != nil {
			p.mu.Unlock()
			return nil, nil, err
		}
		if reports, injected, done := p.collectLocked(targets); done {
			p.mu.Unlock()
			return reports, injected, nil
		}
		notify := p.notify
		p.mu.Unlock()

		select {
		case <-notify:
		case <-timer.C:
			// 超时：还没做完的按"仍在运行"返回，不记为已交付。
			p.mu.Lock()
			var reports []session.AgentReportPayload
			var injected []bool
			for _, t := range targets {
				if t.a.status == agentRunning {
					reports = append(reports, session.AgentReportPayload{AgentID: t.a.id, Name: t.a.name, Assignment: t.n, Status: "running"})
					injected = append(injected, false)
				}
			}
			p.mu.Unlock()
			return reports, injected, nil
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-tick.C:
			if status := p.root.stopStatus(ctx, time.Now().Add(time.Hour)); status == StatusCancelled {
				return nil, nil, context.Canceled
			}
		}
	}
}

// waitTarget 是等待的一个对象：a 这个子智能体做到第 n 个任务时算做完。
type waitTarget struct {
	a *agent
	n int
}

// waitTargetsLocked 确定要等的子智能体。ids 为空时是全部正在运行的子智能体。调用方持有锁。
func (p *agentPool) waitTargetsLocked(ids []string) ([]waitTarget, error) {
	if len(ids) == 0 {
		for _, id := range p.order {
			if p.agents[id].status == agentRunning {
				ids = append(ids, id)
			}
		}
	}
	var targets []waitTarget
	for _, id := range ids {
		a := p.agents[id]
		if a == nil {
			return nil, fmt.Errorf("没有标识为 %s 的子智能体", id)
		}
		// 每次重新取它当前正在做的任务：等的过程中主智能体不能再给它新任务（主智能体正阻塞在这里），
		// 所以第一次取到之后就固定了。
		n := a.assign
		if a.status != agentRunning && a.report.Assignment == a.assign {
			n = a.report.Assignment
		}
		targets = append(targets, waitTarget{a: a, n: n})
	}
	return targets, nil
}

// collectLocked 判断要等的子智能体是否都做完了；做完了就收齐它们的结果并记为已交付。调用方持有锁。
//
// 已经在主智能体对话里的结果（injected）只交状态；在"等待"里第一次拿到的结果，正文完整交给主智能体。
// 已经关闭的子智能体没有结果，按"被关闭"交状态。
func (p *agentPool) collectLocked(targets []waitTarget) (reports []session.AgentReportPayload, injected []bool, done bool) {
	for _, t := range targets {
		if t.a.status == agentRunning && t.a.assign == t.n {
			return nil, nil, false
		}
	}
	for _, t := range targets {
		a := t.a
		switch {
		case a.status == agentClosed:
			reports = append(reports, session.AgentReportPayload{AgentID: a.id, Name: a.name, Assignment: t.n, Status: "cancelled"})
			injected = append(injected, true)
			continue
		case a.report.Assignment != t.n:
			// 它正在做的任务被主智能体收回了（不会再有结果），按"结果未知"交。
			reports = append(reports, session.AgentReportPayload{AgentID: a.id, Name: a.name, Assignment: t.n, Status: session.StatusInterrupted, Interrupted: true})
			injected = append(injected, false)
			continue
		}
		rep := a.report
		wasInjected := a.injected
		if a.reported == nil {
			a.reported = map[int]bool{}
		}
		a.reported[t.n] = true
		a.injected = false
		reports = append(reports, rep)
		// 结果已经作为一条消息在主智能体的对话里：这里不再重复正文。
		injected = append(injected, wasInjected)
	}
	return reports, injected, true
}

// close 关闭一个子智能体。它还在运行时，正在进行的这一轮被中断，这次的结果不再交给主智能体。
func (p *agentPool) close(id string) (string, error) {
	p.mu.Lock()
	a := p.agents[id]
	if a == nil {
		p.mu.Unlock()
		return "", fmt.Errorf("没有标识为 %s 的子智能体", id)
	}
	if a.status == agentClosed {
		p.mu.Unlock()
		return fmt.Sprintf("子智能体 %s 已经关闭", a.name), nil
	}
	running := a.status == agentRunning
	a.status = agentClosed
	cancel := a.cancel
	p.changedLocked()
	p.mu.Unlock()
	if running {
		cancel()
		return fmt.Sprintf("已关闭子智能体 %s，它正在进行的这一轮被中断", a.name), nil
	}
	return fmt.Sprintf("已关闭子智能体 %s", a.name), nil
}

// agent 按标识取一个子智能体，没有时返回 nil。
func (p *agentPool) agent(id string) *agent {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.agents[id]
}

// shutdown 在主智能体的运行结束时关闭全部子智能体，并等它们退出（最多等 10 秒）。
// 之后不再接收子智能体的结果。
func (p *agentPool) shutdown() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	var gone []chan struct{}
	for _, a := range p.agents {
		if a.status == agentRunning {
			a.status = agentClosed
			a.cancel()
			gone = append(gone, a.gone)
		} else {
			a.status = agentClosed
		}
	}
	p.inbox = nil
	p.changedLocked()
	p.mu.Unlock()
	deadline := time.After(10 * time.Second)
	for _, g := range gone {
		select {
		case <-g:
		case <-deadline:
			p.root.h.opts.Logger.Warn("等待子智能体退出超时", "task", p.root.taskID)
			return
		}
	}
}

// finishRun 在一个子智能体的一次运行结束时记下它的结果，并放进待交的列表。由子智能体自己的运行调用。
func (p *agentPool) finishRun(a *agent, status Status, output string, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	// 主智能体已经关闭了它（或者主智能体已经结束）：这次的结果不再需要。
	if a.status == agentClosed {
		return
	}
	a.status = agentIdle
	a.injected = false
	rep := session.AgentReportPayload{AgentID: a.id, Name: a.name, Assignment: a.assign, Status: string(status)}
	if status == StatusCompleted {
		rep.Text = output
	} else {
		rep.Err = endReason(status, err)
	}
	rep.Overlap = p.overlapLocked(a)
	rep.RanCommands = a.ranCommands
	a.report = rep
	if !p.closed && !a.reported[a.assign] {
		p.inbox = append(p.inbox, rep)
	}
	p.changedLocked()
}

// overlapLocked 找出这个子智能体写过的文件里，主智能体或别的子智能体也写过的。调用方持有锁。
func (p *agentPool) overlapLocked(a *agent) []string {
	var out []string
	for f := range a.writes {
		if p.rootWrites[f] {
			out = append(out, f)
			continue
		}
		for _, id := range p.order {
			if b := p.agents[id]; b != a && b.writes[f] {
				out = append(out, f)
				break
			}
		}
	}
	sort.Strings(out)
	return out
}

// takeReports 取走子智能体交来的、还没交给主智能体的结果。调用方在把结果写进日志和对话之后调用 reported。
func (p *agentPool) takeReports() []session.AgentReportPayload {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := p.inbox
	p.inbox = nil
	return out
}

// reported 记下一些结果已经写进主智能体的对话。
func (p *agentPool) reported(reps []session.AgentReportPayload) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, rep := range reps {
		if a := p.agents[rep.AgentID]; a != nil {
			if a.reported == nil {
				a.reported = map[int]bool{}
			}
			a.reported[rep.Assignment] = true
			a.injected = true
		}
	}
}

// peekReports 返回还没交给主智能体的结果数量。
func (p *agentPool) peekReports() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.inbox)
}

// waitReported 记下一些结果已经在"等待"的结果里交给了主智能体。调用方已经把它们写进日志。
func (p *agentPool) waitReported(reps []session.AgentReportPayload) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, rep := range reps {
		if a := p.agents[rep.AgentID]; a != nil {
			if a.reported == nil {
				a.reported = map[int]bool{}
			}
			a.reported[rep.Assignment] = true
		}
	}
}

// takeInputs 取走主智能体发给一个子智能体的补充要求。
func (p *agentPool) takeInputs(a *agent) []session.AgentInputPayload {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := a.inputs
	a.inputs = nil
	return out
}

// noteWrite 记下智能体用文件工具写了一个文件。agentID 为空是主智能体自己。
func (p *agentPool) noteWrite(agentID, file string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	clean := path.Clean(strings.ReplaceAll(file, "\\", "/"))
	if agentID == "" {
		p.rootWrites[clean] = true
		return
	}
	if a := p.agents[agentID]; a != nil {
		a.writes[clean] = true
	}
}

// noteCommand 记下一个子智能体运行过命令。
func (p *agentPool) noteCommand(agentID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if a := p.agents[agentID]; a != nil {
		a.ranCommands = true
	}
}

// running 返回正在运行的子智能体数量。
func (p *agentPool) running() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, a := range p.agents {
		if a.status == agentRunning {
			n++
		}
	}
	return n
}

// ---- 工具实现 ----

// poolFor 从上下文里取出当前任务的子智能体管理；取不到时（子智能体的运行里，或者这个任务不允许派出）说明原因。
func poolFor(ctx context.Context) (*agentPool, error) {
	p := poolFrom(ctx)
	if p == nil {
		return nil, errors.New("当前不能派出子智能体：子智能体自己不能再派出子智能体")
	}
	return p, nil
}

type spawnArgs struct {
	Task string `json:"task"`
	Name string `json:"name"`
}

// spawnTool 派出一个子智能体。
type spawnTool struct{}

func (spawnTool) Spec() tools.Spec {
	return tools.Spec{
		Name: toolSpawnAgent,
		Description: "派出一个子智能体，在后台替你完成一项独立的工作。它和你用同一个工作区、同一套工具和同样的限制，" +
			"但看不到你之前的对话，只知道你在这里写给它的任务。\n" +
			"什么时候派：先想清楚整体步骤，再把不影响你下一步、可以同时进行的工作派出去，例如分头调查几个模块、" +
			"各自修改互不相干的文件。你下一步马上要用其结果的工作不要派出去，自己做。\n" +
			"怎么写任务：子智能体不了解你的对话，任务要写完整：要做什么、相关的文件路径、项目根目录、" +
			"要运行的验证命令、期望的结果，以及做完时应该报告什么。\n" +
			"几个子智能体同时改文件时，让它们改的文件互不重叠；只是调查的任务，让它不要改任何文件、把结论写回来。\n" +
			"派出后不用反复等待：先做你自己的事，需要结果时再用 wait_agent 取；不去取的话，它的结果会在你下一次思考之前自动出现在对话里。" +
			"子智能体报告\"已完成\"不等于真的做对了，重要的修改你自己再检查一遍。",
		Parameters: json.RawMessage(`{"type":"object","properties":{` +
			`"task":{"type":"string","description":"交给子智能体的完整任务说明"},` +
			`"name":{"type":"string","description":"给这个子智能体起的名字，简短，用来在之后的对话里指代它；不填时自动编号"}` +
			`},"required":["task"]}`),
	}
}

func (spawnTool) Run(ctx context.Context, _ sandbox.Workspace, call tools.Call) (tools.Result, error) {
	p, err := poolFor(ctx)
	if err != nil {
		return tools.Result{Output: "错误: " + err.Error(), Err: err}, nil
	}
	var args spawnArgs
	if err := decode(call.Args, &args); err != nil {
		return tools.Result{Output: "错误: " + err.Error(), Err: err}, nil
	}
	task := strings.TrimSpace(args.Task)
	if task == "" {
		err := errors.New("task 不能为空：写清楚要让子智能体做什么")
		return tools.Result{Output: "错误: " + err.Error(), Err: err}, nil
	}
	if len([]rune(task)) > maxAgentTaskRunes {
		err := fmt.Errorf("task 太长，最多 %d 个字符", maxAgentTaskRunes)
		return tools.Result{Output: "错误: " + err.Error(), Err: err}, nil
	}
	name := strings.TrimSpace(args.Name)
	if len([]rune(name)) > maxAgentNameRunes {
		name = ""
	}
	if name == "" {
		name = fmt.Sprintf("子智能体%d", p.nextNumber())
	}
	a, err := p.spawn(name, task)
	if err != nil {
		return tools.Result{Output: "错误: " + err.Error(), Err: err}, nil
	}
	return tools.Result{Output: fmt.Sprintf("已派出子智能体 %s（标识 %s），它在后台运行，和你用同一个工作区。", a.name, a.id)}, nil
}

// nextNumber 给没有起名字的子智能体一个编号。
func (p *agentPool) nextNumber() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.next + 1
}

type sendArgs struct {
	Agent   string `json:"agent"`
	Message string `json:"message"`
}

// sendTool 给子智能体发一句话。
type sendTool struct{}

func (sendTool) Spec() tools.Spec {
	return tools.Spec{
		Name: toolSendMsg,
		Description: "给一个子智能体发一句话。它还在运行时，这句话是对它当前任务的补充要求，在它下一次思考之前送到，不会打断它正在做的一步；" +
			"它已经做完时，这句话是交给它的新任务，它接着自己原来的对话继续做（省得从头了解情况）。\n" +
			"补充要求要写清楚要改变什么。给已经做完的子智能体的新任务和派活一样，要写完整。",
		Parameters: json.RawMessage(`{"type":"object","properties":{` +
			`"agent":{"type":"string","description":"子智能体的标识，派出时返回的标识（例如 a1）"},` +
			`"message":{"type":"string","description":"要告诉它的话"}` +
			`},"required":["agent","message"]}`),
	}
}

func (sendTool) Run(ctx context.Context, _ sandbox.Workspace, call tools.Call) (tools.Result, error) {
	p, err := poolFor(ctx)
	if err != nil {
		return tools.Result{Output: "错误: " + err.Error(), Err: err}, nil
	}
	var args sendArgs
	if err := decode(call.Args, &args); err != nil {
		return tools.Result{Output: "错误: " + err.Error(), Err: err}, nil
	}
	msg := strings.TrimSpace(args.Message)
	if msg == "" {
		err := errors.New("message 不能为空")
		return tools.Result{Output: "错误: " + err.Error(), Err: err}, nil
	}
	if len([]rune(msg)) > maxAgentTaskRunes {
		err := fmt.Errorf("message 太长，最多 %d 个字符", maxAgentTaskRunes)
		return tools.Result{Output: "错误: " + err.Error(), Err: err}, nil
	}
	text, err := p.send(strings.TrimSpace(args.Agent), msg)
	if err != nil {
		return tools.Result{Output: "错误: " + err.Error(), Err: err}, nil
	}
	return tools.Result{Output: text}, nil
}

type waitArgs struct {
	Agents         []string `json:"agents"`
	TimeoutSeconds int      `json:"timeout_seconds"`
}

// waitTool 等子智能体做完，取回它们的结果。
type waitTool struct{}

func (waitTool) Spec() tools.Spec {
	return tools.Spec{
		Name: toolWaitAgent,
		Description: "等子智能体做完当前的任务并取回结果。只有你下一步就要用到结果时才等；否则先做自己的事，" +
			"结果会在你下一次思考之前自动出现在对话里。\n" +
			"不指定 agents 时等待全部正在运行的子智能体。等待有时间上限，到时间还没做完的按\"仍在运行\"返回，之后可以再等。\n" +
			"结果已经出现在对话里的子智能体，这里只返回它的状态，不重复内容。",
		Parameters: json.RawMessage(`{"type":"object","properties":{` +
			`"agents":{"type":"array","items":{"type":"string"},"description":"要等的子智能体的标识；不填表示全部正在运行的子智能体"},` +
			`"timeout_seconds":{"type":"integer","description":"最多等多长时间（秒），不填表示 600 秒"}` +
			`}}`),
	}
}

func (waitTool) Run(ctx context.Context, _ sandbox.Workspace, call tools.Call) (tools.Result, error) {
	p, err := poolFor(ctx)
	if err != nil {
		return tools.Result{Output: "错误: " + err.Error(), Err: err}, nil
	}
	var args waitArgs
	if err := decode(call.Args, &args); err != nil {
		return tools.Result{Output: "错误: " + err.Error(), Err: err}, nil
	}
	timeout := time.Duration(args.TimeoutSeconds) * time.Second
	if args.TimeoutSeconds <= 0 {
		timeout = defaultWaitTimeout
	}
	if timeout > maxWaitTimeout {
		timeout = maxWaitTimeout
	}
	if len(args.Agents) == 0 && p.running() == 0 && p.peekReports() == 0 {
		return tools.Result{Output: "现在没有正在运行的子智能体。"}, nil
	}
	reports, injected, err := p.wait(ctx, args.Agents, timeout)
	if err != nil {
		// 等待被取消（任务被取消，或者上下文失效）：不把它当成工具出错。
		return tools.Result{Output: "等待被中断: " + err.Error(), Err: err}, nil
	}
	// 等的过程中做完的子智能体，结果已经进了待交的列表（没被当成等待对象）：这里一并交出。
	seen := map[string]bool{}
	for _, rep := range reports {
		seen[fmt.Sprintf("%s/%d", rep.AgentID, rep.Assignment)] = true
	}
	for _, rep := range p.takeReports() {
		if key := fmt.Sprintf("%s/%d", rep.AgentID, rep.Assignment); !seen[key] {
			seen[key] = true
			reports = append(reports, rep)
			injected = append(injected, false)
		}
	}
	if len(reports) == 0 {
		return tools.Result{Output: "没有正在运行的子智能体。"}, nil
	}
	return handOver(ctx, p, reports, injected)
}

// handOver 把"等待"拿到的结果交给主智能体：写进日志（标明是在等待里交的），记为已交付，发进度事件，
// 再拼成给模型看的文字。injected[i] 为 true 的结果已经在主智能体的对话里，只说明状态、不重复正文。
// 日志写不进去时返回错误：结果不能只交给模型，否则重启后重放不出同样的状态。
func handOver(ctx context.Context, p *agentPool, reports []session.AgentReportPayload, injected []bool) (tools.Result, error) {
	// 状态为"running"的结果不写日志：它没有结束，这次等待只是超时了。
	var fresh []session.AgentReportPayload
	for _, rep := range reports {
		if rep.Status != "running" {
			rep.ViaWait = true
			fresh = append(fresh, rep)
		}
	}
	// 超时仍在运行的没有被取走：它们的结果以后照常交给主智能体。
	p.waitReported(fresh)
	root := p.root
	for _, rep := range fresh {
		if _, werr := root.append(ctx, session.KindAgentReport, rep); werr != nil {
			return tools.Result{Output: "错误: " + werr.Error(), Err: fmt.Errorf("loop: 写入会话日志: %w", werr)}, nil
		}
		// 进度里同样记一笔：调用方从事件流里就能看到子智能体交了结果，不用去解析工具的输出。
		root.emit(ctx, events.TypeAgentReport, events.AgentReportPayload{Turn: root.turns, Agent: rep.AgentID, AgentName: rep.Name, Status: rep.Status})
	}
	var b strings.Builder
	for i, rep := range reports {
		if i > 0 {
			b.WriteString("\n\n")
		}
		if injected != nil && injected[i] {
			fmt.Fprintf(&b, "[子智能体 %s（%s）第 %d 个任务的结果已经在上面的对话里，状态：%s]\n", rep.Name, rep.AgentID, rep.Assignment, statusTextFor(rep.Status))
			continue
		}
		if rep.Status == "running" {
			fmt.Fprintf(&b, "[子智能体 %s（%s）的第 %d 个任务还在做，这次等待到时间了；它做完时结果会自动交给你，也可以稍后再等]\n", rep.Name, rep.AgentID, rep.Assignment)
			continue
		}
		b.WriteString(session.AgentReportMessage(rep))
	}
	return tools.Result{Output: b.String()}, nil
}

type closeArgs struct {
	Agent string `json:"agent"`
}

// closeTool 关闭一个子智能体。
type closeTool struct{}

func (closeTool) Spec() tools.Spec {
	return tools.Spec{
		Name: toolCloseAgent,
		Description: "关闭一个子智能体。它还在运行时，正在进行的这一轮会被中断，这次的结果不再交给你。" +
			"任务结束时其余的子智能体会自动关闭，所以只有不再需要某个子智能体时才调用它（例如它走错了方向）。",
		Parameters: json.RawMessage(`{"type":"object","properties":{` +
			`"agent":{"type":"string","description":"子智能体的标识"}` +
			`},"required":["agent"]}`),
	}
}

func (closeTool) Run(ctx context.Context, _ sandbox.Workspace, call tools.Call) (tools.Result, error) {
	p, err := poolFor(ctx)
	if err != nil {
		return tools.Result{Output: "错误: " + err.Error(), Err: err}, nil
	}
	var args closeArgs
	if err := decode(call.Args, &args); err != nil {
		return tools.Result{Output: "错误: " + err.Error(), Err: err}, nil
	}
	if strings.TrimSpace(args.Agent) == "" {
		err := errors.New("agent 不能为空")
		return tools.Result{Output: "错误: " + err.Error(), Err: err}, nil
	}
	text, err := p.close(strings.TrimSpace(args.Agent))
	if err != nil {
		return tools.Result{Output: "错误: " + err.Error(), Err: err}, nil
	}
	// 在日志里记下"这次任务的结果不用再交"：它是被主智能体主动关闭的，
	// 恢复运行时不要把它当成"中断了、结果未知"。
	if a := p.agent(args.Agent); a != nil {
		if _, werr := p.root.append(ctx, session.KindAgentReport, session.AgentReportPayload{
			AgentID: a.id, Name: a.name, Assignment: a.assign, Status: "cancelled", ViaWait: true,
		}); werr != nil {
			return tools.Result{Output: "错误: " + werr.Error(), Err: fmt.Errorf("loop: 写入会话日志: %w", werr)}, nil
		}
		p.waitReported([]session.AgentReportPayload{{AgentID: a.id, Assignment: a.assign}})
	}
	return tools.Result{Output: text}, nil
}

func decode(raw json.RawMessage, v any) error {
	if len(raw) == 0 {
		return errors.New("缺少参数")
	}
	if err := json.Unmarshal(raw, v); err != nil {
		return fmt.Errorf("参数格式不对: %w", err)
	}
	return nil
}

func statusTextFor(status string) string {
	switch status {
	case string(StatusCompleted):
		return "已完成"
	case "running":
		return "仍在运行"
	case "cancelled":
		return "被关闭"
	case session.StatusInterrupted:
		return "结果未知"
	}
	return "没有完成"
}

const (
	// maxAgentTaskRunes 是交给子智能体的任务说明（或发给它的一句话）最多多少个字符。
	maxAgentTaskRunes = 8000
	// maxAgentNameRunes 是子智能体的名字最多多少个字符。
	maxAgentNameRunes = 32
	// waitPollEvery 是等待子智能体期间，多久替主智能体查一次任务是否被取消。
	waitPollEvery = time.Second
	// defaultWaitTimeout 和 maxWaitTimeout 是等待子智能体结果的默认和最长等待时间。
	defaultWaitTimeout = 10 * time.Minute
	maxWaitTimeout     = 30 * time.Minute
)
