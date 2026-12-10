// Package queue 是 CodeYard 的消息队列封装，底层是 Kafka。
//
// 一共三个主题，三类消息：
//   - 任务消息：只当通知。worker 收到后以数据库台账为准去领取任务，所以重复投递不会重复执行。
//   - 进度事件：harness 在运行过程中发出的事件，按任务 ID 分区，同一个任务的事件严格有序。
//   - 用量事件：每一轮模型请求的 token 用量，计费进程据此写账本。
//
// 生产端开启幂等发送：每条消息带序号，上一条没写成功时下一条会被拒绝，所以同一分区里的消息
// 既不会重复也不会乱序。代价是必须等所有副本确认，三个主题统一用这个级别。
package queue

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/sakura5215/codeyard/internal/store"
)

// 主题名。
const (
	// TopicTasks 是任务通知。不带分区键，消息轮流分摊到各个分区，让 worker 均匀领取。
	TopicTasks = "codeyard-tasks"
	// TopicEvents 是进度事件。分区键是任务 ID，保留 7 天。
	TopicEvents = "codeyard-events"
	// TopicUsage 是用量事件。分区键是租户 ID，保留 30 天。
	TopicUsage = "codeyard-usage"
)

// Topics 列出全部主题。
var Topics = []string{TopicTasks, TopicEvents, TopicUsage}

// TopicSpec 说明一个主题的分区数和保留时间。启动时按它创建缺失的主题。
type TopicSpec struct {
	Partitions int32
	// Retention 是消息的保留时间，到期后整段删除。
	Retention time.Duration
}

// DefaultTopicSpecs 是三个主题的默认配置。
//
// 任务主题的分区数决定了最大的 worker 并行度，所以给得比当前的 worker 数多。
// 进度事件里文字片段很多但丢了不影响结果，保留 7 天够回放；用量事件关系计费，保留 30 天方便对账。
var DefaultTopicSpecs = map[string]TopicSpec{
	TopicTasks:  {Partitions: 12, Retention: 24 * time.Hour},
	TopicEvents: {Partitions: 12, Retention: 7 * 24 * time.Hour},
	TopicUsage:  {Partitions: 12, Retention: 30 * 24 * time.Hour},
}

// TaskMessage 是任务通知。它只说明"有任务可以领取了"，任务的内容以数据库为准。
type TaskMessage struct {
	Version    int       `json:"version"`
	TaskID     store.ID  `json:"task_id"`
	TenantID   store.ID  `json:"tenant_id"`
	EnqueuedAt time.Time `json:"enqueued_at"`
}

// UsageKind 说明一次用量来自哪类请求，取值与 store.UsageKind 一致。
type UsageKind string

const (
	UsageModel      UsageKind = "model"
	UsageCompaction UsageKind = "compaction"
)

// UsageMessage 是一次模型请求的 token 用量。
//
// EventID 由任务、请求类型和轮数拼出来，是确定的：同一个事件不管被投递多少次，
// 计费进程写入账本时都只写一行。
type UsageMessage struct {
	Version  int       `json:"version"`
	EventID  string    `json:"event_id"`
	TaskID   store.ID  `json:"task_id"`
	TenantID store.ID  `json:"tenant_id"`
	Turn     int       `json:"turn"`
	Kind     UsageKind `json:"kind"`
	// Agent 是发出这次请求的子智能体的标识；主智能体的请求为空。
	Agent            string    `json:"agent,omitempty"`
	Model            string    `json:"model"`
	PromptTokens     int64     `json:"prompt_tokens"`
	CompletionTokens int64     `json:"completion_tokens"`
	CachedTokens     int64     `json:"cached_tokens"`
	ReasoningTokens  int64     `json:"reasoning_tokens"`
	OccurredAt       time.Time `json:"occurred_at"`
}

// NewUsageMessage 由一次用量拼出用量消息，事件标识在这里生成。
func NewUsageMessage(taskID, tenantID store.ID, kind UsageKind, turn int, model string, u store.Usage, at time.Time) UsageMessage {
	return NewAgentUsageMessage(taskID, tenantID, kind, turn, "", model, u, at)
}

// NewAgentUsageMessage 和 NewUsageMessage 相同，只是这次请求由子智能体发出，agent 是它的标识。
func NewAgentUsageMessage(taskID, tenantID store.ID, kind UsageKind, turn int, agent, model string, u store.Usage, at time.Time) UsageMessage {
	return UsageMessage{
		Version: 1, EventID: store.UsageEventID(taskID, store.UsageKind(kind), turn, agent),
		TaskID: taskID, TenantID: tenantID, Turn: turn, Kind: kind, Agent: agent, Model: model,
		PromptTokens: u.PromptTokens, CompletionTokens: u.CompletionTokens, CachedTokens: u.CachedTokens, ReasoningTokens: u.ReasoningTokens,
		OccurredAt: at,
	}
}

// DecodeTask 把一条任务消息的字节解析出来。
func DecodeTask(b []byte) (TaskMessage, error) {
	var m TaskMessage
	if err := json.Unmarshal(b, &m); err != nil {
		return m, fmt.Errorf("queue: 解析任务消息: %w", err)
	}
	if m.TaskID == "" {
		return m, fmt.Errorf("queue: 任务消息缺少任务标识")
	}
	return m, nil
}

// DecodeUsage 把一条用量消息的字节解析出来。
func DecodeUsage(b []byte) (UsageMessage, error) {
	var m UsageMessage
	if err := json.Unmarshal(b, &m); err != nil {
		return m, fmt.Errorf("queue: 解析用量消息: %w", err)
	}
	if m.TaskID == "" || m.EventID == "" {
		return m, fmt.Errorf("queue: 用量消息缺少任务标识或事件标识")
	}
	return m, nil
}
