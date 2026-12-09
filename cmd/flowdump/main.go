// 命令 flowdump 把消息队列里的消息按到达顺序打印出来，用来看真实的消息流。
//
// 它用一个只在这台机器上存在的消费组，从头开始读三个主题（-from-nowest 则只读新消息），
// 每条消息打印一行：主题、分区、位置、分区键、内容摘要。
//
// 用法：go run ./cmd/flowdump -brokers 127.0.0.1:9092 [-newest] [-seconds 20]
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/sakura5215/codeyard/internal/events"
	"github.com/sakura5215/codeyard/internal/queue"
)

type printer struct {
	topic string
}

func main() {
	brokers := flag.String("brokers", "127.0.0.1:9092", "消息队列地址")
	newest := flag.Bool("newest", false, "只读启动之后新到的消息")
	seconds := flag.Int("seconds", 0, "运行多少秒后退出，0 表示一直运行")
	flag.Parse()
	addr := []string{*brokers}
	if err := queue.EnsureTopics(addr, queue.DefaultTopicSpecs, 1); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *seconds > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(*seconds)*time.Second)
		defer cancel()
	}
	group := queue.InstanceGroup("codeyard-flowdump")
	var c *queue.Consumer
	var err error
	if *newest {
		c, err = queue.NewLiveConsumer(addr, group, "flowdump")
	} else {
		c, err = queue.NewConsumer(addr, group, "flowdump")
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer c.Close()
	fmt.Println(time.Now().Format("15:04:05.000"), "== 开始读取消息流 ==")
	err = c.Run(ctx, queue.Topics, queue.HandlerFunc(func(_ context.Context, m queue.Message) error {
		p := printer{topic: m.Topic}
		fmt.Println(p.line(m))
		return nil
	}), queue.ConsumeOptions{MaxInFlight: 1, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func (p printer) line(m queue.Message) string {
	return fmt.Sprintf("%s  %-16s p%d@%-4d key=%-28s %s", time.Now().Format("15:04:05.000"), m.Topic, m.Partition, m.Offset, briefKey(m.Key), p.summary(m.Value))
}

func (p printer) summary(raw []byte) string {
	switch p.topic {
	case queue.TopicTasks:
		var m queue.TaskMessage
		if json.Unmarshal(raw, &m) == nil {
			return fmt.Sprintf("任务通知 task_id=%s", m.TaskID)
		}
	case queue.TopicUsage:
		var m queue.UsageMessage
		if json.Unmarshal(raw, &m) == nil {
			return fmt.Sprintf("用量 kind=%s turn=%d 输入=%d(缓存%d) 输出=%d event_id=%s", m.Kind, m.Turn, m.PromptTokens, m.CachedTokens, m.CompletionTokens, m.EventID)
		}
	case queue.TopicEvents:
		var ev events.Event
		if json.Unmarshal(raw, &ev) == nil {
			detail := ""
			switch ev.Type {
			case events.TypeTextDelta:
				var pl events.TextDeltaPayload
				_ = json.Unmarshal(ev.Payload, &pl)
				detail = fmt.Sprintf("第 %d 轮：%q", pl.Turn, pl.Delta)
			case events.TypeToolCalled:
				var pl events.ToolCalledPayload
				_ = json.Unmarshal(ev.Payload, &pl)
				detail = fmt.Sprintf("%s(%s)", pl.Name, string(pl.Args))
			case events.TypeToolFinished:
				var pl events.ToolFinishedPayload
				_ = json.Unmarshal(ev.Payload, &pl)
				detail = fmt.Sprintf("call=%s 用时=%s 输出=%q", pl.CallID, pl.Took.Round(time.Millisecond), pl.Output)
			case events.TypeRunFinished:
				var pl events.RunFinishedPayload
				_ = json.Unmarshal(ev.Payload, &pl)
				detail = fmt.Sprintf("%d 轮，最终回答：%q", pl.Turns, pl.Output)
			case events.TypeRunFailed:
				var pl events.RunFailedPayload
				_ = json.Unmarshal(ev.Payload, &pl)
				detail = fmt.Sprintf("出错结束，可以继续=%v：%s", pl.CanContinue, pl.Error)
			case events.TypeRunStopped:
				var pl events.RunStoppedPayload
				_ = json.Unmarshal(ev.Payload, &pl)
				detail = fmt.Sprintf("中途停下（%s），可以继续=%v：%s", pl.ReasonCode, pl.CanContinue, pl.Reason)
			case events.TypeMessageDelivered:
				var pl events.MessageDeliveredPayload
				_ = json.Unmarshal(ev.Payload, &pl)
				detail = fmt.Sprintf("用户中途发来的消息 %s 在第 %d 轮开始时交给模型", briefKey(pl.MessageID), pl.Turn)
			case events.TypeCreditsCharged:
				var pl events.CreditsChargedPayload
				_ = json.Unmarshal(ev.Payload, &pl)
				detail = fmt.Sprintf("第 %d 轮（%s）扣 %d 积分，剩余 %d", pl.Turn, pl.Kind, pl.Charged, pl.Available)
			default:
				var pl map[string]any
				_ = json.Unmarshal(ev.Payload, &pl)
				detail = fmt.Sprint(pl["turn"])
			}
			return fmt.Sprintf("进度 #%d %s %s", ev.Seq, ev.Type, detail)
		}
	}
	return string(raw)
}

func briefKey(k string) string {
	if k == "" {
		return "-"
	}
	if len(k) > 26 {
		return k[:8] + "…"
	}
	return k
}
