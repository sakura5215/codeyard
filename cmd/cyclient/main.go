// 命令 cyclient 是 CodeYard 的 gRPC 命令行客户端，用来调用接入层的 gRPC 接口。
//
// 它同时是 gRPC 调用方的参考实现：怎样带密钥、怎样提交任务、怎样按序号接着收进度事件、
// 怎样在会话里发消息、怎样按错误代码处理错误。
//
//	cyclient -addr 127.0.0.1:8081 -key <密钥> account
//	cyclient ... submit -instruction "写一个 README" [-repo 地址] [-model 模型] [-idem 幂等键]
//	cyclient ... get <任务>
//	cyclient ... cancel <任务>
//	cyclient ... watch <任务> [-after 已收到的序号]
//	cyclient ... send <任务> [-text "顺便加一个测试"] [-idem 幂等键]
//	cyclient ... session <会话>
//
// 地址和密钥也可以用环境变量 CY_ADDR、CY_KEY 给出。输出是 JSON，每个回答占一行。
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	pb "github.com/sakura5215/codeyard/gen/codeyard/v1"
)

const usage = "用法: cyclient [-addr 地址] [-key 密钥] account | submit | get | cancel | watch | send | session"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "cyclient:", describe(err))
		os.Exit(1)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// describe 把错误写成一句话。接口返回的错误带上状态码和错误代码，方便脚本判断。
func describe(err error) string {
	st, ok := status.FromError(err)
	if !ok {
		return err.Error()
	}
	return fmt.Sprintf("%s: %s", st.Code(), st.Message())
}

var printer = protojson.MarshalOptions{EmitUnpopulated: true}

// print 输出一个回答。
func print(out io.Writer, m proto.Message) error {
	raw, err := printer.Marshal(m)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, string(raw))
	return err
}

// run 解析参数并执行一个子命令。
func run(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("cyclient", flag.ContinueOnError)
	addr := fs.String("addr", envOr("CY_ADDR", "127.0.0.1:8081"), "接入层 gRPC 地址")
	key := fs.String("key", envOr("CY_KEY", ""), "调用密钥")
	if err := fs.Parse(args); err != nil {
		return err
	}
	rest := fs.Args()
	if len(rest) == 0 {
		return errors.New(usage)
	}
	// 一次连接，所有子命令共用。
	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := pb.NewCodeYardClient(conn)
	// 密钥放在 authorization 元数据里，与 HTTP 接口的 Authorization 头内容相同。
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+*key)
	// 子命令的标志：没有用到的子命令多定义几个标志不影响使用。
	sub := flag.NewFlagSet(rest[0], flag.ContinueOnError)
	instruction := sub.String("instruction", "", "任务指令")
	repo := sub.String("repo", "", "代码仓库地址")
	model := sub.String("model", "", "模型，不写时用平台的默认模型")
	idem := sub.String("idem", "", "幂等键：同一个键只会生效一次")
	text := sub.String("text", "", "要对会话说的话；会话空闲时不写就是“继续”")
	after := sub.Int64("after", 0, "已经收到的最后一个事件序号，从它的下一号开始收")
	if err := sub.Parse(rest[1:]); err != nil {
		return err
	}
	switch rest[0] {
	case "account":
		resp, err := client.GetAccount(ctx, &pb.GetAccountRequest{})
		return done(out, resp, err)

	case "submit":
		if *instruction == "" {
			return errors.New("请用 -instruction 给出任务指令")
		}
		resp, err := client.SubmitTasks(ctx, &pb.SubmitTasksRequest{
			Batch: &pb.BatchOptions{Model: *model},
			Tasks: []*pb.SubmitTaskInput{{Instruction: *instruction, RepoUrl: *repo, IdempotencyKey: *idem}},
		})
		return done(out, resp, err)

	case "get":
		resp, err := client.GetTask(ctx, &pb.GetTaskRequest{TaskId: sub.Arg(0)})
		return done(out, resp, err)

	case "cancel":
		resp, err := client.CancelTask(ctx, &pb.CancelTaskRequest{TaskId: sub.Arg(0)})
		return done(out, resp, err)

	case "watch":
		if sub.Arg(0) == "" {
			return errors.New("请给出要跟随的任务")
		}
		return watch(ctx, out, client, sub.Arg(0), *after)

	case "send":
		if sub.Arg(0) == "" {
			return errors.New("请给出会话里的任意一个任务")
		}
		resp, err := client.SendMessage(ctx, &pb.SendMessageRequest{TaskId: sub.Arg(0), Instruction: *text, IdempotencyKey: *idem})
		return done(out, resp, err)

	case "session":
		resp, err := client.GetSession(ctx, &pb.GetSessionRequest{SessionId: sub.Arg(0)})
		return done(out, resp, err)
	}
	return fmt.Errorf("不认识的子命令: %s", rest[0])
}

// done 输出一次调用的结果。
func done(out io.Writer, resp proto.Message, err error) error {
	if err != nil {
		return err
	}
	return print(out, resp)
}

// watch 接收一个任务的进度事件，每条事件输出一行，直到任务结束、事件全部发完。
// 中途断开时，把最后收到的事件序号作为 -after 传回来就能接着收。
func watch(ctx context.Context, out io.Writer, client pb.CodeYardClient, taskID string, after int64) error {
	stream, err := client.WatchEvents(ctx, &pb.WatchEventsRequest{TaskId: taskID, After: after})
	if err != nil {
		return err
	}
	for {
		ev, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			// 流正常结束：任务已经结束，事件也全部发完了。
			return nil
		}
		if err != nil {
			return err
		}
		if err := print(out, ev); err != nil {
			return err
		}
	}
}
