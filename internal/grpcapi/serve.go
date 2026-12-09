package grpcapi

// 本文件组装并运行 gRPC 服务：注册业务服务、健康检查和反射服务，处理启动和退出。

import (
	"context"
	"log/slog"
	"net"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"

	pb "github.com/sakura5215/codeyard/gen/codeyard/v1"
	"github.com/sakura5215/codeyard/internal/api"
)

const (
	// maxRecvMsgSize 是一次请求的最大长度。一个批次最多 500 个任务、每个任务的指令最多 64KB，
	// 按合法请求可能达到的最大长度留出余量。
	maxRecvMsgSize = 40 << 20
	// gracePeriod 是退出时等待进行中的调用结束的时间；超过之后强制断开。
	gracePeriod = 10 * time.Second
	// healthInterval 是两次健康检查之间的间隔。
	healthInterval = 10 * time.Second
)

// Options 是启动 gRPC 服务的参数。
type Options struct {
	// Reflection 表示注册反射服务，让 grpcurl 这类工具不拿到接口定义文件也能调用。
	Reflection bool
}

// New 组装 gRPC 服务。调用方负责在它上面调用 Serve。
func New(core *api.Server, log *slog.Logger, opts Options) (*Server, *grpc.Server) {
	if log == nil {
		log = slog.Default()
	}
	s := &Server{core: core, log: log, health: health.NewServer()}
	s.services = []string{serviceCodeYard}
	options := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(maxRecvMsgSize),
		// 服务器定时向空闲的连接发保活帧，及时清掉已经断掉的对端；15 分钟没有调用的连接由服务器关闭。
		grpc.KeepaliveParams(keepalive.ServerParameters{MaxConnectionIdle: 15 * time.Minute, Time: 2 * time.Minute, Timeout: 20 * time.Second}),
		s.unaryInterceptors(),
		s.streamInterceptors(),
	}
	gs := grpc.NewServer(options...)
	pb.RegisterCodeYardServer(gs, s)
	if core.AdminEnabled() {
		// 没有配置管理口令时，管理服务不注册：调用它会得到"未实现"。
		pb.RegisterAdminServer(gs, s)
		s.services = append(s.services, serviceAdmin)
	}
	healthpb.RegisterHealthServer(gs, s.health)
	if opts.Reflection {
		reflection.Register(gs)
	}
	return s, gs
}

// WatchHealth 定期检查数据库能不能连上，并把结果报告给健康检查服务。
// 数据库连不上时，各个服务报告 NOT_SERVING，部署环境据此不再把请求转给这个实例。
// 它一直运行到 ctx 被取消。
func (s *Server) WatchHealth(ctx context.Context) {
	s.checkHealth(ctx)
	ticker := time.NewTicker(healthInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.checkHealth(ctx)
		}
	}
}

func (s *Server) checkHealth(ctx context.Context) {
	st := healthpb.HealthCheckResponse_SERVING
	if err := s.core.Ping(ctx); err != nil {
		st = healthpb.HealthCheckResponse_NOT_SERVING
		s.log.WarnContext(ctx, "健康检查：数据库不可用", "err", err)
	}
	s.health.SetServingStatus("", st)
	for _, name := range s.services {
		s.health.SetServingStatus(name, st)
	}
}

// Serve 在 addr 上提供 gRPC 接口，一直运行到 ctx 被取消。
//
// 退出时先停止接收新调用，给进行中的调用最多 gracePeriod 的时间结束（正在跟随的事件流随之结束），
// 超时之后强制断开剩下的连接。
func Serve(ctx context.Context, addr string, core *api.Server, log *slog.Logger, opts Options) error {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	s, gs := New(core, log, opts)
	healthCtx, stopHealth := context.WithCancel(ctx)
	defer stopHealth()
	go s.WatchHealth(healthCtx)

	errCh := make(chan error, 1)
	go func() { errCh <- gs.Serve(lis) }()
	if log != nil {
		log.Info("gRPC 接口已启动", "addr", addr)
	}
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}
	stopped := make(chan struct{})
	go func() {
		gs.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(gracePeriod):
		gs.Stop()
	}
	return nil
}
