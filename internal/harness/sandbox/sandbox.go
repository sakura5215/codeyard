// Package sandbox 是 harness 执行代码的环境。
//
// 所有文件操作和进程操作都走 Workspace 接口，工具代码不直接调用操作系统的文件接口。
// 这样同一个套工具既能跑在本地目录（开发与测试），也能跑在 Docker 容器里（生产）。
package sandbox

import (
	"context"
	"errors"
	"time"
)

// 网络策略的取值。
const (
	// NetworkNone 表示断网，是默认档。
	NetworkNone = "none"
	// NetworkAllowlist 表示只放行白名单域名，需要配合网络代理，尚未接入。
	NetworkAllowlist = "allowlist"
)

// NetworkPolicy 是沙箱的出网策略。
type NetworkPolicy struct {
	Mode         string
	AllowedHosts []string
}

// DeliverSpec 是把任务的改动交付出去的参数。
type DeliverSpec struct {
	// Branch 是交付分支的名字：从工作区当前状态切出、推送到克隆来源的仓库。
	Branch string
	// Token 是推送用的凭据，只用于 git 命令内部，不会进入模型可见的上下文。
	Token string
	// Message 是交付提交的说明。
	Message string
}

// DeliverResult 是交付的结果。
type DeliverResult struct {
	// Changed 为 false 表示工作区没有任何改动：不提交也不推送，无需创建合并请求。
	Changed bool
	// Commit 是交付提交的版本号；Changed 为 false 时为空。
	Commit string
	// Branch 是实际推送的分支名（等于 DeliverSpec.Branch）。
	Branch string
}

// WorkspaceSpec 是为一个任务准备工作环境的参数。
type WorkspaceSpec struct {
	// RepoURL 为空时创建一个空目录。
	RepoURL    string
	BaseBranch string
	// Token 是拉取仓库用的凭据，只用于 git，不会进入模型可见的上下文。
	Token string
	// Branch 是任务使用的分支名，为空时由实现生成。
	Branch  string
	Image   string
	Network NetworkPolicy
}

// RunOptions 是执行一条命令的参数。
type RunOptions struct {
	// Timeout 为 0 时表示 120 秒。
	Timeout time.Duration
	// WorkDir 是相对工作区根目录的路径，为空表示根目录。
	WorkDir string
	Env     map[string]string
}

// RunOutput 是一条命令的执行结果。
type RunOutput struct {
	Stdout    string
	Stderr    string
	ExitCode  int
	Truncated bool
	// Duration 是命令实际运行的时间。
	Duration time.Duration
}

// FileInfo 是目录里的一项。
type FileInfo struct {
	Name  string
	IsDir bool
	Size  int64
}

// ErrTimeout 表示命令运行超时，已被终止。
var ErrTimeout = errors.New("sandbox: 命令运行超时")

// ErrClosed 表示工作区已经关闭。
var ErrClosed = errors.New("sandbox: 工作区已关闭")

// Workspace 是一个任务的工作环境。
//
// 路径参数都是相对工作区根目录的路径，不允许逃出根目录。
type Workspace interface {
	// Run 在工作区里执行一条 shell 命令。
	Run(ctx context.Context, cmd string, opts RunOptions) (RunOutput, error)
	ReadFile(ctx context.Context, path string) ([]byte, error)
	WriteFile(ctx context.Context, path string, content []byte) error
	// Delete 删除一个文件，文件不存在时返回错误。
	Delete(ctx context.Context, path string) error
	ListDir(ctx context.Context, path string) ([]FileInfo, error)
	// HeadCommit 返回工作区当前的代码版本号，用来记进会话日志。
	HeadCommit(ctx context.Context) (string, error)
	// Deliver 把任务对工作区的改动提交并推送到克隆来源的仓库。
	//
	// 它在宿主机上执行（克隆本来就在宿主机完成，工作区目录也在宿主机磁盘上），
	// 不经过容器、不给模型开任何网络出口：模型自己推不了代码，只有平台在任务结束后交付。
	// 推送和建合并请求的网络访问都发生在宿主机的平台代码里。
	// 工作区没有改动时不提交不推送，返回 Changed 为 false 的结果。
	Deliver(ctx context.Context, spec DeliverSpec) (DeliverResult, error)
	// Reused 为 true 表示这个工作区是之前运行留下的，里面的文件保持上次结束时的状态。
	// Prepare 发现同一个会话的工作区目录还在时直接沿用它，不重新拉取代码，
	// 这样任务恢复运行或用户接着上一次的结果继续时，之前对文件做的修改都还在。
	Reused() bool
	// Release 结束这次运行，但保留工作区里的文件：同一会话之后的任务还要接着用。
	// 它只释放运行期间占用的资源（比如容器）。可以重复调用。
	Release(ctx context.Context) error
	// Close 释放工作区占用的全部资源并删除工作区里的文件，可以重复调用。
	Close(ctx context.Context) error
}

// Backend 创建工作区。
type Backend interface {
	Name() string
	Prepare(ctx context.Context, taskID string, spec WorkspaceSpec) (Workspace, error)
}

// Cleaner 由能清理残留工作区的后端实现。
//
// worker 进程崩溃时来不及关闭工作区，目录（和容器）会留在磁盘上；
// 任务结束后工作区也要保留一段时间，供同一会话之后的任务接着用。
// isStale 判断一个会话的工作区是否已经没用，Sweep 删除没用的，返回清理的数量。
type Cleaner interface {
	Sweep(ctx context.Context, isStale func(taskID string) bool) (int, error)
}

// outputLimit 是一条命令输出的最大保留字节数，超出部分丢弃。
const outputLimit = 64 * 1024

// limitedBuffer 最多保留 max 字节，其余丢弃。
type limitedBuffer struct {
	buf       []byte
	max       int
	truncated bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	remain := b.max - len(b.buf)
	if remain < len(p) {
		b.truncated = true
		b.buf = append(b.buf, p[:max(remain, 0)]...)
		return len(p), nil
	}
	b.buf = append(b.buf, p...)
	return len(p), nil
}

func (b *limitedBuffer) String() string { return string(b.buf) }

func defaultTimeout(t time.Duration) time.Duration {
	if t <= 0 {
		return 120 * time.Second
	}
	return t
}
