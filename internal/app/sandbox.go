package app

import (
	"fmt"
	"log/slog"
	"os"

	"github.com/sakura5215/codeyard/internal/harness/sandbox"
)

// sandboxBackend 按配置创建沙箱后端。
//
// SANDBOX=local   在本机目录里执行，用于开发和测试。任务代码是不可信代码，生产环境不要用它。
// SANDBOX=docker（默认）在容器里执行：默认断网，去掉全部特权，限制进程数，以执行器自己的用户运行
// （Windows 上不指定用户时用镜像的默认用户；可以用 SANDBOX_USER 指定，形如 1000:1000）。
// 镜像取 SANDBOX_IMAGE，任务自己的镜像配置优先；SANDBOX_CPUS、SANDBOX_MEMORY 限制资源。
func sandboxBackend(log *slog.Logger) (sandbox.Backend, error) {
	root := env("SANDBOX_ROOT", "./data/workspaces")
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, fmt.Errorf("创建工作区根目录: %w", err)
	}
	// 默认用 Docker：忘了配置时任务跑在容器里，而不是直接跑在执行器所在的机器上。
	switch env("SANDBOX", "docker") {
	case "docker":
		image := env("SANDBOX_IMAGE", "codeyard-sandbox")
		log.Info("使用 Docker 沙箱", "image", image, "root", root)
		return sandbox.NewDockerBackend(sandbox.DockerOptions{
			Image: image, WorkDir: root,
			CPULimit: env("SANDBOX_CPUS", ""), MemoryLimit: env("SANDBOX_MEMORY", ""),
			UserID: env("SANDBOX_USER", ""),
		}), nil
	case "local":
		log.Warn("使用本地沙箱，任务代码直接在本机执行，只适用于开发环境", "root", root)
		return sandbox.NewLocalBackend(root), nil
	}
	return nil, fmt.Errorf("SANDBOX 只能是 local 或 docker，实际是 %q", env("SANDBOX", ""))
}
