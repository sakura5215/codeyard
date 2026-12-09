package app

import (
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/sakura5215/codeyard/internal/harness/sandbox"
	"github.com/sakura5215/codeyard/internal/sandboxk8s"
)

// parseSelector 解析形如 "a=b,c=d" 的选择条件。
func parseSelector(raw string) map[string]string {
	out := map[string]string{}
	for _, pair := range strings.Split(raw, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(pair), "=")
		if ok && k != "" {
			out[k] = v
		}
	}
	return out
}

// sandboxBackend 按配置创建沙箱后端。
//
// SANDBOX=kubernetes 在 Kubernetes 的 pod 里执行，每个会话一个 pod 和一块存储卷，部署在集群上时使用。
//
//	配置：SANDBOX_IMAGE、SANDBOX_CPUS、SANDBOX_MEMORY 与 Docker 后端相同；SANDBOX_STORAGE_CLASS、SANDBOX_STORAGE_SIZE
//	指定存储卷；SANDBOX_NODE_SELECTOR 把任务 pod 安排到指定节点，形如 "role=sandbox,team=a"；
//	KUBECONFIG 和 SANDBOX_NAMESPACE 在集群外运行时使用。
//
// SANDBOX=local   在本机目录里执行，用于开发和测试。任务代码是不可信代码，生产环境不要用它。
// SANDBOX=docker（默认）在容器里执行：默认断网，去掉全部特权，限制进程数，以执行器自己的用户运行
// （Windows 上不指定用户时用镜像的默认用户；可以用 SANDBOX_USER 指定，形如 1000:1000）。
// 镜像取 SANDBOX_IMAGE，任务自己的镜像配置优先；SANDBOX_CPUS、SANDBOX_MEMORY 限制资源。
// 默认用 Docker：部署在集群上时由部署文件把 SANDBOX 设为 kubernetes。
func sandboxBackend(log *slog.Logger) (sandbox.Backend, error) {
	mode := env("SANDBOX", "docker")
	// 只有 Docker 和本地这两种后端的工作区在执行器所在的机器上：先建好放工作区的根目录。
	// Kubernetes 后端的工作区在存储卷上，执行器所在的机器上不需要任何目录（容器里也没有写权限）。
	var root string
	if mode == "docker" || mode == "local" {
		root = env("SANDBOX_ROOT", "./data/workspaces")
		if err := os.MkdirAll(root, 0o755); err != nil {
			return nil, fmt.Errorf("创建工作区根目录: %w", err)
		}
	} else if mode != "kubernetes" {
		return nil, fmt.Errorf("SANDBOX 只能是 kubernetes、docker 或 local，实际是 %q", mode)
	}
	switch mode {
	case "docker":
		image := env("SANDBOX_IMAGE", "codeyard-sandbox")
		log.Info("使用 Docker 沙箱", "image", image, "root", root)
		return sandbox.NewDockerBackend(sandbox.DockerOptions{
			Image: image, WorkDir: root,
			CPULimit: env("SANDBOX_CPUS", ""), MemoryLimit: env("SANDBOX_MEMORY", ""),
			UserID: env("SANDBOX_USER", ""),
		}), nil
	case "kubernetes":
		opts := sandboxk8s.Options{
			Image: env("SANDBOX_IMAGE", "codeyard-sandbox"), Namespace: env("SANDBOX_NAMESPACE", ""),
			Kubeconfig: env("KUBECONFIG", ""), CPUQuota: env("SANDBOX_CPUS", ""), MemoryLimit: env("SANDBOX_MEMORY", ""),
			StorageClass: env("SANDBOX_STORAGE_CLASS", ""), StorageSize: env("SANDBOX_STORAGE_SIZE", ""),
			NodeSelector: parseSelector(env("SANDBOX_NODE_SELECTOR", "")),
		}
		backend, err := sandboxk8s.New(opts)
		if err != nil {
			return nil, err
		}
		log.Info("使用 Kubernetes 沙箱", "image", opts.Image, "namespace", backend.Namespace())
		return backend, nil
	case "local":
		log.Warn("使用本地沙箱，任务代码直接在本机执行，只适用于开发环境", "root", root)
		return sandbox.NewLocalBackend(root), nil
	}
	return nil, fmt.Errorf("SANDBOX 只能是 kubernetes、docker 或 local，实际是 %q", mode)
}
