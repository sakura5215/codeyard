// Package sandboxk8s 在 Kubernetes 的 pod 里执行命令，是部署在 Kubernetes 上时 worker 使用的沙箱后端。
//
// 每个会话有一个自己的 pod 和一块自己的存储卷。执行器不直接接触文件和进程，
// 它通过 Kubernetes 的接口在 pod 里执行命令：执行命令、读写文件、列出目录、读取代码版本都是这样做的。
//
// 这样做的原因：
//   - 执行器所在的节点上不需要有 docker 命令，只有 containerd 的节点也能用。
//   - 工作区在会话自己的存储卷上，不在执行器所在的机器上。同一个会话的前后两个任务
//     可以由不同的执行器、在不同的节点上执行，文件照常接着上一次的。
//   - 隔离由 Kubernetes 完成：每个会话一个 pod，不带任何能访问平台的凭据。
//
// pod 的生命周期跟着任务走：任务开始时启动（存储卷已经在的就直接挂上），
// 任务结束时删除 pod、保留存储卷；超过保留期没有人再用时，连同存储卷一起删除（见 Sweep）。
//
// 两点和 Docker 后端不同，部署时要满足：
//   - 断网靠网络策略对象，集群的网络组件必须支持并执行网络策略（Calico、Cilium）；
//     本文件在 pod 上打的标签 codeyard.dev/sandbox=true 就是给网络策略选 pod 用的。
//   - 进程数上限是节点级的设置（kubelet 的 podPidsLimit），不能按 pod 设置。
package sandboxk8s

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/sakura5215/codeyard/internal/harness/sandbox"
)

// Options 是 Kubernetes 后端的参数。
type Options struct {
	// Image 是任务 pod 的默认镜像，任务自己的配置优先。
	Image string
	// Namespace 是任务 pod 所在的命名空间。为空时：集群内取执行器自己所在的命名空间，集群外取当前上下文的命名空间。
	Namespace string
	// Kubeconfig 是集群配置文件的路径。为空时：集群内用内置的服务账号，集群外按默认规则寻找配置文件。
	Kubeconfig string
	// CPUQuota 形如 "2"，MemoryLimit 形如 "2g"，为空时不限制。
	CPUQuota    string
	MemoryLimit string
	// StorageClass 是存储卷使用的存储类型，为空时用集群的默认类型。
	StorageClass string
	// StorageSize 是每个会话存储卷的大小，默认 10Gi。
	StorageSize string
	// NodeSelector 把任务 pod 安排到指定的节点上，比如专门留给任务的节点。为空时不限制。
	NodeSelector map[string]string
}

// 默认值。
const (
	defaultStorageSize = "10Gi"
	// sandboxUser 是任务 pod 里运行命令的用户。
	sandboxUser = 1000
	// podTimeout 是等待任务 pod 启动的最长时间，包括拉取镜像的时间。
	podTimeout = 10 * time.Minute
	// controlTimeout 是一次 Kubernetes 接口调用的最长等待时间。
	controlTimeout = 60 * time.Second
	// fileTimeout 是一次文件操作的最长时间。
	fileTimeout = 30 * time.Second
)

// 标签。网络策略、权限和清理都靠它们找到任务 pod 和存储卷。
const (
	labelName    = "app.kubernetes.io/name"
	labelSandbox = "codeyard.dev/sandbox"
	labelSession = "codeyard.dev/session"
	sandboxName  = "codeyard-sandbox"

	containerName = "sandbox"
	// ownerContainer 是把存储卷交给任务用户的初始化容器；checkoutContainer 是拉取仓库的初始化容器。
	ownerContainer    = "owner"
	checkoutContainer = "checkout"
	workspaceDir      = "/workspace"
)

// errOutside 表示要访问的路径在工作区之外。
var errOutside = errors.New("sandbox: 不允许访问工作区之外的路径")

// Backend 在 Kubernetes 的 pod 里执行命令。
type Backend struct {
	client kubernetes.Interface
	config *rest.Config
	ns     string
	opts   Options
}

// New 创建 Kubernetes 后端并连接集群。
func New(opts Options) (*Backend, error) {
	config, ns, err := connect(opts)
	if err != nil {
		return nil, err
	}
	if opts.Namespace != "" {
		ns = opts.Namespace
	}
	// 接口调用不能无限等待：集群没有响应时，任务应以失败结束，而不是让执行器卡住。
	config.Timeout = controlTimeout
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("sandbox: 创建 Kubernetes 客户端: %w", err)
	}
	return &Backend{client: client, config: config, ns: ns, opts: opts}, nil
}

// connect 读取集群配置，返回配置和默认的命名空间。
func connect(opts Options) (*rest.Config, string, error) {
	if opts.Kubeconfig != "" {
		config, err := clientcmd.BuildConfigFromFlags("", opts.Kubeconfig)
		if err != nil {
			return nil, "", fmt.Errorf("sandbox: 读取集群配置 %s: %w", opts.Kubeconfig, err)
		}
		return config, "default", nil
	}
	if config, err := rest.InClusterConfig(); err == nil {
		// 集群内：执行器所在的命名空间由集群写在固定的文件里。
		ns := "default"
		if data, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace"); err == nil {
			ns = strings.TrimSpace(string(data))
		}
		return config, ns, nil
	}
	// 集群外：按默认规则寻找配置文件（~/.kube/config，或环境变量 KUBECONFIG 指定的文件）。
	loader := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(clientcmd.NewDefaultClientConfigLoadingRules(), &clientcmd.ConfigOverrides{})
	config, err := loader.ClientConfig()
	if err != nil {
		return nil, "", fmt.Errorf("sandbox: 读取集群配置（集群内运行不需要配置文件，集群外需要 kubeconfig）: %w", err)
	}
	ns, _, _ := loader.Namespace()
	if ns == "" {
		ns = "default"
	}
	return config, ns, nil
}

// Name 实现 sandbox.Backend。
func (b *Backend) Name() string { return "kubernetes" }

// Namespace 返回任务 pod 所在的命名空间。
func (b *Backend) Namespace() string { return b.ns }

// objectName 返回一个会话的存储卷和 pod 的名字。
//
// 名字必须是小写的域名格式，会话标识里有大写字母，所以用它的散列值：同样长度的名字，不同的会话不会撞名。
// 会话标识原样记在标签里，清理时按标签读回来。
func objectName(sessionID string) string {
	sum := sha256.Sum256([]byte(sessionID))
	return "cy-ws-" + hex.EncodeToString(sum[:])[:20]
}

// labels 返回任务 pod 和存储卷上的标签。
func labels(sessionID string) map[string]string {
	return map[string]string{labelName: sandboxName, labelSandbox: "true", labelSession: sessionID}
}

// selector 是选中全部任务 pod 和存储卷的标签条件。
func selector() string {
	return labelName + "=" + sandboxName
}

// Prepare 实现 sandbox.Backend。
//
// 会话的存储卷已经在时，直接在它上面启动 pod，里面的文件保持上一次结束时的状态。
// 任务结束时只删除 pod、保留存储卷，所以同一个会话的下一个任务可以这样接着做。
func (b *Backend) Prepare(ctx context.Context, taskID string, spec sandbox.WorkspaceSpec) (sandbox.Workspace, error) {
	if spec.Network.Mode == sandbox.NetworkAllowlist && len(spec.Network.AllowedHosts) > 0 {
		return nil, fmt.Errorf("sandbox: 网络白名单尚未接入")
	}
	image := spec.Image
	if image == "" {
		image = b.opts.Image
	}
	if image == "" {
		return nil, fmt.Errorf("sandbox: 未指定任务镜像")
	}
	name := objectName(taskID)
	volumes := b.client.CoreV1().PersistentVolumeClaims(b.ns)
	pods := b.client.CoreV1().Pods(b.ns)

	// 第一步：存储卷。已经存在说明之前的任务在上面留下过文件。
	_, err := volumes.Get(ctx, name, metav1.GetOptions{})
	reused := err == nil
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("sandbox: 查看会话的存储卷: %w", err)
	}
	if !reused {
		size := b.opts.StorageSize
		if size == "" {
			size = defaultStorageSize
		}
		quantity, qerr := resource.ParseQuantity(size)
		if qerr != nil {
			return nil, fmt.Errorf("sandbox: 存储卷大小 %s 无效: %w", size, qerr)
		}
		volume := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels(taskID)},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: quantity}},
			},
		}
		if b.opts.StorageClass != "" {
			volume.Spec.StorageClassName = &b.opts.StorageClass
		}
		_, err = volumes.Create(ctx, volume, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			reused = true
		} else if err != nil {
			return nil, fmt.Errorf("sandbox: 创建会话的存储卷: %w", err)
		}
	}

	// 第二步：拉取仓库用的凭据。它只给拉取仓库的那一步使用：放在一个单独的对象里，
	// 不写进 pod 的定义，也不进入任务程序所在的容器。
	secretName := ""
	if !reused && spec.RepoURL != "" && spec.Token != "" {
		secretName = name + "-git"
		authed, aerr := withToken(spec.RepoURL, spec.Token)
		if aerr != nil {
			return nil, aerr
		}
		_, err := b.client.CoreV1().Secrets(b.ns).Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: secretName, Labels: labels(taskID)},
			StringData: map[string]string{"url": authed},
		}, metav1.CreateOptions{})
		if err != nil && !apierrors.IsAlreadyExists(err) {
			return nil, fmt.Errorf("sandbox: 保存拉取仓库用的凭据: %w", err)
		}
	}
	w := &workspace{b: b, name: name, session: taskID, reused: reused}
	// 启动失败时清掉这次新建的东西；存储卷是之前的任务留下时，它要保留。
	started := false
	defer func() {
		if !started {
			w.dropPod(ctx)
			if !reused {
				b.dropVolume(ctx, name)
			}
			if secretName != "" {
				_ = b.client.CoreV1().Secrets(b.ns).Delete(context.WithoutCancel(ctx), secretName, metav1.DeleteOptions{})
			}
		}
	}()

	// 第三步：pod。上一个任务结束时已经把它删掉，这里重新启动；
	// 执行器崩溃时会留下还在运行的 pod，直接接着用。
	pod, err := pods.Get(ctx, name, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("sandbox: 查看会话的任务 pod: %w", err)
	}
	if apierrors.IsNotFound(err) || pod.DeletionTimestamp != nil {
		// 上一个 pod 还在删除中时等它删完：同名对象不能同时存在两个。
		if pod != nil && pod.DeletionTimestamp != nil {
			if err := wait.PollUntilContextCancel(ctx, 300*time.Millisecond, true, func(ctx context.Context) (bool, error) {
				_, err := pods.Get(ctx, name, metav1.GetOptions{})
				return apierrors.IsNotFound(err), nil
			}); err != nil {
				return nil, fmt.Errorf("sandbox: 等待上一个任务 pod 删除: %w", err)
			}
		}
		pod, err = pods.Create(ctx, b.podSpec(name, taskID, image, spec, secretName), metav1.CreateOptions{})
		if err != nil {
			return nil, fmt.Errorf("sandbox: 启动任务 pod: %w", err)
		}
	}
	// 第四步：等任务程序所在的容器运行起来。拉取仓库那一步失败时，带着它的输出报错。
	if err := b.waitRunning(ctx, pod.Name); err != nil {
		return nil, err
	}
	// 凭据只在拉取仓库时需要，用完就删。
	if secretName != "" {
		_ = b.client.CoreV1().Secrets(b.ns).Delete(ctx, secretName, metav1.DeleteOptions{})
	}
	started = true
	return w, nil
}

// podSpec 是任务 pod 的定义。
func (b *Backend) podSpec(name, sessionID, image string, spec sandbox.WorkspaceSpec, secretName string) *corev1.Pod {
	quantity := limitQuantity
	limits := corev1.ResourceList{}
	requests := corev1.ResourceList{
		// 申请量取得小：一个节点上可以同时放很多空闲的任务 pod。任务用起来之后最多用到上限。
		corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("128Mi"),
	}
	if q, ok := quantity(b.opts.CPUQuota); ok {
		limits[corev1.ResourceCPU] = q
		if q.Cmp(*requests.Cpu()) < 0 {
			requests[corev1.ResourceCPU] = q
		}
	}
	if q, ok := quantity(b.opts.MemoryLimit); ok {
		limits[corev1.ResourceMemory] = q
		if q.Cmp(*requests.Memory()) < 0 {
			requests[corev1.ResourceMemory] = q
		}
	}
	noPrivilege := &corev1.SecurityContext{
		AllowPrivilegeEscalation: ptr(false),
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
		SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
	volumeMount := corev1.VolumeMount{Name: "workspace", MountPath: workspaceDir}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels(sessionID)},
		Spec: corev1.PodSpec{
			RestartPolicy:                corev1.RestartPolicyNever,
			AutomountServiceAccountToken: ptr(false),
			// 任务结束时不需要等 pod 里的程序自己退出。
			TerminationGracePeriodSeconds: ptr(int64(2)),
			SecurityContext: &corev1.PodSecurityContext{
				RunAsUser:    ptr(int64(sandboxUser)),
				RunAsGroup:   ptr(int64(sandboxUser)),
				RunAsNonRoot: ptr(true),
				// 存储卷对整个用户组可写：任务以这个用户在里面读写文件。
				FSGroup: ptr(int64(sandboxUser)),
			},
			Containers: []corev1.Container{{
				Name:         containerName,
				Image:        image,
				Command:      []string{"/bin/sh", "-c", mainScript},
				WorkingDir:   workspaceDir,
				VolumeMounts: []corev1.VolumeMount{volumeMount},
				// 主目录放在可写的临时目录里：git 要往主目录里写配置。
				Env:             []corev1.EnvVar{{Name: "HOME", Value: "/tmp"}, {Name: "GIT_TERMINAL_PROMPT", Value: "0"}},
				Resources:       corev1.ResourceRequirements{Requests: requests, Limits: limits},
				SecurityContext: noPrivilege,
				// 镜像在本集群里已经预先放好时不重复拉取；镜像不在时才去仓库拉取。
				ImagePullPolicy: corev1.PullIfNotPresent,
			}},
			Volumes: []corev1.Volume{{Name: "workspace", VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: name},
			}}},
		},
	}
	if len(b.opts.NodeSelector) > 0 {
		pod.Spec.NodeSelector = b.opts.NodeSelector
	}
	// 第一个初始化容器：把存储卷的根目录交给任务用户。
	//
	// 新建的存储卷属于 root。Kubernetes 的 fsGroup 只把它的组改成任务用户所在的组，所有者还是 root；
	// git 会拒绝使用"所有者不是当前用户"的目录（它把这种情况当成别人放的仓库），模型在工作区里提交代码就会失败。
	// 改所有者需要特权，任务程序所在的容器没有；所以单独用这一步做：以 root 运行，只保留"改所有者"这一项特权，
	// 改完就结束。它只碰存储卷的根目录，不碰里面的文件（里面的文件都是任务用户自己写的）。
	pod.Spec.InitContainers = []corev1.Container{{
		Name:  ownerContainer,
		Image: image,
		// 目录在这个容器里的路径与任务容器相同。
		Command:         []string{"/bin/sh", "-c", ownerScript},
		VolumeMounts:    []corev1.VolumeMount{volumeMount},
		ImagePullPolicy: corev1.PullIfNotPresent,
		SecurityContext: &corev1.SecurityContext{
			RunAsUser:                ptr(int64(0)),
			RunAsNonRoot:             ptr(false),
			AllowPrivilegeEscalation: ptr(false),
			Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}, Add: []corev1.Capability{"CHOWN"}},
			SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
	}}
	if secretName != "" {
		// 拉取仓库单独放在一个初始化容器里：它在任务程序所在的容器之前运行，运行完就结束。
		// 凭据只出现在这一个容器的环境变量里，任务程序所在的容器看不到它。
		pod.Spec.InitContainers = append(pod.Spec.InitContainers, corev1.Container{
			Name:            checkoutContainer,
			Image:           image,
			Command:         []string{"/bin/sh", "-c", checkoutScript},
			WorkingDir:      "/tmp",
			VolumeMounts:    []corev1.VolumeMount{volumeMount},
			SecurityContext: noPrivilege,
			Env: []corev1.EnvVar{
				{Name: "HOME", Value: "/tmp"}, {Name: "GIT_TERMINAL_PROMPT", Value: "0"},
				{Name: "REPO_URL", Value: spec.RepoURL},
				{Name: "BASE_BRANCH", Value: spec.BaseBranch},
				{Name: "BRANCH", Value: branchName(spec.Branch)},
				{Name: "GIT_URL", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: secretName}, Key: "url",
				}}},
			},
			ImagePullPolicy: corev1.PullIfNotPresent,
		})
	}
	return pod
}

// limitQuantity 把资源上限换成 Kubernetes 认可的写法。
//
// 写法与 Docker 后端一致：CPU 直接写个数（"2"），内存可以带单位（"2g"、"512m"，按 1024 进位）。
// Kubernetes 自己的写法（"500m"、"2Gi"）原样接受。写得不合法时不设上限，由调用方决定是否报错。
func limitQuantity(v string) (resource.Quantity, bool) {
	if v == "" {
		return resource.Quantity{}, false
	}
	if q, err := resource.ParseQuantity(v); err == nil {
		return q, true
	}
	// "2g" 在 Docker 里表示 2×1024³ 字节，对应 Kubernetes 的 "2Gi"；"512m" 对应 "512Mi"。
	// Kubernetes 的 "2G" 是 1000³，比 Docker 的少 7%，所以不能直接改大小写。
	lower := strings.ToLower(v)
	switch {
	case strings.HasSuffix(lower, "g"):
		v = v[:len(v)-1] + "Gi"
	case strings.HasSuffix(lower, "m"):
		v = v[:len(v)-1] + "Mi"
	}
	q, err := resource.ParseQuantity(v)
	return q, err == nil
}

// waitRunning 等任务程序所在的容器运行起来，最多等 podTimeout（包括拉取镜像的时间）。
//
// 两种启动失败立刻报错，不等超时：镜像拉不下来（名字写错，或者节点上没有、也没有权限从仓库拉取），
// 拉取仓库的初始化容器失败（仓库地址、分支或者凭据不对）。
func (b *Backend) waitRunning(ctx context.Context, name string) error {
	pods := b.client.CoreV1().Pods(b.ns)
	ctx, cancel := context.WithTimeout(ctx, podTimeout)
	defer cancel()
	err := wait.PollUntilContextCancel(ctx, 500*time.Millisecond, true, func(ctx context.Context) (bool, error) {
		pod, err := pods.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return false, fmt.Errorf("sandbox: 查看任务 pod: %w", err)
		}
		statuses := append(pod.Status.InitContainerStatuses[:len(pod.Status.InitContainerStatuses):len(pod.Status.InitContainerStatuses)], pod.Status.ContainerStatuses...)
		for _, st := range statuses {
			// 初始化容器还没运行时也是"等待中"：镜像拉不下来会先卡在它那里。
			if w := st.State.Waiting; w != nil && w.Reason != "" && w.Reason != "ContainerCreating" && w.Reason != "PodInitializing" {
				return false, fmt.Errorf("sandbox: 任务 pod 启动不了（%s）: %s。任务镜像需要预先放到节点上，或者能从镜像仓库拉取", w.Reason, w.Message)
			}
		}
		for _, st := range pod.Status.InitContainerStatuses {
			// 运行结束才说明这一步成功或失败。
			if st.State.Terminated != nil && st.State.Terminated.ExitCode != 0 {
				// ownerScript 只有一个可能失败的地方（改所有者），它的输出已经写明了原因。
				return false, fmt.Errorf("sandbox: %s失败: %s", map[string]string{
					ownerContainer: "设置工作区权限", checkoutContainer: "拉取仓库",
				}[st.Name], scrubToken(b.lastLines(ctx, pod.Name, st.Name)))
			}
		}
		for _, st := range pod.Status.ContainerStatuses {
			if st.Name != containerName {
				continue
			}
			if st.State.Running != nil {
				return true, nil
			}
			if st.State.Terminated != nil {
				return false, fmt.Errorf("sandbox: 任务 pod 启动后立即退出: %s", b.lastLines(ctx, pod.Name, st.Name))
			}
			if w := st.State.Waiting; w != nil && w.Reason != "" && w.Reason != "ContainerCreating" && w.Reason != "PodInitializing" {
				return false, fmt.Errorf("sandbox: 任务 pod 启动不了（%s）: %s。任务镜像需要预先放到节点上，或者能从镜像仓库拉取", w.Reason, w.Message)
			}
		}
		return false, nil
	})
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("sandbox: 等待任务 pod 启动超时：镜像可能需要很长时间才能拉完，或者集群没有响应（最长等 %s）", podTimeout)
	}
	return err
}

// lastLines 返回一个容器输出内容的最后几行，用于说明容器为什么失败。读不到时返回空串。
func (b *Backend) lastLines(ctx context.Context, pod, container string) string {
	logs, err := b.client.CoreV1().Pods(b.ns).GetLogs(pod, &corev1.PodLogOptions{Container: container, TailLines: ptr(int64(5))}).DoRaw(ctx)
	if err != nil {
		return ""
	}
	lines := strings.Split(strings.TrimSpace(string(logs)), "\n")
	if len(lines) > 5 {
		lines = lines[len(lines)-5:]
	}
	return strings.Join(lines, "\n")
}

// dropVolume 删除一个会话的存储卷，存储卷已经不在时不算错误。
func (b *Backend) dropVolume(ctx context.Context, name string) error {
	err := b.client.CoreV1().PersistentVolumeClaims(b.ns).Delete(ctx, name, metav1.DeleteOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// Sweep 实现 sandbox.Cleaner：删除已经没人再用的会话（存储卷和 pod），
// 以及存储卷已经不在、只剩下 pod 的残留。
func (b *Backend) Sweep(ctx context.Context, isStale func(sessionID string) bool) (int, error) {
	volumes, err := b.client.CoreV1().PersistentVolumeClaims(b.ns).List(ctx, metav1.ListOptions{LabelSelector: selector()})
	if err != nil {
		return 0, fmt.Errorf("sandbox: 列出会话的存储卷: %w", err)
	}
	pods, err := b.client.CoreV1().Pods(b.ns).List(ctx, metav1.ListOptions{LabelSelector: selector()})
	if err != nil {
		return 0, fmt.Errorf("sandbox: 列出任务 pod: %w", err)
	}
	removed := 0
	// 有存储卷的会话在上面逐个处理（删除时连同它的 pod 一起删）；下面的循环只处理没有存储卷的 pod。
	withVolume := map[string]bool{}
	for _, v := range volumes.Items {
		withVolume[v.Name] = true
		sessionID := v.Labels[labelSession]
		if sessionID == "" || !isStale(sessionID) {
			continue
		}
		w := &workspace{b: b, name: v.Name, session: sessionID}
		if err := w.Close(ctx); err != nil {
			return removed, err
		}
		removed++
	}
	for _, p := range pods.Items {
		if withVolume[p.Name] || p.Labels[labelSession] == "" {
			continue
		}
		// 只剩 pod 的情况：存储卷已经清理，pod 是执行器崩溃时留下的。
		if isStale(p.Labels[labelSession]) {
			if err := b.client.CoreV1().Pods(b.ns).Delete(ctx, p.Name, metav1.DeleteOptions{GracePeriodSeconds: ptr(int64(2))}); err != nil && !apierrors.IsNotFound(err) {
				return removed, fmt.Errorf("sandbox: 删除残留的任务 pod: %w", err)
			}
			// 存储卷已经不在，这个会话没有文件可以再接着用；它的凭据对象如果还在也一起删掉。
			_ = b.client.CoreV1().Secrets(b.ns).Delete(ctx, p.Name+"-git", metav1.DeleteOptions{})
			removed++
		}
	}
	return removed, nil
}

// ptr 返回 v 的指针。
func ptr[T any](v T) *T { return &v }

// scrubToken 把地址里夹带的凭据（形如 https://用户:凭据@主机）去掉，不让它进入日志和模型上下文。
var tokenPattern = regexp.MustCompile(`://[^/@\s]+@`)

func scrubToken(msg string) string { return tokenPattern.ReplaceAllString(msg, "://") }

// branchName 返回任务使用的分支名，没有指定时取默认值。
func branchName(branch string) string {
	if branch == "" {
		return "codeyard/task"
	}
	return branch
}

// withToken 把凭据放进仓库地址，只支持 HTTP(S) 地址。
func withToken(repoURL, token string) (string, error) {
	if token == "" {
		return repoURL, nil
	}
	u, err := url.Parse(repoURL)
	if err != nil {
		return "", fmt.Errorf("sandbox: 仓库地址无效: %w", err)
	}
	if u.Scheme != "https" && u.Scheme != "http" {
		return "", fmt.Errorf("sandbox: 只有 HTTP(S) 地址支持带凭据拉取")
	}
	u.User = url.UserPassword("oauth2", token)
	return u.String(), nil
}
