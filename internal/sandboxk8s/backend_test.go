package sandboxk8s

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/sakura5215/codeyard/internal/harness/sandbox"
)

// 不需要集群的测试：检查生成的 pod 定义。

func podFor(t *testing.T, opts Options, spec sandbox.WorkspaceSpec) *corev1.Pod {
	t.Helper()
	b := &Backend{opts: opts}
	// 只有带着凭据拉取仓库时才有保存凭据的对象。
	secret := ""
	if spec.RepoURL != "" && spec.Token != "" {
		secret = "cy-ws-test-git"
	}
	return b.podSpec("cy-ws-test", "sess-1", "codeyard-sandbox", spec, secret)
}

func TestPodSpecLocksTheContainerDown(t *testing.T) {
	pod := podFor(t, Options{CPUQuota: "2", MemoryLimit: "2g", NodeSelector: map[string]string{"role": "sandbox"}}, sandbox.WorkspaceSpec{})
	if len(pod.Spec.Containers) != 1 || pod.Spec.Containers[0].Name != containerName {
		t.Fatalf("应只有一个任务容器: %+v", pod.Spec.Containers)
	}
	c := pod.Spec.Containers[0]
	sc := c.SecurityContext
	if pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken {
		t.Error("任务 pod 不应带访问平台的凭据")
	}
	if sc == nil || sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation {
		t.Error("任务容器不应允许提升特权")
	}
	if sc == nil || sc.Capabilities == nil || len(sc.Capabilities.Drop) == 0 {
		t.Error("任务容器应去掉全部特权")
	}
	if pod.Spec.SecurityContext == nil || pod.Spec.SecurityContext.RunAsNonRoot == nil || !*pod.Spec.SecurityContext.RunAsNonRoot {
		t.Error("任务容器不应以 root 运行")
	}
	cpu, hasCPU := c.Resources.Limits[corev1.ResourceCPU]
	mem, hasMem := c.Resources.Limits[corev1.ResourceMemory]
	if !hasCPU || cpu.Cmp(resource.MustParse("2")) != 0 {
		t.Errorf("CPU 上限应为 2，实际 %s（有没有: %v）", cpu.String(), hasCPU)
	}
	if !hasMem || mem.Cmp(resource.MustParse("2Gi")) != 0 {
		t.Errorf("内存上限 2g 应与 Docker 后端含义相同，即 2Gi，实际 %s（有没有: %v）", mem.String(), hasMem)
	}
	if c.Resources.Requests.Cpu().Cmp(resource.MustParse("100m")) != 0 {
		t.Errorf("CPU 申请量应取得小，实际 %s", c.Resources.Requests.Cpu())
	}
	if len(pod.Spec.NodeSelector) != 1 || pod.Spec.NodeSelector["role"] != "sandbox" {
		t.Errorf("节点选择未生效: %+v", pod.Spec.NodeSelector)
	}
	if pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
		t.Errorf("任务程序退出后不应自动重启，实际 %s", pod.Spec.RestartPolicy)
	}
	if len(pod.Spec.Volumes) != 1 || pod.Spec.Volumes[0].PersistentVolumeClaim == nil || pod.Spec.Volumes[0].PersistentVolumeClaim.ClaimName != "cy-ws-test" {
		t.Errorf("工作区应挂在这个会话的存储卷上: %+v", pod.Spec.Volumes)
	}
}

func TestPodSpecWithoutLimits(t *testing.T) {
	pod := podFor(t, Options{}, sandbox.WorkspaceSpec{})
	c := pod.Spec.Containers[0]
	if len(c.Resources.Limits) != 0 {
		t.Errorf("没有配置时不设上限，实际 %+v", c.Resources.Limits)
	}
	if pod.Labels[labelSession] != "sess-1" || pod.Labels[labelSandbox] != "true" {
		t.Errorf("标签不对: %+v", pod.Labels)
	}
	// 不拉取仓库时只有一个初始化容器：把存储卷交给任务用户。
	if len(pod.Spec.InitContainers) != 1 || pod.Spec.InitContainers[0].Name != ownerContainer {
		t.Errorf("不拉取仓库时应只有设置权限的初始化容器，实际 %+v", pod.Spec.InitContainers)
	}
}

func TestPodSpecKeepsTheCredentialOutOfTheTaskContainer(t *testing.T) {
	pod := podFor(t, Options{}, sandbox.WorkspaceSpec{
		RepoURL: "https://github.com/example/repo", Token: "ghp_secret", BaseBranch: "main", Branch: "task-1",
	})
	if len(pod.Spec.InitContainers) != 2 || pod.Spec.InitContainers[1].Name != checkoutContainer {
		t.Fatalf("拉取仓库应放在设置权限之后的初始化容器里，实际 %d 个", len(pod.Spec.InitContainers))
	}
	init := pod.Spec.InitContainers[1]
	if init.SecurityContext != nil && init.SecurityContext.RunAsUser != nil && *init.SecurityContext.RunAsUser == 0 {
		t.Errorf("拉取仓库的容器不应以 root 运行（它写进去的文件要归任务用户）")
	}
	found := false
	for _, v := range init.Env {
		switch {
		case v.Name == "REPO_URL" && v.Value == "https://github.com/example/repo":
		case v.Name == "GIT_URL" && v.ValueFrom != nil && v.ValueFrom.SecretKeyRef != nil && v.ValueFrom.SecretKeyRef.Name == "cy-ws-test-git":
			found = true
		case v.Name == "BASE_BRANCH" && v.Value == "main":
		case v.Name == "BRANCH" && v.Value == "task-1":
		case (v.Name == "HOME" || v.Name == "GIT_TERMINAL_PROMPT") && v.ValueFrom == nil:
		default:
			t.Errorf("初始化容器的环境变量不对: %+v", v)
		}
	}
	if !found {
		t.Error("带凭据的地址应从 Secret 对象里取，不直接写进 pod 的定义")
	}
	// 任务程序所在的容器里不出现仓库地址和凭据。
	for _, v := range pod.Spec.Containers[0].Env {
		if strings.Contains(v.Value, "repo") || strings.Contains(v.Value, "secret") {
			t.Errorf("任务容器不应看到仓库地址或凭据: %+v", v)
		}
	}
}

// 设置权限的容器以 root 运行，但只保留"改所有者"这一项特权，而且不能提升特权。
func TestOwnerContainerHasTheLeastPrivilege(t *testing.T) {
	pod := podFor(t, Options{}, sandbox.WorkspaceSpec{})
	owner := pod.Spec.InitContainers[0]
	sc := owner.SecurityContext
	if sc == nil || sc.RunAsUser == nil || *sc.RunAsUser != 0 {
		t.Fatalf("改所有者需要 root，实际 %+v", sc)
	}
	if sc.Capabilities == nil || len(sc.Capabilities.Drop) != 1 || sc.Capabilities.Drop[0] != "ALL" || len(sc.Capabilities.Add) != 1 || sc.Capabilities.Add[0] != "CHOWN" {
		t.Errorf("应去掉全部特权，只保留改所有者: %+v", sc.Capabilities)
	}
	if sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation {
		t.Error("不应允许提升特权")
	}
	// 任务程序所在的容器和拉取仓库的容器不以 root 运行：用户由 pod 级别的设置统一指定。
	if sc := pod.Spec.SecurityContext; sc.RunAsUser == nil || *sc.RunAsUser != sandboxUser || sc.RunAsNonRoot == nil || !*sc.RunAsNonRoot {
		t.Errorf("pod 级别应指定以任务用户（非 root）运行: %+v", sc)
	}
	for _, c := range append(pod.Spec.InitContainers[1:], pod.Spec.Containers...) {
		if c.SecurityContext != nil && c.SecurityContext.RunAsUser != nil {
			t.Errorf("容器 %s 不应另外指定用户", c.Name)
		}
	}
}

func TestPodSpecRejectsNothingItCannotParse(t *testing.T) {
	// 上限写得不合法时退回"不限制"，而不是生成一个集群会拒绝的 pod。
	pod := podFor(t, Options{CPUQuota: "abc", MemoryLimit: "abc"}, sandbox.WorkspaceSpec{})
	if len(pod.Spec.Containers[0].Resources.Limits) != 0 {
		t.Errorf("写错的上限应被忽略，实际 %+v", pod.Spec.Containers[0].Resources.Limits)
	}
}

func TestObjectNameIsStableAndLowerCase(t *testing.T) {
	a := objectName("Task-ABC")
	if a != objectName("Task-ABC") || len(a) != len("cy-ws-")+20 {
		t.Fatalf("同样的会话应得到同样的名字: %s", a)
	}
	if strings.ToLower(a) != a {
		t.Errorf("名字必须是小写: %s", a)
	}
	if a == objectName("Task-ABD") {
		t.Error("不同的会话不应撞名")
	}
}

func TestScrubToken(t *testing.T) {
	got := scrubToken("fatal: unable to access 'https://oauth2:ghp_secret@github.com/x': failed")
	if strings.Contains(got, "ghp_secret") || !strings.Contains(got, "https://github.com/x") {
		t.Errorf("凭据应被去掉: %s", got)
	}
}

func TestWithTokenOnlyForHTTP(t *testing.T) {
	if _, err := withToken("git@github.com:example/repo.git", "tok"); err == nil {
		t.Error("非 HTTP(S) 地址不支持带凭据")
	}
	u, err := withToken("https://github.com/example/repo", "tok")
	if err != nil || !strings.HasPrefix(u, "https://oauth2:tok@github.com/") {
		t.Errorf("凭据应放进地址里: %q %v", u, err)
	}
}
