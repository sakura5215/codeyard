package sandbox

import (
	"context"
	crand "crypto/rand"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
)

// git.go 与 shell.go 里放本地和 Docker 两种实现共用的部分：拉取仓库、执行命令的辅助函数。

// checkout 在 dir 里准备好任务的代码分支。
//
// RepoURL 为空时初始化一个空仓库；否则浅克隆指定分支，再切出一个任务分支。
func checkout(ctx context.Context, dir string, spec WorkspaceSpec) error {
	if spec.RepoURL == "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("sandbox: 创建目录: %w", err)
		}
		if _, err := runGit(ctx, dir, "init", "-q"); err != nil {
			return scrubToken(err, spec.Token)
		}
		return nil
	}
	authed, err := withToken(spec.RepoURL, spec.Token)
	if err != nil {
		return err
	}
	args := []string{"clone", "-q", "--depth", "1"}
	if spec.BaseBranch != "" {
		args = append(args, "--branch", spec.BaseBranch)
	}
	args = append(args, authed, dir)
	if _, err := runGit(ctx, "", args...); err != nil {
		return scrubToken(err, spec.Token)
	}
	branch := spec.Branch
	if branch == "" {
		branch = "codeyard/task"
	}
	if _, err := runGit(ctx, dir, "checkout", "-q", "-b", branch); err != nil {
		return scrubToken(err, spec.Token)
	}
	return nil
}

func runGit(ctx context.Context, dir string, args ...string) (string, error) {
	full := append([]string{"-c", "advice.detachedHead=false", "-c", "credential.helper="}, args...)
	cmd := exec.CommandContext(ctx, "git", full...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		msg := strings.TrimSpace(string(out))
		if msg == "" {
			msg = err.Error()
		}
		return "", fmt.Errorf("git %s 失败: %s", args[0], msg)
	}
	return string(out), nil
}

// headCommit 返回 dir 当前检出的版本号。没有任何提交时返回空串。
func headCommit(ctx context.Context, dir string) (string, error) {
	out, err := runGit(ctx, dir, "rev-parse", "HEAD")
	if err != nil {
		return "", fmt.Errorf("sandbox: 读取代码版本: %w", err)
	}
	return strings.TrimSpace(out), nil
}

// withToken 把凭据写进 HTTPS 地址，只在 git 命令内部使用。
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

// scrubToken 把错误信息里的凭据替换掉，避免凭据进入日志和模型上下文。
func scrubToken(err error, token string) error {
	if err == nil || token == "" {
		return err
	}
	return errors.New(strings.ReplaceAll(err.Error(), token, "***"))
}

// shellInvocation 返回执行一条命令所用的程序和参数。
//
// 优先用 bash，模型熟悉 bash 语法；找不到 bash 时在 Windows 上退回 cmd。
type shellProgram struct {
	name string
	args []string
}

var findShellOnce = sync.OnceValue(func() shellProgram {
	if runtime.GOOS == "windows" {
		if _, err := exec.LookPath("bash"); err != nil {
			return shellProgram{name: "cmd", args: []string{"/C"}}
		}
	}
	return shellProgram{name: "bash", args: []string{"-c"}}
})

func findShell() (string, []string) {
	s := findShellOnce()
	return s.name, s.args
}

// resolvePath 把相对工作区根目录的路径转成系统路径，并拒绝逃出根目录。
func resolvePath(root, rel string) (string, error) {
	if rel == "" {
		return root, nil
	}
	if filepath.IsAbs(rel) {
		return "", fmt.Errorf("sandbox: 不允许绝对路径 %s", rel)
	}
	clean := filepath.Clean(rel)
	if clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("sandbox: 不允许访问工作区之外的路径 %s", rel)
	}
	return filepath.Join(root, clean), nil
}

// workspacePrefix 是工作区目录名的固定前缀。
const workspacePrefix = "codeyard-"

// workspaceDir 返回一个任务的工作区目录。目录只由根目录和任务标识决定，
// 所以同一个任务再次准备工作区时能找到上次留下的目录。
func workspaceDir(root, taskID string) string {
	return filepath.Join(root, workspacePrefix+taskID)
}

// sweepDirs 清理残留的工作区：根目录下每个工作区目录交给 isStale 判断，判定为没用的就删除，
// 删除前调用 beforeRemove（比如先停掉对应的容器）。返回清理的数量。
//
// 判断交给调用方，因为"任务是否已经结束"只有数据库知道。
func sweepDirs(ctx context.Context, root string, isStale func(taskID string) bool, beforeRemove ...func(taskID string)) (int, error) {
	entries, err := os.ReadDir(root)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("sandbox: 读取工作区根目录: %w", err)
	}
	removed := 0
	for _, e := range entries {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), workspacePrefix) {
			continue
		}
		taskID := strings.TrimPrefix(e.Name(), workspacePrefix)
		if !isStale(taskID) {
			continue
		}
		for _, f := range beforeRemove {
			f(taskID)
		}
		if err := os.RemoveAll(filepath.Join(root, e.Name())); err != nil {
			return removed, fmt.Errorf("sandbox: 清理任务 %s 的工作区: %w", taskID, err)
		}
		removed++
	}
	return removed, nil
}

// randomID 生成一个短的随机标识，用于目录名和容器名。
func randomID() string {
	buf := make([]byte, 6)
	if _, err := crand.Read(buf); err != nil {
		return fmt.Sprintf("%d", os.Getpid())
	}
	return fmt.Sprintf("%x", buf)
}

// 以下三个函数在宿主机目录上做文件操作，本地和 Docker 两种工作区共用。

func readWorkspaceFile(root, rel string) ([]byte, error) {
	full, err := resolvePath(root, rel)
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(full)
	if err != nil {
		return nil, fmt.Errorf("sandbox: 读取 %s: %w", rel, err)
	}
	return data, nil
}

func writeWorkspaceFile(root, rel string, content []byte) error {
	full, err := resolvePath(root, rel)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		return fmt.Errorf("sandbox: 创建目录: %w", err)
	}
	if err := os.WriteFile(full, content, 0o644); err != nil {
		return fmt.Errorf("sandbox: 写入 %s: %w", rel, err)
	}
	return nil
}

func deleteWorkspaceFile(root, rel string) error {
	full, err := resolvePath(root, rel)
	if err != nil {
		return err
	}
	if err := os.Remove(full); err != nil {
		return fmt.Errorf("sandbox: 删除 %s: %w", rel, err)
	}
	return nil
}

// listWorkspaceDir 列出目录内容并按名字排序，根目录下隐藏 .git。
func listWorkspaceDir(root, rel string) ([]FileInfo, error) {
	full, err := resolvePath(root, rel)
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(full)
	if err != nil {
		return nil, fmt.Errorf("sandbox: 列出 %s: %w", rel, err)
	}
	infos := make([]FileInfo, 0, len(entries))
	for _, e := range entries {
		if rel == "" && e.Name() == ".git" {
			continue
		}
		info := FileInfo{Name: e.Name(), IsDir: e.IsDir()}
		if s, err := e.Info(); err == nil {
			info.Size = s.Size()
		}
		infos = append(infos, info)
	}
	sort.Slice(infos, func(i, j int) bool { return infos[i].Name < infos[j].Name })
	return infos, nil
}

func envSlice(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k, v := range m {
		out = append(out, k+"="+v)
	}
	sort.Strings(out)
	return out
}
