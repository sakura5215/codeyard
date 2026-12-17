package sandbox

import (
	"context"
	crand "crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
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
// 凭据只通过命令行的 http.extraheader 传给 git，不嵌进 URL：
// git 会把克隆用的 URL 原样写进工作区的 .git/config，而工作区是挂载进容器、
// 模型可读的——嵌过凭据的 URL 等于把凭据交给任务代码。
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
	args := []string{"clone", "-q", "--depth", "1"}
	if spec.BaseBranch != "" {
		args = append(args, "--branch", spec.BaseBranch)
	}
	args = append(args, spec.RepoURL, dir)
	if _, err := runGitAuth(ctx, "", spec.Token, args...); err != nil {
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

// deliver 把 dir 里的改动提交并推送回克隆来源的仓库。
//
// 交付是平台动作，全部在宿主机执行：git add 全部改动、按指定的交付分支切出、推送。
// 没有任何改动时不提交不推送。所有 git 输出经过 scrubToken，凭据不进日志。
func deliver(ctx context.Context, dir string, spec DeliverSpec) (DeliverResult, error) {
	res := DeliverResult{Branch: spec.Branch}
	scrub := func(err error) error { return scrubToken(err, spec.Token) }
	if _, err := runGit(ctx, dir, "add", "-A"); err != nil {
		return res, scrub(err)
	}
	status, err := runGit(ctx, dir, "status", "--porcelain")
	if err != nil {
		return res, scrub(err)
	}
	if strings.TrimSpace(status) == "" {
		// 没有改动：任务没有修改任何文件，不需要交付。
		return res, nil
	}
	res.Changed = true
	// 作者身份用 -c 传入，不依赖仓库或全局配置。
	if _, err := runGit(ctx, dir,
		"-c", "user.name="+CommitAuthorName, "-c", "user.email="+CommitAuthorEmail,
		"commit", "-q", "-m", spec.Message); err != nil {
		return res, scrub(err)
	}
	commit, err := runGit(ctx, dir, "rev-parse", "HEAD")
	if err != nil {
		return res, scrub(err)
	}
	res.Commit = strings.TrimSpace(commit)
	// 从当前状态切出交付分支。同名分支已存在时（同一任务恢复后再次交付）以当前状态重建。
	if _, err := runGit(ctx, dir, "checkout", "-q", "-B", spec.Branch); err != nil {
		return res, scrub(err)
	}
	// 推送回克隆来源。浅克隆的仓库 origin 就是克隆来源，不用另记地址；
	// origin 的 URL 是无凭据的，推送的凭据同样只走 extraheader。
	// 不用强制推送：交付分支带任务标识，正常情况下远端不会有分叉的历史。
	if _, err := runGitAuth(ctx, dir, spec.Token, "push", "-q", "origin", spec.Branch); err != nil {
		return res, scrub(err)
	}
	return res, nil
}

// CommitAuthorName、CommitAuthorEmail 是交付提交的作者身份。
// 暂不可配置（记在待改进清单），先写死一个能看清来源的身份。
const (
	CommitAuthorName  = "codeyard"
	CommitAuthorEmail = "codeyard@users.noreply.github.com"
)

func runGit(ctx context.Context, dir string, args ...string) (string, error) {
	return runGitAuth(ctx, dir, "", args...)
}

// runGitAuth 执行带凭据的 git 命令。
//
// 凭据通过 -c http.extraheader 以 HTTP 头传给 git，只在这一次命令的参数里存在，
// 不写进 URL、不落进任何配置文件——工作区里的 .git/config 是模型可读的，里面必须永远是干净地址。
func runGitAuth(ctx context.Context, dir, token string, args ...string) (string, error) {
	full := append([]string{"-c", "advice.detachedHead=false", "-c", "credential.helper="}, gitAuthArgs(token)...)
	full = append(full, args...)
	cmd := exec.CommandContext(ctx, "git", full...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		msg := strings.TrimSpace(string(out))
		if msg == "" {
			msg = err.Error()
		}
		return "", fmt.Errorf("git %s 失败: %s", args[0], scrubTokenString(msg, token))
	}
	return string(out), nil
}

// gitAuthArgs 返回 extraheader 的 -c 参数；token 为空时返回空。
func gitAuthArgs(token string) []string {
	if token == "" {
		return nil
	}
	raw := base64.StdEncoding.EncodeToString([]byte("oauth2:" + token))
	return []string{"-c", "http.extraheader=Authorization: Basic " + raw}
}

// headCommit 返回 dir 当前检出的版本号。没有任何提交时返回空串。
func headCommit(ctx context.Context, dir string) (string, error) {
	// 空仓库（git init 之后还没有任何提交）的 HEAD 不存在，rev-list --all 的输出为空：
	// 按约定返回空串，不是错误（任务可以不带仓库地址，工作区就是一个空仓库）。
	refs, err := runGit(ctx, dir, "rev-list", "-n", "1", "--all")
	if err != nil {
		return "", fmt.Errorf("sandbox: 读取代码版本: %w", err)
	}
	if strings.TrimSpace(refs) == "" {
		return "", nil
	}
	out, err := runGit(ctx, dir, "rev-parse", "HEAD")
	if err != nil {
		return "", fmt.Errorf("sandbox: 读取代码版本: %w", err)
	}
	return strings.TrimSpace(out), nil
}

// scrubToken 把错误信息里的凭据替换掉，避免凭据进入日志和模型上下文。
func scrubToken(err error, token string) error {
	if err == nil || token == "" {
		return err
	}
	return errors.New(scrubTokenString(err.Error(), token))
}

// scrubTokenString 把文本里的凭据替换掉。
//
// 除了 token 本体，还替换凭据的 base64 形态：extraheader 的参数值会原样出现在
// git 的报错和用法说明里，两种写法都不能漏出去。
func scrubTokenString(msg, token string) string {
	if token == "" {
		return msg
	}
	msg = strings.ReplaceAll(msg, token, "***")
	enc := base64.StdEncoding.EncodeToString([]byte("oauth2:" + token))
	return strings.ReplaceAll(msg, enc, "***")
}

// shellProgram 是执行一条命令所用的程序和参数。
type shellProgram struct {
	name string
	args []string
}

var findShellOnce = sync.OnceValue(func() shellProgram {
	// 优先用 bash，模型熟悉 bash 语法；没有 bash 时用 sh，都没有（Windows）才退回 cmd。
	for _, candidate := range []shellProgram{{name: "bash", args: []string{"-c"}}, {name: "sh", args: []string{"-c"}}} {
		if _, err := exec.LookPath(candidate.name); err == nil {
			return candidate
		}
	}
	if runtime.GOOS == "windows" {
		return shellProgram{name: "cmd", args: []string{"/C"}}
	}
	return shellProgram{name: "sh", args: []string{"-c"}}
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

// realPath 把相对工作区的路径换成宿主机上的真实路径，并确认它仍在工作区里。
//
// resolvePath 只看字面：工作区里的链接（符号链接，Windows 上还有目录联接）可以指向工作区之外。
// 任务代码能在工作区里建链接（比如 ln -s /etc/passwd link），之后文件工具如果顺着链接读写，
// 读写的就是宿主机上的文件。所以这里先把路径上的链接都换成它们指向的位置，
// 再检查结果是否还在工作区里。路径里还不存在的部分（比如正要写入的新文件）原样保留。
func realPath(root, rel string) (string, error) {
	full, err := resolvePath(root, rel)
	if err != nil {
		return "", err
	}
	realRoot, err := evalLinks(root)
	if err != nil {
		return "", fmt.Errorf("sandbox: 读取工作区目录: %w", err)
	}
	real, err := evalLinks(full)
	if err != nil {
		return "", fmt.Errorf("sandbox: 读取 %s: %w", rel, err)
	}
	if !withinDir(realRoot, real) {
		return "", fmt.Errorf("sandbox: 不允许访问工作区之外的路径 %s", rel)
	}
	return real, nil
}

// maxLinks 是解析一条路径时最多跟随的链接数，超过视为链接成环。
const maxLinks = 40

// evalLinks 把 path 上的链接逐级换成它们指向的位置，返回等价的真实路径。
// 不用 filepath.EvalSymlinks：它要求路径已经存在，而这里要写入的文件往往还不存在。
// 路径里还不存在的部分原样保留。
func evalLinks(path string) (string, error) {
	sep := string(filepath.Separator)
	for links := 0; ; links++ {
		path = filepath.Clean(path)
		vol := filepath.VolumeName(path)
		// parts 是卷名之后的各级目录；绝对路径在类 Unix 系统上从根目录开始拼。
		parts := strings.Split(strings.TrimPrefix(path[len(vol):], sep), sep)
		// 绝对路径从根目录开始拼：类 Unix 系统的根是 "/"，Windows 的根是 "D://"。
		// 只用卷名（"D:"）去拼会得到 "D:code" 这样的路径，它相对当前目录，指向别处。
		cur := vol
		if strings.HasPrefix(path[len(vol):], sep) {
			cur = vol + sep
		}
		restart := false
		for i, part := range parts {
			if part == "" {
				continue
			}
			next := filepath.Join(cur, part)
			target, err := os.Readlink(next)
			if err == nil {
				if links == maxLinks {
					return "", fmt.Errorf("sandbox: %s 上的链接层数过多", path)
				}
				if !filepath.IsAbs(target) {
					target = filepath.Join(cur, target)
				}
				if rest := strings.Join(parts[i+1:], sep); rest != "" {
					target = target + sep + rest
				}
				path = target
				restart = true
				break
			}
			cur = next
		}
		if !restart {
			return cur, nil
		}
	}
}

// withinDir 判断 path 是否在 dir 之内（含 dir 本身）。
func withinDir(dir, path string) bool {
	// Windows 的路径不区分大小写，同一个目录的大小写写法可能不同。
	if runtime.GOOS == "windows" {
		dir, path = strings.ToLower(dir), strings.ToLower(path)
	}
	rel, err := filepath.Rel(dir, path)
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}

// 以下四个函数在宿主机目录上做文件操作，本地和 Docker 两种工作区共用。

func readWorkspaceFile(root, rel string) ([]byte, error) {
	full, err := realPath(root, rel)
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
	full, err := realPath(root, rel)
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
	full, err := realPath(root, rel)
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
	full, err := realPath(root, rel)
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
