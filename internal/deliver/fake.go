package deliver

import (
	"context"
	"fmt"
	"path"
	"strings"
)

// Fake 返回一个可预测的合并请求地址，不访问任何服务。测试和演示用。
type Fake struct {
	// URL 是创建合并请求时返回的地址模板，%s 依次是所有者、仓库、来源分支。
	URL string
}

// NewFake 创建 Fake Provider。
func NewFake() *Fake {
	return &Fake{URL: "https://github.com/%s/%s/pull/new/%s"}
}

// CreatePullRequest 实现 Provider。
//
// fake 的用途是演示和本地链路测试，任务的仓库常是本地路径：
// 不是 github.com 地址时不报错，退回一个按地址拼出来的可预测地址。
func (f *Fake) CreatePullRequest(_ context.Context, pr PullRequest) (Result, error) {
	owner, repo, err := githubRepo(pr.RepoURL)
	if err != nil {
		repo = path.Base(strings.TrimSuffix(strings.TrimSuffix(pr.RepoURL, "/"), ".git"))
		if repo == "" || repo == "." || repo == "/" {
			return Result{}, fmt.Errorf("deliver: 无法从地址 %s 里解析出仓库", pr.RepoURL)
		}
		owner = "local"
	}
	return Result{URL: fmt.Sprintf(f.URL, owner, repo, pr.Head)}, nil
}
