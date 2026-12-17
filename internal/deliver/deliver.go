// Package deliver 把任务推送出去的分支变成代码托管平台上的合并请求。
//
// 接口只定义"创建合并请求"一个动作：平台代码在任务结束后推送交付分支（见 sandbox 包的 Deliver），
// 再经这里请求托管平台创建合并请求。实现目前有 GitHub 和给测试、演示用的 Fake。
package deliver

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// PullRequest 是要创建的合并请求。
type PullRequest struct {
	// RepoURL 是任务的克隆来源地址，不带凭据。
	RepoURL string
	// Head 是合并请求的来源分支（平台推送的交付分支）。
	Head string
	// Base 是目标分支；为空时用仓库的默认分支。
	Base   string
	Title  string
	Body   string
}

// Result 是合并请求创建成功后的信息。
type Result struct {
	// URL 是合并请求页面的地址。
	URL string
}

// Provider 创建合并请求。
type Provider interface {
	CreatePullRequest(ctx context.Context, pr PullRequest) (Result, error)
}

// GitHub 在 github.com 上创建合并请求。
type GitHub struct {
	// token 是访问凭据。
	token string
	// api 是 GitHub REST API 的根地址；为空时用官方地址。测试和演示可以指到别的服务器。
	api string
	// http 发请求用的客户端；为空时用默认客户端。
	http *http.Client
}

// NewGitHub 创建 GitHub 的 Provider。
func NewGitHub(token string) *GitHub {
	return &GitHub{token: token}
}

// APIClient 换掉发请求用的 HTTP 客户端（超时配置等）。
func (g *GitHub) APIClient(h *http.Client) *GitHub {
	g.http = h
	return g
}

// APIBase 指定 API 根地址；测试和演示用，生产不设（用官方地址）。
func (g *GitHub) APIBase(u string) *GitHub {
	g.api = u
	return g
}

// CreatePullRequest 实现 Provider。
func (g *GitHub) CreatePullRequest(ctx context.Context, pr PullRequest) (Result, error) {
	owner, repo, err := githubRepo(pr.RepoURL)
	if err != nil {
		return Result{}, err
	}
	api := g.api
	if api == "" {
		api = "https://api.github.com"
	}
	base := pr.Base
	if base == "" {
		// GitHub 建 PR 必须给目标分支；任务没带基准分支时用仓库的默认分支。
		if base, err = g.defaultBranch(ctx, api, pr, owner, repo); err != nil {
			return Result{}, err
		}
	}
	body, err := json.Marshal(map[string]any{
		"title": pr.Title, "head": pr.Head, "base": base, "body": pr.Body,
	})
	if err != nil {
		return Result{}, err
	}
	const created = 201
	resp, err := g.post(ctx, api+"/repos/"+owner+"/"+repo+"/pulls", body)
	if err != nil {
		return Result{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != created {
		return Result{}, fmt.Errorf("deliver: 创建合并请求失败（HTTP %d）: %s", resp.StatusCode, truncate(readBody(resp)))
	}
	var out struct {
		HTMLURL string `json:"html_url"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return Result{}, fmt.Errorf("deliver: 解析 GitHub 的应答: %w", err)
	}
	if out.HTMLURL == "" {
		return Result{}, fmt.Errorf("deliver: GitHub 的应答里没有合并请求地址")
	}
	return Result{URL: out.HTMLURL}, nil
}

// defaultBranch 查询仓库的默认分支。
func (g *GitHub) defaultBranch(ctx context.Context, api string, pr PullRequest, owner, repo string) (string, error) {
	resp, err := g.get(ctx, api+"/repos/"+owner+"/"+repo)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("deliver: 查询仓库信息失败（HTTP %d）: %s", resp.StatusCode, truncate(readBody(resp)))
	}
	var out struct {
		DefaultBranch string `json:"default_branch"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", fmt.Errorf("deliver: 解析 GitHub 的应答: %w", err)
	}
	if out.DefaultBranch == "" {
		return "", fmt.Errorf("deliver: 仓库 %s/%s 的默认分支为空", owner, repo)
	}
	return out.DefaultBranch, nil
}

func (g *GitHub) client() *http.Client {
	if g.http != nil {
		return g.http
	}
	return &http.Client{Timeout: 30 * time.Second}
}

func (g *GitHub) do(ctx context.Context, method, u string, body []byte) (*http.Response, error) {
	var req *http.Request
	var err error
	if body != nil {
		req, err = http.NewRequestWithContext(ctx, method, u, strings.NewReader(string(body)))
	} else {
		req, err = http.NewRequestWithContext(ctx, method, u, nil)
	}
	if err != nil {
		return nil, err
	}
	if token := g.token; token != "" {
		// GitHub 的个人访问令牌同时接受 Bearer 和 Basic；用 Bearer，凭据不进 URL。
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return g.client().Do(req)
}

func (g *GitHub) get(ctx context.Context, u string) (*http.Response, error) {
	return g.do(ctx, http.MethodGet, u, nil)
}

func (g *GitHub) post(ctx context.Context, u string, body []byte) (*http.Response, error) {
	return g.do(ctx, http.MethodPost, u, body)
}

// githubRepo 从克隆地址里解析出所有者和仓库名。只支持 github.com 的 HTTPS 地址。
func githubRepo(repoURL string) (string, string, error) {
	u, err := url.Parse(repoURL)
	if err != nil {
		return "", "", fmt.Errorf("deliver: 仓库地址无效: %w", err)
	}
	if !strings.HasSuffix(u.Host, "github.com") {
		return "", "", fmt.Errorf("deliver: 仓库 %s 不在 github.com 上，无法创建合并请求", repoURL)
	}
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", fmt.Errorf("deliver: 无法从地址 %s 里解析出仓库", repoURL)
	}
	return parts[0], strings.TrimSuffix(parts[1], ".git"), nil
}

func readBody(resp *http.Response) string {
	var buf strings.Builder
	// 最多读 1KB：错误信息只是给人看的。
	tmp := make([]byte, 1024)
	n, _ := resp.Body.Read(tmp)
	buf.Write(tmp[:n])
	return strings.TrimSpace(buf.String())
}

func truncate(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > 200 {
		return s[:200] + "…"
	}
	return s
}
