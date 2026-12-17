package deliver

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestGithubRepo(t *testing.T) {
	for _, tc := range []struct {
		url   string
		owner string
		repo  string
		ok    bool
	}{
		{"https://github.com/octocat/Hello-World", "octocat", "Hello-World", true},
		{"https://github.com/octocat/Hello-World.git", "octocat", "Hello-World", true},
		{"https://gitlab.com/octocat/Hello-World", "", "", false},
		{"https://github.com/octocat", "", "", false},
		{"not a url", "", "", false},
	} {
		owner, repo, err := githubRepo(tc.url)
		if tc.ok {
			if err != nil || owner != tc.owner || repo != tc.repo {
				t.Errorf("githubRepo(%s) = %q, %q, %v；期望 %q, %q, nil", tc.url, owner, repo, err, tc.owner, tc.repo)
			}
		} else if err == nil {
			t.Errorf("githubRepo(%s) 应当报错", tc.url)
		}
	}
}

func TestFakeCreatePullRequest(t *testing.T) {
	f := NewFake()
	res, err := f.CreatePullRequest(context.Background(), PullRequest{
		RepoURL: "https://github.com/octocat/Hello-World.git", Head: "codeyard/deliver-t1",
	})
	if err != nil {
		t.Fatalf("CreatePullRequest: %v", err)
	}
	if res.URL != "https://github.com/octocat/Hello-World/pull/new/codeyard/deliver-t1" {
		t.Errorf("地址不对: %s", res.URL)
	}
	// 本地路径仓库（演示和链路测试）：退回可预测的地址，不报错。
	res, err = f.CreatePullRequest(context.Background(), PullRequest{
		RepoURL: "C:/tmp/e2e-origin.git", Head: "codeyard/deliver-t2",
	})
	if err != nil {
		t.Fatalf("本地仓库应退回地址而不是报错: %v", err)
	}
	if res.URL != "https://github.com/local/e2e-origin/pull/new/codeyard/deliver-t2" {
		t.Errorf("本地仓库的地址不对: %s", res.URL)
	}
}

// newAPIServer 起一个假的 GitHub API：先查默认分支，再建合并请求。
func newAPIServer(t *testing.T, calls *[]string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*calls = append(*calls, r.Method+" "+r.URL.Path)
		// Authorization 里的凭据不应出现在路径上。
		if strings.Contains(r.URL.Path, "secret") {
			t.Errorf("凭据泄漏进了路径: %s", r.URL.Path)
		}
		switch {
		case r.URL.Path == "/repos/octocat/Hello-World" && r.Method == http.MethodGet:
			w.Write([]byte(`{"default_branch":"trunk"}`))
		case r.URL.Path == "/repos/octocat/Hello-World/pulls" && r.Method == http.MethodPost:
			if r.Header.Get("Authorization") != "Bearer secret" {
				t.Errorf("凭据头不对: %q", r.Header.Get("Authorization"))
			}
			w.WriteHeader(http.StatusCreated)
			w.Write([]byte(`{"html_url":"https://github.com/octocat/Hello-World/pull/1"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestGitHubCreatePullRequest(t *testing.T) {
	var calls []string
	srv := newAPIServer(t, &calls)
	g := NewGitHub("secret").APIBase(srv.URL)
	res, err := g.CreatePullRequest(context.Background(), PullRequest{
		RepoURL: "https://github.com/octocat/Hello-World.git", Head: "codeyard/deliver-t1", Title: "任务交付",
	})
	if err != nil {
		t.Fatalf("CreatePullRequest: %v", err)
	}
	if res.URL != "https://github.com/octocat/Hello-World/pull/1" {
		t.Errorf("合并请求地址不对: %s", res.URL)
	}
	// 没带基准分支时应先查仓库默认分支。
	if len(calls) != 2 || calls[0] != "GET /repos/octocat/Hello-World" {
		t.Errorf("应答序列不对: %v", calls)
	}

	// 显式给了基准分支时不再查询仓库信息。
	calls = nil
	if _, err := g.CreatePullRequest(context.Background(), PullRequest{
		RepoURL: "https://github.com/octocat/Hello-World.git", Head: "b", Base: "main",
	}); err != nil {
		t.Fatalf("CreatePullRequest: %v", err)
	}
	if len(calls) != 1 {
		t.Errorf("给了基准分支时不应查询仓库信息: %v", calls)
	}
}

func TestGitHubErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"message":"Validation Failed"}`, http.StatusUnprocessableEntity)
	}))
	t.Cleanup(srv.Close)
	g := NewGitHub("secret").APIBase(srv.URL)
	_, err := g.CreatePullRequest(context.Background(), PullRequest{
		RepoURL: "https://github.com/octocat/Hello-World.git", Head: "b", Base: "main",
	})
	if err == nil || !strings.Contains(err.Error(), "HTTP 422") {
		t.Errorf("应报告创建失败，实际 %v", err)
	}
}
