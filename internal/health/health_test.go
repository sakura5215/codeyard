package health

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"
)

func get(t *testing.T, h http.Handler, path string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, path, nil)
	if err != nil {
		t.Fatal(err)
	}
	w := &recorder{header: http.Header{}}
	h.ServeHTTP(w, req)
	return w.code, w.body
}

type recorder struct {
	header http.Header
	code   int
	body   string
}

func (w *recorder) Header() http.Header { return w.header }
func (w *recorder) Write(b []byte) (int, error) {
	w.body += string(b)
	return len(b), nil
}
func (w *recorder) WriteHeader(code int) { w.code = code }

func TestEndpoints(t *testing.T) {
	h := &handler{}
	if code, body := get(t, h, "/healthz"); code != 200 || body != "ok\n" {
		t.Errorf("/healthz: %d %q", code, body)
	}
	if code, _ := get(t, h, "/readyz"); code != 200 {
		t.Errorf("没有依赖要检查时 /readyz 应成功，实际 %d", code)
	}
	if code, _ := get(t, h, "/nope"); code != 404 {
		t.Errorf("不认识的路径应返回 404，实际 %d", code)
	}
}

func TestReadyReflectsTheDependencyAndShutdown(t *testing.T) {
	h := &handler{check: func(context.Context) error { return errors.New("数据库连接不上") }}
	if code, body := get(t, h, "/readyz"); code != 503 || body == "" {
		t.Errorf("依赖不可用时 /readyz 应返回 503 并说明原因，实际 %d %q", code, body)
	}
	// 正在退出：探活照常成功，就绪失败。
	h = &handler{check: func(context.Context) error { return nil }}
	h.stopping.Store(true)
	if code, _ := get(t, h, "/healthz"); code != 200 {
		t.Errorf("退出期间 /healthz 应仍然成功，实际 %d", code)
	}
	if code, _ := get(t, h, "/readyz"); code != 503 {
		t.Errorf("退出期间 /readyz 应返回 503，实际 %d", code)
	}
}

func TestReadyDoesNotHangOnASlowDependency(t *testing.T) {
	h := &handler{check: func(ctx context.Context) error {
		<-ctx.Done() // 依赖一直不响应
		return ctx.Err()
	}}
	start := time.Now()
	if code, _ := get(t, h, "/readyz"); code != 503 {
		t.Errorf("依赖不响应时 /readyz 应返回 503，实际 %d", code)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("依赖不响应时不应一直等，实际用了 %s", d)
	}
}

func TestServeOffAndLifecycle(t *testing.T) {
	if err := Serve(context.Background(), Options{Addr: "off"}); err != nil {
		t.Errorf("off 时不监听，也不应报错，实际 %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- Serve(ctx, Options{Addr: "127.0.0.1:0"})
	}()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("ctx 取消之后应正常退出，实际 %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ctx 取消之后 Serve 没有退出")
	}
}
