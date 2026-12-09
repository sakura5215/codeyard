// Package api 是接入层：对外的接口、鉴权、进度推送。
//
// 接入层自己不执行任务，它做四件事：
//   - 受理任务：校验请求、确认租户还有额度、写入任务表、发任务通知。
//   - 接着上一次的结果继续：用户在任务结束后再提要求时，在同一个会话里接一个新任务。
//   - 查询任务：按任务表回答，任务表是任务状态的唯一真相源。
//   - 推送进度：把任务的进度事件按序号推给调用方，断线后可以接着上次的序号补发。
//
// 进度事件有两条来路：消息队列（快，用于实时推送）和数据库里的短期缓存（全，用于补发）。
// 两条路都通向同一个出口，调用方不需要区分事件是从哪条路来的。
//
// 接口有两种传输方式：HTTP（本包的 Router）和 gRPC（grpcapi 包）。两种传输共用这里的业务代码
// （service.go、events.go 里的 FollowEvents）、鉴权和错误，所以行为完全相同；它们各自只做
// "把请求翻译成业务调用"和"把结果翻译成自己的格式"。
package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/sakura5215/codeyard/internal/queue"
	"github.com/sakura5215/codeyard/internal/store"
)

// Config 是接入层的参数。
type Config struct {
	// DefaultModel、DefaultSandboxImage、DefaultMaxRuntime 是请求里没有指定时使用的默认值。
	DefaultModel         string
	DefaultSandboxImage  string
	DefaultMaxRuntimeSec int
	// AdminToken 是管理接口的口令，为空时管理接口全部关闭。
	AdminToken string
	// StaleQueuedAfter 是任务写入后多久还没有发出通知，就补发一次。
	StaleQueuedAfter time.Duration
	// EventRetention 是进度事件在数据库里的保留时间。
	EventRetention time.Duration
}

func (c Config) withDefaults() Config {
	if c.DefaultMaxRuntimeSec <= 0 {
		c.DefaultMaxRuntimeSec = 900
	}
	if c.StaleQueuedAfter <= 0 {
		c.StaleQueuedAfter = 30 * time.Second
	}
	if c.EventRetention <= 0 {
		c.EventRetention = 24 * time.Hour
	}
	return c
}

const (
	maxTasksPerBatch    = 500
	maxInstructionBytes = 64 << 10
	maxRepoURLBytes     = 512
	maxKeyBytes         = 128
	maxRuntimeCeiling   = 24 * 3600
)

// Publisher 发送消息。接入层只需要发任务通知和读取进度事件。
type Publisher interface {
	Publish(ctx context.Context, topic, key string, msg any) error
}

// Server 是接入层。
type Server struct {
	st    *store.Store
	prod  Publisher
	cfg   Config
	log   *slog.Logger
	hub   *hub
	keys  *keyCache
	admin string
}

// New 创建接入层。
func New(st *store.Store, prod Publisher, cfg Config, log *slog.Logger) *Server {
	if log == nil {
		log = slog.Default()
	}
	cfg = cfg.withDefaults()
	admin := strings.TrimSpace(cfg.AdminToken)
	return &Server{st: st, prod: prod, cfg: cfg, log: log, hub: newHub(), keys: newKeyCache(10 * time.Second), admin: admin}
}

// Router 返回全部接口。
func (s *Server) Router() *gin.Engine {
	r := gin.New()
	r.Use(gin.Recovery(), s.requestLog())
	// 探活只看进程在不在：数据库临时不可用时不应该让部署环境把进程重启一遍，重启解决不了这个问题。
	// 要不要把请求转给这个进程（就绪）由下面的 /healthz 决定，它检查数据库。
	r.GET("/livez", func(c *gin.Context) { c.JSON(200, gin.H{"status": "ok"}) })
	r.GET("/healthz", s.health)
	v1 := r.Group("/v1", s.authenticate())
	v1.GET("/account", s.account)
	v1.POST("/tasks", s.submitTasks)
	v1.GET("/tasks", s.listTasks)
	v1.GET("/tasks/:id", s.getTask)
	v1.POST("/tasks/:id/cancel", s.cancelTask)
	v1.GET("/tasks/:id/events", s.taskEvents)
	v1.GET("/tasks/:id/usage", s.taskUsage)
	// 接着上一次的结果继续：路径里的任务是会话里的任意一个任务。
	v1.POST("/tasks/:id/continue", s.continueTask)
	v1.GET("/sessions/:id", s.getSession)
	v1.GET("/batches", s.listBatches)
	v1.GET("/batches/:id", s.getBatch)
	if s.admin != "" {
		adm := r.Group("/v1/admin", s.adminAuth())
		adm.POST("/tenants", s.createTenant)
		adm.GET("/tenants/:id", s.getTenant)
		adm.PUT("/tenants/:id/quota", s.setQuota)
		adm.POST("/tenants/:id/keys", s.createKey)
		adm.GET("/tenants/:id/keys", s.listKeys)
		adm.DELETE("/tenants/:id/keys/:key", s.revokeKey)
		adm.POST("/prices", s.upsertPrice)
	}
	return r
}

// Maintenance 定期做两件修补：给没发出通知的任务补发通知；清理过期的进度事件缓存。
// 它一直运行到 ctx 被取消。
func (s *Server) Maintenance(ctx context.Context) {
	stale := time.NewTicker(s.cfg.StaleQueuedAfter / 2)
	defer stale.Stop()
	prune := time.NewTicker(10 * time.Minute)
	defer prune.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-stale.C:
			n, err := s.republishStale(ctx)
			if err != nil {
				s.log.ErrorContext(ctx, "补发任务通知失败", "err", err)
			} else if n > 0 {
				s.log.WarnContext(ctx, "给长时间没人领取的排队任务补发了通知", "count", n)
			}
		case <-prune.C:
			// 分批删除，每批最多 5000 行，避免一次删除长时间占着表。
			for {
				n, err := s.st.DeleteEventsBefore(ctx, time.Now().Add(-s.cfg.EventRetention), 5000)
				if err != nil || n == 0 {
					break
				}
			}
		}
	}
}

// republishStale 给"写进了任务表、但没有人来领取"的排队任务补发任务通知。
//
// 通知在正常流程里是提交时发的。发送失败、或者进程在发送之前退出时，任务会留在队列里。
// 重复发送是安全的：worker 收到通知后用条件更新领取任务，同一条通知被发两次也只会执行一次。
func (s *Server) republishStale(ctx context.Context) (int, error) {
	stale, err := s.st.ListStaleQueued(ctx, s.cfg.StaleQueuedAfter, 200)
	if err != nil {
		return 0, err
	}
	sent := 0
	for _, t := range stale {
		if err := s.publishTask(ctx, t.ID, t.TenantID); err != nil {
			return sent, err
		}
		// 更新时间推迟，下一轮不会立刻再发一遍。
		_ = s.st.Touch(ctx, t.ID)
		sent++
	}
	return sent, nil
}

func (s *Server) publishTask(ctx context.Context, taskID, tenantID store.ID) error {
	publishCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return s.prod.Publish(publishCtx, queue.TopicTasks, "", queue.TaskMessage{
		Version: 1, TaskID: taskID, TenantID: tenantID, EnqueuedAt: time.Now(),
	})
}

func (s *Server) health(c *gin.Context) {
	if err := s.Ping(c.Request.Context()); err != nil {
		c.JSON(503, gin.H{"status": "down", "reason": "数据库不可用"})
		return
	}
	c.JSON(200, gin.H{"status": "ok"})
}

// Ping 检查接入层能不能正常工作：数据库连得上就可以。
// HTTP 的健康检查和 gRPC 的健康检查都用它。
func (s *Server) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return s.st.Ping(ctx)
}

// AdminEnabled 表示平台配置了管理口令，管理接口可用。
func (s *Server) AdminEnabled() bool { return s.admin != "" }

func (s *Server) requestLog() gin.HandlerFunc {
	return func(c *gin.Context) {
		started := time.Now()
		c.Next()
		if c.Request.URL.Path == "/healthz" {
			return
		}
		s.log.InfoContext(c.Request.Context(), "请求", "method", c.Request.Method, "path", c.Request.URL.Path,
			"status", c.Writer.Status(), "took", time.Since(started))
	}
}

// 以下鉴权相关。

// tenantKey 是租户标识在请求上下文里的键。
const tenantKey = "codeyard.tenant"

// 密钥在两种传输里的位置：HTTP 放在 Authorization 头里，gRPC 放在 authorization 元数据里，内容相同。

// keyCache 缓存"密钥哈希 → 租户"，省掉每个请求查一次数据库。吊销最多延迟 ttl 生效。
type keyCache struct {
	ttl  time.Duration
	mu   sync.Mutex
	keys map[string]keyCacheEntry
}

type keyCacheEntry struct {
	tenant store.ID
	until  time.Time
}

func newKeyCache(ttl time.Duration) *keyCache {
	return &keyCache{ttl: ttl, keys: map[string]keyCacheEntry{}}
}

func (k *keyCache) get(hash string) (store.ID, bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	e, ok := k.keys[hash]
	if !ok || time.Now().After(e.until) {
		return "", false
	}
	return e.tenant, true
}

func (k *keyCache) put(hash string, tenant store.ID) {
	k.mu.Lock()
	defer k.mu.Unlock()
	// 条目太多时整体清空，防止被大量错误密钥撑大内存。
	if len(k.keys) > 10000 {
		k.keys = map[string]keyCacheEntry{}
	}
	k.keys[hash] = keyCacheEntry{tenant: tenant, until: time.Now().Add(k.ttl)}
}

// Authenticate 用密钥找到租户。两种传输都调用它，共用同一份缓存。
// 密钥为空或者无效时返回 unauthorized。
func (s *Server) Authenticate(ctx context.Context, secret string) (store.ID, error) {
	if secret == "" {
		return "", ErrUnauthorized("缺少调用凭据：请带上 Bearer 密钥")
	}
	sum := sha256.Sum256([]byte(secret))
	hash := hex.EncodeToString(sum[:])
	tenant, ok := s.keys.get(hash)
	if !ok {
		var err error
		tenant, err = s.st.TenantForKey(ctx, secret)
		if err != nil {
			if errors.Is(err, store.ErrBadKey) {
				return "", ErrUnauthorized("调用凭据无效")
			}
			return "", InternalError(err)
		}
		s.keys.put(hash, tenant)
	}
	return tenant, nil
}

// CheckAdmin 判断管理口令是否正确。平台没有配置管理口令时，管理接口全部关闭，任何口令都不通过。
func (s *Server) CheckAdmin(token string) bool {
	return s.admin != "" && subtleEqual(token, s.admin)
}

// authenticate 从请求头里取出密钥，找到租户，放进请求上下文。
func (s *Server) authenticate() gin.HandlerFunc {
	return func(c *gin.Context) {
		tenant, err := s.Authenticate(c.Request.Context(), BearerToken(c.GetHeader("Authorization")))
		if err != nil {
			respondError(c, err)
			return
		}
		c.Set(tenantKey, tenant)
		c.Next()
	}
}

func (s *Server) adminAuth() gin.HandlerFunc {
	return func(c *gin.Context) {
		if s.CheckAdmin(c.GetHeader("X-Admin-Token")) {
			c.Next()
			return
		}
		respondError(c, ErrUnauthorized("管理口令无效"))
	}
}

// subtleEqual 以不随内容变化的时间比较两个字符串，避免用响应时间猜口令。
func subtleEqual(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	var v byte
	for i := 0; i < len(a); i++ {
		v |= a[i] ^ b[i]
	}
	return v == 0
}

// BearerToken 从 "Bearer xxx" 里取出密钥。
func BearerToken(header string) string {
	header = strings.TrimSpace(header)
	if len(header) < 7 || !strings.EqualFold(header[:7], "bearer ") {
		return ""
	}
	return strings.TrimSpace(header[7:])
}

func currentTenant(c *gin.Context) store.ID {
	v, _ := c.Get(tenantKey)
	t, _ := v.(store.ID)
	return t
}

// respondError 按统一的格式回答错误：{"error":{"code":"...","message":"..."}}。
// 内部错误的原因只写日志，不返回给调用方。
func respondError(c *gin.Context, err error) {
	var e *Error
	if !errors.As(err, &e) {
		e = InternalError(err)
	}
	if e.Status >= 500 {
		c.Error(e.Cause())
		slog.ErrorContext(c.Request.Context(), "接口内部错误", "method", c.Request.Method, "path", c.Request.URL.Path, "err", e.Cause())
	}
	c.AbortWithStatusJSON(e.Status, gin.H{"error": gin.H{"code": e.Code, "message": e.Message}})
}
