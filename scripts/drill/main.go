// Command drill 是 x1ayu_job 的 Phase 3 标准化故障演练工具。
//
// 本工具在单进程内组装真实的本地 HTTP 回调服务（httpcallback + /metrics）、
// 基于 pkg/jobsdk 的可控下游网关（支持动态切换 200 / 202 异步回调与心跳 / 500 故障），
// 并复用真实的 PostgreSQL 16、goose 业务迁移、River 队列与调度领域 Store 执行三组演练：
//   - 演练 A：基准并发吞吐与零双发（双并发 scheduler.Runner 抢占下发 + Prometheus 指标校验）；
//   - 演练 B：长任务心跳续租、ACCEPTED 超时 DEAD 策略、DISPATCHING 租约回收与乱序回调拦截；
//   - 演练 C：下游雪崩（500）、指数退避死信、River 事务告警与批量重放闭环。
//
// 每个演练使用独立的 drill-<ts> 项目标识，并在结束时自动清理演练数据，绝不污染开发库；
// 所有日志与输出均不打印数据库连接串或任何密钥明文。
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lize-y/x1ayu_job/internal/domain/alert"
	"github.com/lize-y/x1ayu_job/internal/domain/scheduler"
	"github.com/lize-y/x1ayu_job/internal/platform/config"
	"github.com/lize-y/x1ayu_job/internal/platform/db"
	"github.com/lize-y/x1ayu_job/internal/platform/metrics"
	"github.com/lize-y/x1ayu_job/internal/platform/observability"
	"github.com/lize-y/x1ayu_job/internal/platform/queue"
	"github.com/lize-y/x1ayu_job/internal/transport/httpcallback"
	"github.com/lize-y/x1ayu_job/migrations"
)

const (
	// defaultDrillScope 为默认执行的演练范围（全部三组）。
	defaultDrillScope = "all"
	// defaultDrillCount 为演练 A 默认创建的 PENDING 执行记录数量。
	defaultDrillCount = 100
	// defaultParentEnvPath 为当工作目录不存在 .env 时的主仓默认 .env 路径（仅用于本机演示复现）。
	defaultParentEnvPath = "/home/x1ayu/code/github/x1ayu_job/.env"
	// drillProjectPrefix 为演练项目标识前缀，项目标识形如 drill-<ts> 或 drill-<ts>-a。
	drillProjectPrefix = "drill-"
	// drillKeyID 为演练接入点的签名密钥版本号；密钥内容每次演练随机生成，绝不落盘或打印。
	drillKeyID = "k_drill_v1"
	// drillHTTPTimeout 为演练接入点的 HTTP 超时预算；需严格满足 http_timeout <= 0.5 * dispatch_lease_ttl。
	drillHTTPTimeout = 2000 * time.Millisecond
	// drillRunTimeout 为单次 drill 进程的全局超时上限。
	drillRunTimeout = 3 * time.Minute
	// gracefulStopTimeout 为本地 HTTP 服务的优雅停机超时。
	gracefulStopTimeout = 5 * time.Second
	// reportedLogEntries 为输出日志摘要时保留的最大条数。
	reportedLogEntries = 12
)

// drillOptions 表示命令行参数解析结果。
type drillOptions struct {
	// Scope 为演练范围：all、A、B 或 C（大小写不敏感）。
	Scope string
	// Count 为演练 A 任务数。
	Count int
}

// drillEnv 聚合一次演练运行所需的全部依赖，生命周期与进程一致。
type drillEnv struct {
	pool      *pgxpool.Pool
	store     *scheduler.Store
	recorder  *metrics.Recorder
	callback  *callbackServer
	gateway   *controlledGateway
	logger    *slog.Logger
	projectID string
	endpoint  scheduler.ProjectEndpoint
}

func main() {
	if err := run(); err != nil {
		// 同时输出到终端标准错误与结构化日志，确保演练失败时终端能直接看到原因；
		// 严禁在错误信息中携带数据库连接串或任何密钥明文。
		fmt.Fprintf(os.Stderr, "drill 演练退出异常: %v\n", err)
		slog.Error("drill 演练退出异常", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func run() error {
	opts, err := parseOptions(os.Args[1:], os.Stderr)
	if err != nil {
		return err
	}

	// 演练输出统一使用离屏日志文件，仅摘要打印；标准输出用于输出结构化最终结果。
	rawLogs, logErr := os.CreateTemp("", "x1ayu-drill-*.log")
	if logErr != nil {
		return fmt.Errorf("drill: 创建日志文件失败: %w", logErr)
	}
	logPath := rawLogs.Name()
	defer func() {
		// 演练结束保留日志文件仅用于本地排障；清理失败不影响演练结论。
		_ = rawLogs.Close()
	}()

	logger := observability.NewLogger(slog.LevelDebug, rawLogs)
	slog.SetDefault(logger)

	if err := loadEnvFiles(); err != nil {
		return err
	}
	databaseURL := envValue("DATABASE_URL")
	if databaseURL == "" {
		return errors.New("drill: DATABASE_URL 不能为空（请设置环境变量或 .env）")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, drillRunTimeout)
	defer cancel()

	pool, poolErr := db.NewPool(ctx, databaseURL)
	if poolErr != nil {
		return fmt.Errorf("drill: %w", poolErr)
	}
	defer pool.Close()
	if migrateErr := db.Migrate(ctx, pool, migrations.FS); migrateErr != nil {
		return fmt.Errorf("drill: %w", migrateErr)
	}
	if riverErr := queue.RunMigrations(ctx, pool); riverErr != nil {
		return fmt.Errorf("drill: %w", riverErr)
	}
	fmt.Println("✓ 数据库连接与迁移完成：业务迁移（goose）与 River 队列迁移均已就绪")

	if err := runScopes(ctx, pool, logger, opts); err != nil {
		return err
	}
	fmt.Printf("drill 日志文件：%s\n", logPath)
	return nil
}

// parseOptions 解析与校验命令行参数。
func parseOptions(args []string, errOut io.Writer) (drillOptions, error) {
	fs := flag.NewFlagSet("drill", flag.ContinueOnError)
	fs.SetOutput(errOut)
	scope := fs.String("drill", defaultDrillScope, "演练范围：all|A|B|C")
	count := fs.Int("count", defaultDrillCount, "演练 A 创建的 PENDING 执行记录数量")
	if err := fs.Parse(args); err != nil {
		return drillOptions{}, fmt.Errorf("drill: 解析命令行参数失败: %w", err)
	}
	normalized, ok := normalizeScope(*scope)
	if !ok {
		return drillOptions{}, fmt.Errorf("drill: 不支持的 -drill=%q，仅支持 all、A、B、C", *scope)
	}
	if *count <= 0 {
		return drillOptions{}, errors.New("drill: -count 必须大于 0")
	}
	return drillOptions{Scope: normalized, Count: *count}, nil
}

// normalizeScope 将演练范围归一化为 all、A、B 或 C。
func normalizeScope(raw string) (string, bool) {
	switch upper := normalizeUpper(raw); upper {
	case "ALL":
		return "all", true
	case "A":
		return "A", true
	case "B":
		return "B", true
	case "C":
		return "C", true
	default:
		return "", false
	}
}

// normalizeUpper 去除首尾空白并转为大写，避免额外依赖 strings 引入的干扰判断。
func normalizeUpper(raw string) string {
	out := make([]byte, 0, len(raw))
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			continue
		}
		if c >= 'a' && c <= 'z' {
			c = c - 'a' + 'A'
		}
		out = append(out, c)
	}
	return string(out)
}

// loadEnvFiles 按 ".env"、主仓默认 .env 的顺序加载环境变量（不覆盖已有系统环境变量）。
func loadEnvFiles() error {
	if err := config.LoadDotEnv(".env"); err != nil {
		return err
	}
	if envValue("DATABASE_URL") != "" {
		return nil
	}
	// 当工作目录（如 git worktree）不存在 .env 时，回退读取主仓的 .env 以便一键复现；
	// 若主仓路径也不存在则静默忽略，由后续校验给出明确错误。
	if parent := filepath.Clean(defaultParentEnvPath); parent != ".env" {
		if err := config.LoadDotEnv(parent); err != nil {
			return err
		}
	}
	return nil
}

// envValue 读取并裁剪环境变量值。
func envValue(key string) string {
	return strings.TrimSpace(os.Getenv(key))
}

// runScopes 按演练范围依次执行，并对全部演练结果输出汇总。
func runScopes(ctx context.Context, pool *pgxpool.Pool, logger *slog.Logger, opts drillOptions) error {
	stamp := time.Now().UTC().Format("20060102150405")
	env, envErr := createEnv(ctx, pool, logger, stamp)
	if envErr != nil {
		return envErr
	}
	defer func() {
		closeErr := env.closeServers(ctx)
		cleanupErr := cleanupProject(ctx, pool, env.projectID)
		if cleanupErr != nil {
			fmt.Printf("⚠ 清理演练数据失败：%v\n", cleanupErr)
		}
		if closeErr != nil {
			fmt.Printf("⚠ 关闭本地演练服务失败：%v\n", closeErr)
		}
	}()

	var (
		reportA *drillAMetrics
		reportB *drillBMetrics
		reportC *drillCMetrics
	)
	if opts.Scope == "all" || opts.Scope == "A" {
		metricsA, runErr := runDrillA(ctx, env, opts.Count)
		if runErr != nil {
			return runErr
		}
		reportA = &metricsA
	}
	if opts.Scope == "all" || opts.Scope == "B" {
		metricsB, runErr := runDrillB(ctx, env)
		if runErr != nil {
			return runErr
		}
		reportB = &metricsB
	}
	if opts.Scope == "all" || opts.Scope == "C" {
		metricsC, runErr := runDrillC(ctx, env)
		if runErr != nil {
			return runErr
		}
		reportC = &metricsC
	}

	printSummary(env.projectID, opts, reportA, reportB, reportC)
	if cleanupErr := cleanupProject(ctx, pool, env.projectID); cleanupErr != nil {
		return fmt.Errorf("drill: 清理演练数据失败: %w", cleanupErr)
	}
	fmt.Printf("✓ 已清理演练数据：project_id=%s（job_attempts、job_runs、job_definitions、project_endpoints、river_job）\n", env.projectID)
	return nil
}

// createEnv 构造与进程同生命周期的演练依赖：River 事务入队器、指标采集器、
// 真实 httpcallback + /metrics HTTP 服务与基于 pkg/jobsdk 的可控下游网关。
func createEnv(ctx context.Context, pool *pgxpool.Pool, logger *slog.Logger, stamp string) (drillEnv, error) {
	projectID := drillProjectPrefix + stamp

	riverClient, riverErr := queue.NewInsertOnlyClient(pool, logger)
	if riverErr != nil {
		return drillEnv{}, fmt.Errorf("drill: 创建 River 事务入队客户端失败: %w", riverErr)
	}
	store, storeErr := scheduler.NewStoreWithAlertEnqueuer(pool, alert.NewEnqueuer(riverClient))
	if storeErr != nil {
		return drillEnv{}, fmt.Errorf("drill: 创建调度存储失败: %w", storeErr)
	}

	recorder := metrics.NewRecorder(metrics.Config{
		Logger: logger,
		BacklogProvider: func(queryCtx context.Context) (metrics.BacklogSnapshot, error) {
			counts, err := store.CountBacklog(queryCtx)
			if err != nil {
				return metrics.BacklogSnapshot{}, err
			}
			riverPending, err := queue.CountPendingJobs(queryCtx, pool)
			if err != nil {
				return metrics.BacklogSnapshot{}, err
			}
			return metrics.BacklogSnapshot{
				PendingRuns:      counts.Pending,
				RetryWaitRuns:    counts.RetryWait,
				RiverJobsPending: riverPending,
			}, nil
		},
	})
	store.SetMetricsRecorder(recorder)

	cbSrv, cbErr := startCallbackServer(ctx, store, recorder, logger)
	if cbErr != nil {
		return drillEnv{}, cbErr
	}
	activeSecret, secretErr := scheduler.NewRandomToken(16)
	if secretErr != nil {
		_ = cbSrv.Close(ctx)
		return drillEnv{}, fmt.Errorf("drill: 生成演练接入点密钥失败: %w", secretErr)
	}
	gw, gwErr := startControlledGateway(ctx, projectID, drillKeyID, activeSecret, logger)
	if gwErr != nil {
		_ = cbSrv.Close(ctx)
		return drillEnv{}, gwErr
	}

	endpoint, epErr := store.CreateEndpoint(ctx, scheduler.CreateEndpointParams{
		ProjectID:     projectID,
		Name:          "演练接入点（drill）",
		BaseURL:       gw.url,
		ActiveKeyID:   drillKeyID,
		ActiveSecret:  activeSecret,
		HTTPTimeoutMS: int(drillHTTPTimeout / time.Millisecond),
		Status:        scheduler.EndpointStatusActive,
	})
	if epErr != nil {
		_ = gw.Close(ctx)
		_ = cbSrv.Close(ctx)
		return drillEnv{}, fmt.Errorf("drill: 创建演练接入点失败: %w", epErr)
	}

	return drillEnv{
		pool:      pool,
		store:     store,
		recorder:  recorder,
		callback:  cbSrv,
		gateway:   gw,
		logger:    logger,
		projectID: projectID,
		endpoint:  endpoint,
	}, nil
}

// closeServers 优雅关闭本地回调服务与可控下游网关。
func (e *drillEnv) closeServers(ctx context.Context) error {
	var errs []error
	if e.gateway != nil {
		if err := e.gateway.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if e.callback != nil {
		if err := e.callback.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// cleanupProject 删除指定演练项目下的全部测试数据，确保不污染开发库。
func cleanupProject(ctx context.Context, pool *pgxpool.Pool, projectID string) error {
	cleanupCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if _, err := pool.Exec(cleanupCtx,
		`DELETE FROM river_job WHERE kind = $1 AND args->>'project_id' = $2`,
		alert.JobKind, projectID,
	); err != nil {
		return fmt.Errorf("清理 River 告警任务失败: %w", err)
	}
	if _, err := pool.Exec(cleanupCtx,
		`DELETE FROM job_attempts WHERE run_id IN (SELECT run_id FROM job_runs WHERE project_id = $1)`,
		projectID,
	); err != nil {
		return fmt.Errorf("清理 job_attempts 失败: %w", err)
	}
	for _, stmt := range []string{
		`DELETE FROM job_runs WHERE project_id = $1`,
		`DELETE FROM job_definitions WHERE project_id = $1`,
		`DELETE FROM project_endpoints WHERE project_id = $1`,
	} {
		if _, err := pool.Exec(cleanupCtx, stmt, projectID); err != nil {
			return fmt.Errorf("清理演练数据失败: %w", err)
		}
	}
	return nil
}

// callbackServer 为挂在本地随机端口上的真实 httpcallback 路由与 /metrics 处理器。
type callbackServer struct {
	server *http.Server
	addr   string
}

// baseURL 返回回调入口前缀，供 Dispatcher 的 CallbackBaseURL 使用。
func (c *callbackServer) baseURL() string {
	return "http://" + c.addr + "/api/v1/callbacks/runs"
}

// metricsURL 返回 /metrics 抓取地址。
func (c *callbackServer) metricsURL() string {
	return "http://" + c.addr + "/metrics"
}

// Close 优雅关闭本地 HTTP 服务。
func (c *callbackServer) Close(ctx context.Context) error {
	if c == nil || c.server == nil {
		return nil
	}
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), gracefulStopTimeout)
	defer cancel()
	if err := c.server.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		// 优雅停机超时时强制关闭本地端口作为兜底，保证演练收尾不产生噪声失败。
		if closeErr := c.server.Close(); closeErr != nil && !errors.Is(closeErr, http.ErrServerClosed) {
			return fmt.Errorf("drill: 关闭本地回调服务失败: %w", closeErr)
		}
	}
	return nil
}

// startCallbackServer 在随机本地端口启动 httpcallback 路由 + /metrics，并用 TraceWithLogger 包装。
func startCallbackServer(ctx context.Context, store *scheduler.Store, recorder *metrics.Recorder, logger *slog.Logger) (*callbackServer, error) {
	mux := http.NewServeMux()
	mux.Handle("/api/v1/callbacks/runs/", httpcallback.NewHandler(store).Routes())
	mux.Handle("GET /metrics", recorder.Handler())

	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("drill: 监听本地回调端口失败: %w", err)
	}
	srv := &http.Server{
		Handler:           observability.TraceWithLogger(logger, mux),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	go func() {
		if serveErr := srv.Serve(listener); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			logger.Error("drill 本地回调服务异常退出", slog.String("error", serveErr.Error()))
		}
	}()
	return &callbackServer{server: srv, addr: listener.Addr().String()}, nil
}
