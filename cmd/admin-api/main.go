// admin-api 为 x1ayu_job 单进程多角色入口，负责配置加载、依赖注入、按需迁移、初始管理员创建、
// 按 RUN_MODE 启动管理台与调度器后台循环，以及统一优雅停机。
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/riverqueue/river"

	"github.com/lize-y/x1ayu_job/internal/domain/alert"
	"github.com/lize-y/x1ayu_job/internal/domain/audit"
	"github.com/lize-y/x1ayu_job/internal/domain/auth"
	"github.com/lize-y/x1ayu_job/internal/domain/scheduler"
	"github.com/lize-y/x1ayu_job/internal/platform/config"
	"github.com/lize-y/x1ayu_job/internal/platform/db"
	"github.com/lize-y/x1ayu_job/internal/platform/ipallow"
	"github.com/lize-y/x1ayu_job/internal/platform/metrics"
	"github.com/lize-y/x1ayu_job/internal/platform/observability"
	"github.com/lize-y/x1ayu_job/internal/platform/queue"
	"github.com/lize-y/x1ayu_job/internal/transport/httpadmin"
	"github.com/lize-y/x1ayu_job/internal/transport/httpcallback"
	"github.com/lize-y/x1ayu_job/migrations"
)

func main() {
	if err := run(); err != nil {
		slog.Error("admin-api 退出异常", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func run() error {
	if err := config.LoadDotEnv(".env"); err != nil {
		return err
	}

	cfg, err := config.FromEnv()
	if err != nil {
		return err
	}

	logger := observability.NewLogger(cfg.LogLevel, os.Stdout)
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := db.NewPool(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	if cfg.AutoMigrate {
		if migrateErr := db.Migrate(ctx, pool, migrations.FS); migrateErr != nil {
			return migrateErr
		}
		logger.InfoContext(ctx, "数据库迁移执行完成")
	}
	if riverMigrateErr := queue.RunMigrations(ctx, pool); riverMigrateErr != nil {
		return riverMigrateErr
	}
	logger.InfoContext(ctx, "River 队列表迁移执行完成")

	authStore := auth.NewStore(pool)
	auditLogger := audit.New(pool)

	if cfg.AdminInitPassword != "" {
		created, initErr := authStore.EnsureInitialAdmin(ctx, cfg.AdminInitUser, cfg.AdminInitPassword)
		if initErr != nil {
			return initErr
		}
		logger.InfoContext(ctx, "初始管理员检查完成",
			slog.String("username", cfg.AdminInitUser),
			slog.Bool("created", created),
		)
	} else {
		logger.WarnContext(ctx, "未设置 ADMIN_INIT_PASSWORD，跳过初始管理员创建")
	}

	alertStore, alertStoreErr := alert.NewAlertStoreWithConfig(alert.StoreConfig{
		Pool:              pool,
		DefaultWebhookURL: cfg.DingTalkWebhookURL,
		DefaultSecret:     cfg.DingTalkSecret,
		Timeout:           cfg.DingTalkTimeout,
		AppEnv:            cfg.AppEnv,
		Logger:            logger,
	})
	if alertStoreErr != nil {
		return alertStoreErr
	}
	alertAggregator := alert.NewAggregator(alert.AggregatorConfig{
		Policies:          alertStore,
		DefaultWebhookURL: cfg.DingTalkWebhookURL,
		DefaultSecret:     cfg.DingTalkSecret,
		Logger:            logger,
		AppEnv:            cfg.AppEnv,
		Timeout:           cfg.DingTalkTimeout,
	})
	alertWorker, workerErr := alert.NewAlertWorker(alert.WorkerConfig{
		Settings:   alertStore,
		Pool:       pool,
		Aggregator: alertAggregator,
		Logger:     logger,
		AppEnv:     cfg.AppEnv,
		Timeout:    cfg.DingTalkTimeout,
	})
	if workerErr != nil {
		return workerErr
	}
	workers := river.NewWorkers()
	river.AddWorker(workers, alertWorker)

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	adminEnabled := cfg.RunMode == config.RunModeAll || cfg.RunMode == config.RunModeAdmin
	schedulerEnabled := cfg.RunMode == config.RunModeAll || cfg.RunMode == config.RunModeScheduler
	workerEnabled := cfg.RunMode == config.RunModeAll || cfg.RunMode == config.RunModeWorker

	riverConfig := queue.Config{
		Logger:          logger,
		Workers:         workers,
		MaxAttempts:     5,
		SoftStopTimeout: 10 * time.Second,
	}
	if workerEnabled {
		maxWorkers := cfg.SchedulerConcurrency
		if maxWorkers <= 0 {
			maxWorkers = 8
		}
		riverConfig.Queues = map[string]river.QueueConfig{
			river.QueueDefault: {MaxWorkers: maxWorkers},
		}
	}
	riverClient, riverClientErr := queue.NewClient(pool, riverConfig)
	if riverClientErr != nil {
		return fmt.Errorf("admin-api: %w", riverClientErr)
	}

	schedulerStore, schedulerStoreErr := scheduler.NewStoreWithAlertEnqueuer(pool, alert.NewEnqueuer(riverClient))
	if schedulerStoreErr != nil {
		return schedulerStoreErr
	}

	// 指标采集器每次启动使用独立 Registry，不污染全局 DefaultRegisterer；
	// 积压指标只在抓取 /metrics 时经轻量 Collector 实时查询，无需后台轮询。
	metricsRecorder := metrics.NewRecorder(metrics.Config{
		Logger: logger,
		BacklogProvider: func(queryCtx context.Context) (metrics.BacklogSnapshot, error) {
			counts, err := schedulerStore.CountBacklog(queryCtx)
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
	schedulerStore.SetMetricsRecorder(metricsRecorder)
	alertAggregator.SetMetricsRecorder(metricsRecorder)

	var (
		httpSrv    *http.Server
		runnerDone chan struct{}
	)
	errCh := make(chan error, 3)

	if adminEnabled {
		authService := auth.NewService(authStore, authStore, auditLogger, auth.SessionConfig{
			TTL:          cfg.SessionTTL,
			CookieSecure: cfg.CookieSecure,
		})
		authSvc := httpadmin.NewSessionAPI(authService)
		userSvc := auth.NewUserService(authStore, auditLogger)
		roleSvc := auth.NewRoleService(authStore, auditLogger)
		menuSvc := auth.NewMenuService(authStore, auditLogger)

		ipAllowStore, ipAllowErr := ipallow.NewStore(ipallow.StoreConfig{
			Pool:           pool,
			TrustedProxies: cfg.TrustedProxies,
			Bypass:         cfg.IPAllowlistBypass,
			Logger:         logger,
		})
		if ipAllowErr != nil {
			return fmt.Errorf("admin-api: 初始化 IP 白名单失败: %w", ipAllowErr)
		}

		renderer, renderErr := httpadmin.NewRenderer()
		if renderErr != nil {
			return renderErr
		}
		handler := httpadmin.NewHandler(authSvc, userSvc, roleSvc, menuSvc, schedulerStore, schedulerStore, schedulerStore, auditLogger, renderer)
		handler.SetAlerts(alertStore)
		handler.SetIPAllowlist(ipAllowStore)

		// 管理台与外部网关回调共享同一端口：回调独立路由且不经过 Session/CSRF 及管理台 IP 白名单。
		rootMux := http.NewServeMux()
		rootMux.Handle("/", ipAllowStore.Middleware(ipallow.ScopeAdmin, handler.Routes()))
		rootMux.Handle("/api/v1/callbacks/runs/", httpcallback.NewHandler(schedulerStore).Routes())
		// /metrics 由 METRICS_ENABLED 控制，直接挂在根 ServeMux 并受 /metrics 独立 IP 白名单保护。
		if cfg.MetricsEnabled {
			rootMux.Handle("GET /metrics", ipAllowStore.Middleware(ipallow.ScopeMetrics, metricsRecorder.Handler()))
		}

		httpSrv = &http.Server{
			Addr:              cfg.HTTPAddr,
			Handler:           observability.TraceWithLogger(logger, rootMux),
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       15 * time.Second,
			WriteTimeout:      30 * time.Second,
			IdleTimeout:       60 * time.Second,
		}
		go func() {
			if serveErr := httpSrv.ListenAndServe(); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
				errCh <- fmt.Errorf("admin-api: HTTP 服务异常退出: %w", serveErr)
			}
		}()
		logger.InfoContext(ctx, "管理台 HTTP 服务启动",
			slog.String("run_mode", cfg.RunMode),
			slog.String("http_addr", cfg.HTTPAddr),
			slog.Bool("metrics_enabled", cfg.MetricsEnabled),
		)
	}

	if schedulerEnabled {
		dispatcher, dispatchErr := scheduler.NewDispatcher(scheduler.DispatcherConfig{
			Store:           schedulerStore,
			Logger:          logger,
			CallbackBaseURL: cfg.SchedulerCallbackBaseURL,
			Metrics:         metricsRecorder,
		})
		if dispatchErr != nil {
			return dispatchErr
		}
		runner, runnerErr := scheduler.NewRunner(scheduler.RunnerConfig{
			Store:            schedulerStore,
			Dispatcher:       dispatcher,
			ErrorReporter:    alertAggregator,
			PlanInterval:     cfg.SchedulerPlanInterval,
			PollInterval:     cfg.SchedulerPollInterval,
			PlanBatchSize:    cfg.SchedulerPlanBatchSize,
			ClaimBatchSize:   cfg.SchedulerClaimBatchSize,
			ReclaimInterval:  cfg.SchedulerReclaimInterval,
			ReclaimBatchSize: cfg.SchedulerReclaimBatchSize,
			Concurrency:      cfg.SchedulerConcurrency,
			DispatchLeaseTTL: cfg.SchedulerDispatchLeaseTTL,
			Logger:           logger,
		})
		if runnerErr != nil {
			return runnerErr
		}

		runnerDone = make(chan struct{})
		go func() {
			defer close(runnerDone)
			if runErr := runner.Run(runCtx); runErr != nil {
				select {
				case errCh <- fmt.Errorf("admin-api: 调度器后台循环异常退出: %w", runErr):
				default:
				}
			}
		}()
		logger.InfoContext(ctx, "调度器后台循环启动",
			slog.String("run_mode", cfg.RunMode),
			slog.Duration("plan_interval", cfg.SchedulerPlanInterval),
			slog.Duration("poll_interval", cfg.SchedulerPollInterval),
			slog.Int("plan_batch_size", cfg.SchedulerPlanBatchSize),
			slog.Int("claim_batch_size", cfg.SchedulerClaimBatchSize),
			slog.Duration("reclaim_interval", cfg.SchedulerReclaimInterval),
			slog.Int("reclaim_batch_size", cfg.SchedulerReclaimBatchSize),
			slog.Int("concurrency", cfg.SchedulerConcurrency),
			slog.Duration("dispatch_lease_ttl", cfg.SchedulerDispatchLeaseTTL),
		)
	}

	if workerEnabled {
		if startErr := riverClient.Start(runCtx); startErr != nil {
			return fmt.Errorf("admin-api: 启动 River Worker 失败: %w", startErr)
		}
		logger.InfoContext(ctx, "River 异步告警 Worker 启动",
			slog.String("run_mode", cfg.RunMode),
			slog.Int("max_workers", riverConfig.Queues[river.QueueDefault].MaxWorkers),
		)
	}

	var firstErr error
	select {
	case <-ctx.Done():
		logger.InfoContext(ctx, "收到停机信号，开始优雅停机")
	case firstErr = <-errCh:
		logger.ErrorContext(ctx, "组件异常退出，开始停机", slog.String("error", firstErr.Error()))
	}

	cancelRun()

	if httpSrv != nil {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
		shutdownErr := httpSrv.Shutdown(shutdownCtx)
		shutdownCancel()
		if shutdownErr != nil && firstErr == nil {
			firstErr = fmt.Errorf("admin-api: 优雅停机失败: %w", shutdownErr)
		}
	}
	if runnerDone != nil {
		<-runnerDone
	}
	if workerEnabled {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
		stopErr := riverClient.Stop(stopCtx)
		stopCancel()
		if stopErr != nil && firstErr == nil {
			firstErr = fmt.Errorf("admin-api: 停止 River Worker 失败: %w", stopErr)
		}
	}
	flushCtx, flushCancel := context.WithTimeout(context.Background(), 5*time.Second)
	flushErr := alertAggregator.Close(flushCtx)
	flushCancel()
	if flushErr != nil && firstErr == nil {
		firstErr = fmt.Errorf("admin-api: 冲刷告警聚合桶失败: %w", flushErr)
	}

	if firstErr != nil {
		return firstErr
	}
	logger.InfoContext(context.Background(), "x1ayu_job 已停止", slog.String("run_mode", cfg.RunMode))
	return nil
}
