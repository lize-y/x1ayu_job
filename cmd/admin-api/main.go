// admin-api 为 x1ayu_job 管理台入口，负责配置加载、依赖注入、数据库迁移、初始管理员创建与优雅停机。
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

	"github.com/lize-y/x1ayu_job/internal/admin"
	"github.com/lize-y/x1ayu_job/internal/audit"
	"github.com/lize-y/x1ayu_job/internal/auth"
	"github.com/lize-y/x1ayu_job/internal/config"
	"github.com/lize-y/x1ayu_job/internal/db"
	"github.com/lize-y/x1ayu_job/internal/observability"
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

	store := auth.NewStore(pool)
	auditLogger := audit.New(pool)

	if cfg.AdminInitPassword != "" {
		created, initErr := store.EnsureInitialAdmin(ctx, cfg.AdminInitUser, cfg.AdminInitPassword)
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

	authSvc := auth.NewService(store, store, auditLogger, auth.SessionConfig{
		TTL:          cfg.SessionTTL,
		CookieSecure: cfg.CookieSecure,
	})
	userSvc := auth.NewUserService(store, auditLogger)
	roleSvc := auth.NewRoleService(store, auditLogger)
	menuSvc := auth.NewMenuService(store, auditLogger)

	renderer, err := admin.NewRenderer()
	if err != nil {
		return err
	}
	handler := admin.NewHandler(authSvc, userSvc, roleSvc, menuSvc, renderer)

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           observability.TraceWithLogger(logger, handler.Routes()),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.ListenAndServe()
	}()

	logger.InfoContext(ctx, "admin-api 启动", slog.String("http_addr", cfg.HTTPAddr))

	select {
	case serveErr := <-errCh:
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			return fmt.Errorf("admin-api: HTTP 服务异常退出: %w", serveErr)
		}
		return nil
	case <-ctx.Done():
		logger.InfoContext(ctx, "收到停机信号，开始优雅停机")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("admin-api: 优雅停机失败: %w", err)
		}
		if serveErr := <-errCh; serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			return fmt.Errorf("admin-api: HTTP 服务关闭异常: %w", serveErr)
		}
		logger.InfoContext(ctx, "admin-api 已停止")
		return nil
	}
}
