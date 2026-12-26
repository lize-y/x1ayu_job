package config

import (
	"log/slog"
	"testing"
	"time"
)

func TestFromEnv(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://user:pass@localhost:5432/db?sslmode=disable")
	t.Setenv("RUN_MODE", "")
	t.Setenv("HTTP_ADDR", "")
	t.Setenv("SESSION_TTL", "")
	t.Setenv("COOKIE_SECURE", "")
	t.Setenv("AUTO_MIGRATE", "")
	t.Setenv("ADMIN_INIT_USER", "")
	t.Setenv("ADMIN_INIT_PASSWORD", "")
	t.Setenv("LOG_LEVEL", "")
	t.Setenv("SCHEDULER_PLAN_INTERVAL", "")
	t.Setenv("SCHEDULER_POLL_INTERVAL", "")
	t.Setenv("SCHEDULER_PLAN_BATCH_SIZE", "")
	t.Setenv("SCHEDULER_CLAIM_BATCH_SIZE", "")
	t.Setenv("SCHEDULER_CONCURRENCY", "")
	t.Setenv("SCHEDULER_CALLBACK_BASE_URL", "")

	cfg, err := FromEnv()
	if err != nil {
		t.Fatalf("FromEnv 返回错误: %v", err)
	}
	if cfg.RunMode != RunModeAll {
		t.Fatalf("RunMode = %q，期望 %q", cfg.RunMode, RunModeAll)
	}
	if cfg.HTTPAddr != ":8080" {
		t.Fatalf("HTTPAddr = %q，期望 :8080", cfg.HTTPAddr)
	}
	if cfg.SessionTTL != 24*time.Hour {
		t.Fatalf("SessionTTL = %v，期望 24h", cfg.SessionTTL)
	}
	if cfg.CookieSecure || cfg.AutoMigrate {
		t.Fatal("默认 CookieSecure 与 AutoMigrate 应为 false")
	}
	if cfg.AdminInitUser != "admin" || cfg.LogLevel != slog.LevelInfo {
		t.Fatalf("默认管理员或日志级别异常: user=%q level=%v", cfg.AdminInitUser, cfg.LogLevel)
	}
	if cfg.SchedulerPlanInterval != time.Second || cfg.SchedulerPollInterval != 500*time.Millisecond {
		t.Fatalf("调度器默认间隔异常: plan=%v poll=%v", cfg.SchedulerPlanInterval, cfg.SchedulerPollInterval)
	}
	if cfg.SchedulerPlanBatchSize != 50 || cfg.SchedulerClaimBatchSize != 20 || cfg.SchedulerConcurrency != 8 {
		t.Fatalf("调度器默认批量参数异常: plan=%d claim=%d concurrency=%d",
			cfg.SchedulerPlanBatchSize, cfg.SchedulerClaimBatchSize, cfg.SchedulerConcurrency)
	}
	if cfg.SchedulerCallbackBaseURL != "" {
		t.Fatalf("SchedulerCallbackBaseURL = %q，期望为空", cfg.SchedulerCallbackBaseURL)
	}
}

func TestFromEnvCustomValues(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://user:pass@localhost:5432/db?sslmode=disable")
	t.Setenv("HTTP_ADDR", ":9090")
	t.Setenv("SESSION_TTL", "30m")
	t.Setenv("COOKIE_SECURE", "true")
	t.Setenv("AUTO_MIGRATE", "1")
	t.Setenv("ADMIN_INIT_USER", "root")
	t.Setenv("ADMIN_INIT_PASSWORD", "init-pass")
	t.Setenv("LOG_LEVEL", "debug")
	t.Setenv("RUN_MODE", "scheduler")
	t.Setenv("SCHEDULER_PLAN_INTERVAL", "2s")
	t.Setenv("SCHEDULER_POLL_INTERVAL", "250ms")
	t.Setenv("SCHEDULER_PLAN_BATCH_SIZE", "100")
	t.Setenv("SCHEDULER_CLAIM_BATCH_SIZE", "30")
	t.Setenv("SCHEDULER_CONCURRENCY", "12")
	t.Setenv("SCHEDULER_CALLBACK_BASE_URL", "http://127.0.0.1:8080/api/v1/callbacks/runs")

	cfg, err := FromEnv()
	if err != nil {
		t.Fatalf("FromEnv 返回错误: %v", err)
	}
	if cfg.RunMode != RunModeScheduler {
		t.Fatalf("RunMode = %q，期望 %q", cfg.RunMode, RunModeScheduler)
	}
	if cfg.HTTPAddr != ":9090" || cfg.SessionTTL != 30*time.Minute {
		t.Fatalf("地址或 TTL 解析异常: %+v", cfg)
	}
	if !cfg.CookieSecure || !cfg.AutoMigrate {
		t.Fatalf("布尔配置解析异常: %+v", cfg)
	}
	if cfg.AdminInitUser != "root" || cfg.AdminInitPassword != "init-pass" {
		t.Fatalf("管理员配置解析异常: %+v", cfg)
	}
	if cfg.LogLevel != slog.LevelDebug {
		t.Fatalf("日志级别 = %v，期望 debug", cfg.LogLevel)
	}
	if cfg.SchedulerPlanInterval != 2*time.Second || cfg.SchedulerPollInterval != 250*time.Millisecond {
		t.Fatalf("调度器间隔解析异常: plan=%v poll=%v", cfg.SchedulerPlanInterval, cfg.SchedulerPollInterval)
	}
	if cfg.SchedulerPlanBatchSize != 100 || cfg.SchedulerClaimBatchSize != 30 || cfg.SchedulerConcurrency != 12 {
		t.Fatalf("调度器批量参数解析异常: plan=%d claim=%d concurrency=%d",
			cfg.SchedulerPlanBatchSize, cfg.SchedulerClaimBatchSize, cfg.SchedulerConcurrency)
	}
	if cfg.SchedulerCallbackBaseURL != "http://127.0.0.1:8080/api/v1/callbacks/runs" {
		t.Fatalf("SchedulerCallbackBaseURL = %q", cfg.SchedulerCallbackBaseURL)
	}
}

func TestFromEnvErrors(t *testing.T) {
	tests := []struct {
		name  string
		key   string
		value string
		setDB bool
	}{
		{name: "缺少 DATABASE_URL", setDB: false},
		{name: "SESSION_TTL 非法", key: "SESSION_TTL", value: "abc", setDB: true},
		{name: "SESSION_TTL 非正数", key: "SESSION_TTL", value: "-1m", setDB: true},
		{name: "COOKIE_SECURE 非法", key: "COOKIE_SECURE", value: "maybe", setDB: true},
		{name: "AUTO_MIGRATE 非法", key: "AUTO_MIGRATE", value: "yes-please", setDB: true},
		{name: "LOG_LEVEL 非法", key: "LOG_LEVEL", value: "verbose", setDB: true},
		{name: "RUN_MODE 非法", key: "RUN_MODE", value: "worker", setDB: true},
		{name: "SCHEDULER_PLAN_INTERVAL 非法", key: "SCHEDULER_PLAN_INTERVAL", value: "abc", setDB: true},
		{name: "SCHEDULER_PLAN_INTERVAL 非正数", key: "SCHEDULER_PLAN_INTERVAL", value: "0s", setDB: true},
		{name: "SCHEDULER_POLL_INTERVAL 非正数", key: "SCHEDULER_POLL_INTERVAL", value: "-500ms", setDB: true},
		{name: "SCHEDULER_PLAN_BATCH_SIZE 非法", key: "SCHEDULER_PLAN_BATCH_SIZE", value: "many", setDB: true},
		{name: "SCHEDULER_CLAIM_BATCH_SIZE 非正数", key: "SCHEDULER_CLAIM_BATCH_SIZE", value: "0", setDB: true},
		{name: "SCHEDULER_CONCURRENCY 非正数", key: "SCHEDULER_CONCURRENCY", value: "-1", setDB: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.setDB {
				t.Setenv("DATABASE_URL", "postgres://localhost/db")
			} else {
				t.Setenv("DATABASE_URL", "")
			}
			if tc.key != "" {
				t.Setenv(tc.key, tc.value)
			}
			if _, err := FromEnv(); err == nil {
				t.Fatal("期望返回配置解析错误")
			}
		})
	}
}
