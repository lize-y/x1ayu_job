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
	t.Setenv("SCHEDULER_RECLAIM_INTERVAL", "")
	t.Setenv("SCHEDULER_RECLAIM_BATCH_SIZE", "")
	t.Setenv("SCHEDULER_CONCURRENCY", "")
	t.Setenv("SCHEDULER_DISPATCH_LEASE_TTL", "")
	t.Setenv("SCHEDULER_CALLBACK_BASE_URL", "")
	t.Setenv("APP_ENV", "")
	t.Setenv("DEFAULT_LANG", "")
	t.Setenv("METRICS_ENABLED", "")
	t.Setenv("DINGTALK_WEBHOOK_URL", "")
	t.Setenv("DINGTALK_SECRET", "")
	t.Setenv("DINGTALK_TIMEOUT", "")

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
	if cfg.SchedulerReclaimInterval != 5*time.Second || cfg.SchedulerReclaimBatchSize != 20 {
		t.Fatalf("调度器租约回收默认参数异常: interval=%v batch=%d",
			cfg.SchedulerReclaimInterval, cfg.SchedulerReclaimBatchSize)
	}
	if cfg.SchedulerDispatchLeaseTTL != 60*time.Second {
		t.Fatalf("SchedulerDispatchLeaseTTL = %v，期望 60s", cfg.SchedulerDispatchLeaseTTL)
	}
	if cfg.SchedulerCallbackBaseURL != "" {
		t.Fatalf("SchedulerCallbackBaseURL = %q，期望为空", cfg.SchedulerCallbackBaseURL)
	}
	if cfg.AppEnv != "dev" || cfg.DefaultLang != "zh-CN" {
		t.Fatalf("默认运行环境或语言异常: env=%q lang=%q", cfg.AppEnv, cfg.DefaultLang)
	}
	if !cfg.MetricsEnabled {
		t.Fatal("默认 MetricsEnabled 应为 true")
	}
	if cfg.DingTalkWebhookURL != "" || cfg.DingTalkSecret != "" || cfg.DingTalkTimeout != 5*time.Second {
		t.Fatalf("默认钉钉告警配置异常: url=%q secret=%q timeout=%v",
			cfg.DingTalkWebhookURL, cfg.DingTalkSecret, cfg.DingTalkTimeout)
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
	t.Setenv("SCHEDULER_RECLAIM_INTERVAL", "2s")
	t.Setenv("SCHEDULER_RECLAIM_BATCH_SIZE", "15")
	t.Setenv("SCHEDULER_CONCURRENCY", "12")
	t.Setenv("SCHEDULER_DISPATCH_LEASE_TTL", "90s")
	t.Setenv("SCHEDULER_CALLBACK_BASE_URL", "http://127.0.0.1:8080/api/v1/callbacks/runs")
	t.Setenv("APP_ENV", "PROD")
	t.Setenv("DEFAULT_LANG", "en-us")
	t.Setenv("DINGTALK_WEBHOOK_URL", "https://oapi.dingtalk.com/robot/send?access_token=test-token")
	t.Setenv("DINGTALK_SECRET", "SEC_test_secret")
	t.Setenv("DINGTALK_TIMEOUT", "3s")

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
	if cfg.SchedulerReclaimInterval != 2*time.Second || cfg.SchedulerReclaimBatchSize != 15 {
		t.Fatalf("调度器租约回收参数解析异常: interval=%v batch=%d",
			cfg.SchedulerReclaimInterval, cfg.SchedulerReclaimBatchSize)
	}
	if cfg.SchedulerDispatchLeaseTTL != 90*time.Second {
		t.Fatalf("SchedulerDispatchLeaseTTL = %v，期望 90s", cfg.SchedulerDispatchLeaseTTL)
	}
	if cfg.SchedulerCallbackBaseURL != "http://127.0.0.1:8080/api/v1/callbacks/runs" {
		t.Fatalf("SchedulerCallbackBaseURL = %q", cfg.SchedulerCallbackBaseURL)
	}
	if cfg.AppEnv != "prod" || cfg.DefaultLang != "en-US" {
		t.Fatalf("运行环境或默认语言解析异常: env=%q lang=%q", cfg.AppEnv, cfg.DefaultLang)
	}
	if cfg.DingTalkWebhookURL != "https://oapi.dingtalk.com/robot/send?access_token=test-token" ||
		cfg.DingTalkSecret != "SEC_test_secret" || cfg.DingTalkTimeout != 3*time.Second {
		t.Fatalf("钉钉告警配置解析异常: url=%q secret=%q timeout=%v",
			cfg.DingTalkWebhookURL, cfg.DingTalkSecret, cfg.DingTalkTimeout)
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
		{name: "RUN_MODE 非法", key: "RUN_MODE", value: "consumer", setDB: true},
		{name: "SCHEDULER_PLAN_INTERVAL 非法", key: "SCHEDULER_PLAN_INTERVAL", value: "abc", setDB: true},
		{name: "SCHEDULER_PLAN_INTERVAL 非正数", key: "SCHEDULER_PLAN_INTERVAL", value: "0s", setDB: true},
		{name: "SCHEDULER_POLL_INTERVAL 非正数", key: "SCHEDULER_POLL_INTERVAL", value: "-500ms", setDB: true},
		{name: "SCHEDULER_PLAN_BATCH_SIZE 非法", key: "SCHEDULER_PLAN_BATCH_SIZE", value: "many", setDB: true},
		{name: "SCHEDULER_CLAIM_BATCH_SIZE 非正数", key: "SCHEDULER_CLAIM_BATCH_SIZE", value: "0", setDB: true},
		{name: "SCHEDULER_RECLAIM_INTERVAL 非法", key: "SCHEDULER_RECLAIM_INTERVAL", value: "abc", setDB: true},
		{name: "SCHEDULER_RECLAIM_INTERVAL 非正数", key: "SCHEDULER_RECLAIM_INTERVAL", value: "0s", setDB: true},
		{name: "SCHEDULER_RECLAIM_BATCH_SIZE 非正数", key: "SCHEDULER_RECLAIM_BATCH_SIZE", value: "0", setDB: true},
		{name: "SCHEDULER_CONCURRENCY 非正数", key: "SCHEDULER_CONCURRENCY", value: "-1", setDB: true},
		{name: "SCHEDULER_DISPATCH_LEASE_TTL 非法", key: "SCHEDULER_DISPATCH_LEASE_TTL", value: "abc", setDB: true},
		{name: "SCHEDULER_DISPATCH_LEASE_TTL 非正数", key: "SCHEDULER_DISPATCH_LEASE_TTL", value: "0s", setDB: true},
		{name: "DEFAULT_LANG 非法", key: "DEFAULT_LANG", value: "fr-FR", setDB: true},
		{name: "DINGTALK_TIMEOUT 非法", key: "DINGTALK_TIMEOUT", value: "abc", setDB: true},
		{name: "DINGTALK_TIMEOUT 非正数", key: "DINGTALK_TIMEOUT", value: "0s", setDB: true},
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

func TestFromEnvWorkerRunMode(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/db")
	t.Setenv("RUN_MODE", "worker")
	cfg, err := FromEnv()
	if err != nil {
		t.Fatalf("FromEnv 返回错误: %v", err)
	}
	if cfg.RunMode != RunModeWorker {
		t.Fatalf("RunMode = %q，期望 %q", cfg.RunMode, RunModeWorker)
	}
}

func TestFromEnvMetricsEnabled(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		want    bool
		wantErr bool
	}{
		{name: "默认开启", value: "", want: true},
		{name: "显式 false 关闭", value: "false", want: false},
		{name: "显式 0 关闭", value: "0", want: false},
		{name: "显式 true 开启", value: "true", want: true},
		{name: "非法取值报错", value: "metrics-please", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("DATABASE_URL", "postgres://localhost/db")
			t.Setenv("METRICS_ENABLED", tt.value)
			cfg, err := FromEnv()
			if tt.wantErr {
				if err == nil {
					t.Fatal("非法 METRICS_ENABLED 应返回错误")
				}
				return
			}
			if err != nil {
				t.Fatalf("FromEnv 返回错误: %v", err)
			}
			if cfg.MetricsEnabled != tt.want {
				t.Fatalf("MetricsEnabled = %v，期望 %v", cfg.MetricsEnabled, tt.want)
			}
		})
	}
}
