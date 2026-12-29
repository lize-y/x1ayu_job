// Package config 从环境变量加载 admin-api 运行配置，并完成基础合法性校验。
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

// 运行模式常量，用于控制单进程内启动的角色。
const (
	// RunModeAll 同时启动管理台 HTTP 服务与调度器后台循环。
	RunModeAll = "all"
	// RunModeAdmin 仅启动管理台 HTTP 服务。
	RunModeAdmin = "admin"
	// RunModeScheduler 仅启动调度器后台循环。
	RunModeScheduler = "scheduler"
	// RunModeWorker 仅启动 River 异步队列 Worker。
	RunModeWorker = "worker"
)

// Config 表示 admin-api 进程运行所需的全部配置。
type Config struct {
	// RunMode 为进程运行模式，支持 all、admin、scheduler、worker。
	RunMode string
	// HTTPAddr 为 HTTP 服务监听地址，例如 ":8080"。
	HTTPAddr string
	// DatabaseURL 为 PostgreSQL 连接串。
	DatabaseURL string
	// SessionTTL 为登录会话有效期。
	SessionTTL time.Duration
	// CookieSecure 控制 Session Cookie 是否仅通过 HTTPS 传输。
	CookieSecure bool
	// AutoMigrate 表示启动时是否自动执行内嵌 goose 迁移。
	AutoMigrate bool
	// AdminInitUser 为初始化管理员用户名。
	AdminInitUser string
	// AdminInitPassword 为初始化管理员密码，为空时跳过初始化。
	AdminInitPassword string
	// LogLevel 为结构化日志输出级别。
	LogLevel slog.Level
	// SchedulerPlanInterval 为调度器扫描到期 Cron 任务定义的间隔。
	SchedulerPlanInterval time.Duration
	// SchedulerPollInterval 为调度器轮询并抢占到期执行记录的间隔。
	SchedulerPollInterval time.Duration
	// SchedulerPlanBatchSize 为单次规划生成的执行记录上限。
	SchedulerPlanBatchSize int
	// SchedulerClaimBatchSize 为单次抢占的执行记录上限。
	SchedulerClaimBatchSize int
	// SchedulerReclaimInterval 为租约过期回收循环间隔。
	SchedulerReclaimInterval time.Duration
	// SchedulerReclaimBatchSize 为单次租约回收上限。
	SchedulerReclaimBatchSize int
	// SchedulerConcurrency 为并发下发任务的有界并发池大小。
	SchedulerConcurrency int
	// SchedulerDispatchLeaseTTL 为抢占任务时写入 DISPATCHING 阶段的默认投递租约时长。
	SchedulerDispatchLeaseTTL time.Duration
	// SchedulerCallbackBaseURL 为异步任务回调入口前缀，为空时不支持异步回调。
	SchedulerCallbackBaseURL string
	// AppEnv 为运行环境标识，例如 dev、staging、prod。
	AppEnv string
	// MetricsEnabled 控制是否在管理台端口暴露 GET /metrics，默认开启。
	MetricsEnabled bool
	// DefaultLang 为管理台默认语言，支持 zh-CN 与 en-US。
	DefaultLang string
	// DingTalkWebhookURL 为钉钉告警机器人 Webhook 地址，为空时降级为不发告警。
	DingTalkWebhookURL string
	// DingTalkSecret 为钉钉告警机器人加签密钥。
	DingTalkSecret string
	// DingTalkTimeout 为单次钉钉告警请求超时时间。
	DingTalkTimeout time.Duration
	// TrustedProxies 为允许信任 X-Forwarded-For / X-Real-IP 的反向代理 IP/CIDR 列表。
	TrustedProxies []string
	// IPAllowlistBypass 为应急总闸，设为 true 时强制跳过全部 IP 白名单拦截。
	IPAllowlistBypass bool
}

// FromEnv 从环境变量读取配置并返回校验后的结果。
func FromEnv() (Config, error) {
	cfg := Config{
		RunMode:                   envOrDefault("RUN_MODE", RunModeAll),
		HTTPAddr:                  envOrDefault("HTTP_ADDR", ":8080"),
		DatabaseURL:               strings.TrimSpace(os.Getenv("DATABASE_URL")),
		SessionTTL:                24 * time.Hour,
		AdminInitUser:             envOrDefault("ADMIN_INIT_USER", "admin"),
		AdminInitPassword:         os.Getenv("ADMIN_INIT_PASSWORD"),
		LogLevel:                  slog.LevelInfo,
		SchedulerPlanInterval:     time.Second,
		SchedulerPollInterval:     500 * time.Millisecond,
		SchedulerPlanBatchSize:    50,
		SchedulerClaimBatchSize:   20,
		SchedulerReclaimInterval:  5 * time.Second,
		SchedulerReclaimBatchSize: 20,
		SchedulerConcurrency:      8,
		SchedulerDispatchLeaseTTL: 60 * time.Second,
		AppEnv:                    envOrDefault("APP_ENV", "dev"),
		MetricsEnabled:            true,
		DefaultLang:               envOrDefault("DEFAULT_LANG", "zh-CN"),
		DingTalkTimeout:           5 * time.Second,
	}

	if cfg.DatabaseURL == "" {
		return Config{}, errors.New("config: DATABASE_URL 不能为空")
	}

	cfg.RunMode = strings.ToLower(strings.TrimSpace(cfg.RunMode))
	switch cfg.RunMode {
	case RunModeAll, RunModeAdmin, RunModeScheduler, RunModeWorker:
	default:
		return Config{}, fmt.Errorf("config: 不支持的 RUN_MODE %q", cfg.RunMode)
	}

	if raw := strings.TrimSpace(os.Getenv("SESSION_TTL")); raw != "" {
		ttl, err := time.ParseDuration(raw)
		if err != nil {
			return Config{}, fmt.Errorf("config: 解析 SESSION_TTL 失败: %w", err)
		}
		if ttl <= 0 {
			return Config{}, errors.New("config: SESSION_TTL 必须大于 0")
		}
		cfg.SessionTTL = ttl
	}

	if raw := strings.TrimSpace(os.Getenv("COOKIE_SECURE")); raw != "" {
		v, err := strconv.ParseBool(raw)
		if err != nil {
			return Config{}, fmt.Errorf("config: 解析 COOKIE_SECURE 失败: %w", err)
		}
		cfg.CookieSecure = v
	}

	if raw := strings.TrimSpace(os.Getenv("AUTO_MIGRATE")); raw != "" {
		v, err := strconv.ParseBool(raw)
		if err != nil {
			return Config{}, fmt.Errorf("config: 解析 AUTO_MIGRATE 失败: %w", err)
		}
		cfg.AutoMigrate = v
	}

	if raw := strings.TrimSpace(os.Getenv("LOG_LEVEL")); raw != "" {
		level, err := parseLogLevel(raw)
		if err != nil {
			return Config{}, err
		}
		cfg.LogLevel = level
	}

	if raw := strings.TrimSpace(os.Getenv("SCHEDULER_PLAN_INTERVAL")); raw != "" {
		interval, err := parsePositiveDuration("SCHEDULER_PLAN_INTERVAL", raw)
		if err != nil {
			return Config{}, err
		}
		cfg.SchedulerPlanInterval = interval
	}

	if raw := strings.TrimSpace(os.Getenv("SCHEDULER_POLL_INTERVAL")); raw != "" {
		interval, err := parsePositiveDuration("SCHEDULER_POLL_INTERVAL", raw)
		if err != nil {
			return Config{}, err
		}
		cfg.SchedulerPollInterval = interval
	}

	if raw := strings.TrimSpace(os.Getenv("SCHEDULER_PLAN_BATCH_SIZE")); raw != "" {
		size, err := parsePositiveInt("SCHEDULER_PLAN_BATCH_SIZE", raw)
		if err != nil {
			return Config{}, err
		}
		cfg.SchedulerPlanBatchSize = size
	}

	if raw := strings.TrimSpace(os.Getenv("SCHEDULER_CLAIM_BATCH_SIZE")); raw != "" {
		size, err := parsePositiveInt("SCHEDULER_CLAIM_BATCH_SIZE", raw)
		if err != nil {
			return Config{}, err
		}
		cfg.SchedulerClaimBatchSize = size
	}

	if raw := strings.TrimSpace(os.Getenv("SCHEDULER_CONCURRENCY")); raw != "" {
		concurrency, err := parsePositiveInt("SCHEDULER_CONCURRENCY", raw)
		if err != nil {
			return Config{}, err
		}
		cfg.SchedulerConcurrency = concurrency
	}

	if raw := strings.TrimSpace(os.Getenv("SCHEDULER_RECLAIM_INTERVAL")); raw != "" {
		interval, err := parsePositiveDuration("SCHEDULER_RECLAIM_INTERVAL", raw)
		if err != nil {
			return Config{}, err
		}
		cfg.SchedulerReclaimInterval = interval
	}

	if raw := strings.TrimSpace(os.Getenv("SCHEDULER_RECLAIM_BATCH_SIZE")); raw != "" {
		size, err := parsePositiveInt("SCHEDULER_RECLAIM_BATCH_SIZE", raw)
		if err != nil {
			return Config{}, err
		}
		cfg.SchedulerReclaimBatchSize = size
	}

	if raw := strings.TrimSpace(os.Getenv("SCHEDULER_DISPATCH_LEASE_TTL")); raw != "" {
		ttl, err := parsePositiveDuration("SCHEDULER_DISPATCH_LEASE_TTL", raw)
		if err != nil {
			return Config{}, err
		}
		cfg.SchedulerDispatchLeaseTTL = ttl
	}

	cfg.SchedulerCallbackBaseURL = strings.TrimSpace(os.Getenv("SCHEDULER_CALLBACK_BASE_URL"))

	cfg.AppEnv = strings.ToLower(strings.TrimSpace(cfg.AppEnv))
	if cfg.AppEnv == "" {
		cfg.AppEnv = "dev"
	}

	if raw := strings.TrimSpace(os.Getenv("METRICS_ENABLED")); raw != "" {
		v, err := strconv.ParseBool(raw)
		if err != nil {
			return Config{}, fmt.Errorf("config: 解析 METRICS_ENABLED 失败: %w", err)
		}
		cfg.MetricsEnabled = v
	}

	cfg.DefaultLang = strings.TrimSpace(cfg.DefaultLang)
	switch strings.ToLower(cfg.DefaultLang) {
	case "zh-cn":
		cfg.DefaultLang = "zh-CN"
	case "en-us":
		cfg.DefaultLang = "en-US"
	default:
		return Config{}, fmt.Errorf("config: 不支持的 DEFAULT_LANG %q", cfg.DefaultLang)
	}

	if raw := strings.TrimSpace(os.Getenv("DINGTALK_TIMEOUT")); raw != "" {
		timeout, err := parsePositiveDuration("DINGTALK_TIMEOUT", raw)
		if err != nil {
			return Config{}, err
		}
		cfg.DingTalkTimeout = timeout
	}

	cfg.DingTalkWebhookURL = strings.TrimSpace(os.Getenv("DINGTALK_WEBHOOK_URL"))
	cfg.DingTalkSecret = strings.TrimSpace(os.Getenv("DINGTALK_SECRET"))

	if raw := strings.TrimSpace(os.Getenv("TRUSTED_PROXIES")); raw != "" {
		for item := range strings.SplitSeq(raw, ",") {
			if trimmed := strings.TrimSpace(item); trimmed != "" {
				cfg.TrustedProxies = append(cfg.TrustedProxies, trimmed)
			}
		}
	}

	if raw := strings.TrimSpace(os.Getenv("IP_ALLOWLIST_BYPASS")); raw != "" {
		v, err := strconv.ParseBool(raw)
		if err != nil {
			return Config{}, fmt.Errorf("config: 解析 IP_ALLOWLIST_BYPASS 失败: %w", err)
		}
		cfg.IPAllowlistBypass = v
	}

	return cfg, nil
}

func parsePositiveDuration(key, raw string) (time.Duration, error) {
	value, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("config: 解析 %s 失败: %w", key, err)
	}
	if value <= 0 {
		return 0, fmt.Errorf("config: %s 必须大于 0", key)
	}
	return value, nil
}

func parsePositiveInt(key, raw string) (int, error) {
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("config: 解析 %s 失败: %w", key, err)
	}
	if value <= 0 {
		return 0, fmt.Errorf("config: %s 必须大于 0", key)
	}
	return value, nil
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func parseLogLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(raw) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("config: 不支持的 LOG_LEVEL %q", raw)
	}
}
