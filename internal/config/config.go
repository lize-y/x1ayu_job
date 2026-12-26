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

// Config 表示 admin-api 进程运行所需的全部配置。
type Config struct {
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
}

// FromEnv 从环境变量读取配置并返回校验后的结果。
func FromEnv() (Config, error) {
	cfg := Config{
		HTTPAddr:          envOrDefault("HTTP_ADDR", ":8080"),
		DatabaseURL:       strings.TrimSpace(os.Getenv("DATABASE_URL")),
		SessionTTL:        24 * time.Hour,
		AdminInitUser:     envOrDefault("ADMIN_INIT_USER", "admin"),
		AdminInitPassword: os.Getenv("ADMIN_INIT_PASSWORD"),
		LogLevel:          slog.LevelInfo,
	}

	if cfg.DatabaseURL == "" {
		return Config{}, errors.New("config: DATABASE_URL 不能为空")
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

	return cfg, nil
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
