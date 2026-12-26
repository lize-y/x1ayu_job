package config

import (
	"log/slog"
	"testing"
	"time"
)

func TestFromEnv(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://user:pass@localhost:5432/db?sslmode=disable")
	t.Setenv("HTTP_ADDR", "")
	t.Setenv("SESSION_TTL", "")
	t.Setenv("COOKIE_SECURE", "")
	t.Setenv("AUTO_MIGRATE", "")
	t.Setenv("ADMIN_INIT_USER", "")
	t.Setenv("ADMIN_INIT_PASSWORD", "")
	t.Setenv("LOG_LEVEL", "")

	cfg, err := FromEnv()
	if err != nil {
		t.Fatalf("FromEnv 返回错误: %v", err)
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

	cfg, err := FromEnv()
	if err != nil {
		t.Fatalf("FromEnv 返回错误: %v", err)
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
