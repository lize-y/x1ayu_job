// Package observability 提供结构化 JSON 日志、敏感字段脱敏与 X-Trace-ID 链路透传能力。
package observability

import (
	"io"
	"log/slog"
	"os"
	"strings"
)

// redactedValue 为敏感日志字段的统一替换文案。
const redactedValue = "[REDACTED]"

var sensitiveLogKeys = []string{
	"password",
	"secret",
	"token",
	"authorization",
	"signature",
	"cookie",
}

// NewLogger 创建输出结构化 JSON 日志的 slog.Logger，并自动脱敏敏感字段。
// 当 w 为 nil 时默认写入标准输出。
func NewLogger(level slog.Level, w io.Writer) *slog.Logger {
	if w == nil {
		w = os.Stdout
	}
	handler := slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level:       level,
		ReplaceAttr: redactSensitiveAttr,
	})
	return slog.New(handler)
}

// WithTaskContext 为任务执行链路日志注入统一关联字段：
// trace_id、project_id、job_key、run_id、attempt。
func WithTaskContext(logger *slog.Logger, traceID, projectID, jobKey, runID string, attempt int) *slog.Logger {
	if logger == nil {
		logger = slog.Default()
	}
	return logger.With(
		slog.String("trace_id", traceID),
		slog.String("project_id", projectID),
		slog.String("job_key", jobKey),
		slog.String("run_id", runID),
		slog.Int("attempt", attempt),
	)
}

// redactSensitiveAttr 为 slog ReplaceAttr 回调：键名包含密码、密钥、令牌、
// 认证头、签名或 Cookie 等敏感词时，将值统一替换为 [REDACTED]。
func redactSensitiveAttr(_ []string, a slog.Attr) slog.Attr {
	if isSensitiveKey(a.Key) {
		return slog.String(a.Key, redactedValue)
	}
	return a
}

func isSensitiveKey(key string) bool {
	lower := strings.ToLower(strings.TrimSpace(key))
	if lower == "" {
		return false
	}
	for _, word := range sensitiveLogKeys {
		if strings.Contains(lower, word) {
			return true
		}
	}
	return false
}
