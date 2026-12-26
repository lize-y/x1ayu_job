// Package observability 提供结构化 JSON 日志与 X-Trace-ID 链路透传能力。
package observability

import (
	"io"
	"log/slog"
	"os"
)

// NewLogger 创建输出结构化 JSON 日志的 slog.Logger。
// 当 w 为 nil 时默认写入标准输出。
func NewLogger(level slog.Level, w io.Writer) *slog.Logger {
	if w == nil {
		w = os.Stdout
	}
	handler := slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level})
	return slog.New(handler)
}
