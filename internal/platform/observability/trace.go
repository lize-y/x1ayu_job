package observability

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"
)

// HeaderTraceID 为全链路透传的 Trace ID 请求头与响应头名称。
const HeaderTraceID = "X-Trace-ID"

type traceIDKey struct{}

var traceFallbackSeq atomic.Uint64

// WithTraceID 将 Trace ID 写入 context，供下游日志与调用链透传。
func WithTraceID(ctx context.Context, traceID string) context.Context {
	return context.WithValue(ctx, traceIDKey{}, traceID)
}

// TraceIDFromContext 从 context 中取出 Trace ID，不存在时返回空字符串。
func TraceIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	id, ok := ctx.Value(traceIDKey{}).(string)
	if !ok {
		return ""
	}
	return id
}

// NewTraceID 生成一个 32 位十六进制 Trace ID；随机源异常时退化为时间戳与计数器组合。
func NewTraceID() string {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err == nil {
		return hex.EncodeToString(buf)
	}
	seq := traceFallbackSeq.Add(1)
	return fmt.Sprintf("%016x%08x", uint64(time.Now().UnixNano()), seq)
}

// Trace 透传或生成 X-Trace-ID，并记录 HTTP 访问结构化日志。
func Trace(next http.Handler) http.Handler {
	return TraceWithLogger(slog.Default(), next)
}

// TraceWithLogger 使用指定 Logger 透传或生成 X-Trace-ID 并记录访问日志。
func TraceWithLogger(logger *slog.Logger, next http.Handler) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		traceID := sanitizeTraceID(r.Header.Get(HeaderTraceID))
		if traceID == "" {
			traceID = NewTraceID()
		}

		ctx := WithTraceID(r.Context(), traceID)
		w.Header().Set(HeaderTraceID, traceID)

		recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		start := time.Now()
		next.ServeHTTP(recorder, r.WithContext(ctx))

		logger.InfoContext(ctx, "http_request",
			slog.String("trace_id", traceID),
			slog.String("method", r.Method),
			slog.String("path", r.URL.Path),
			slog.Int("status", recorder.status),
			slog.Int64("duration_ms", time.Since(start).Milliseconds()),
		)
	})
}

// RequestLogger 记录 HTTP 请求结构化访问日志。
// 仅记录 method、path、status、duration_ms、trace_id，绝不记录请求头、查询串或请求体。
func RequestLogger(logger *slog.Logger, next http.Handler) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		traceID := TraceIDFromContext(r.Context())
		if traceID == "" {
			traceID = sanitizeTraceID(r.Header.Get(HeaderTraceID))
		}
		if traceID == "" {
			traceID = NewTraceID()
		}

		ctx := WithTraceID(r.Context(), traceID)
		w.Header().Set(HeaderTraceID, traceID)

		recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		start := time.Now()
		next.ServeHTTP(recorder, r.WithContext(ctx))

		logger.InfoContext(ctx, "http_request",
			slog.String("trace_id", traceID),
			slog.String("method", r.Method),
			slog.String("path", r.URL.Path),
			slog.Int("status", recorder.status),
			slog.Int64("duration_ms", time.Since(start).Milliseconds()),
		)
	})
}

func sanitizeTraceID(raw string) string {
	if raw == "" || len(raw) > 128 {
		return ""
	}
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		isLower := c >= 'a' && c <= 'z'
		isUpper := c >= 'A' && c <= 'Z'
		isDigit := c >= '0' && c <= '9'
		if !isLower && !isUpper && !isDigit && c != '-' && c != '_' && c != '.' {
			return ""
		}
	}
	return raw
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}
