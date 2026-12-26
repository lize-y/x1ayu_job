package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestTraceMiddlewarePropagatesTraceID(t *testing.T) {
	t.Parallel()

	var logBuf bytes.Buffer
	logger := NewLogger(slog.LevelInfo, &logBuf)

	var ctxTraceID string
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctxTraceID = TraceIDFromContext(r.Context())
		if _, err := w.Write([]byte("ok")); err != nil {
			t.Errorf("写入响应失败: %v", err)
		}
	})

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/users?token=should-not-log", http.NoBody)
	req.Header.Set(HeaderTraceID, "trace-abc-123")
	rec := httptest.NewRecorder()
	TraceWithLogger(logger, next).ServeHTTP(rec, req)

	if ctxTraceID != "trace-abc-123" {
		t.Fatalf("context TraceID = %q，期望 trace-abc-123", ctxTraceID)
	}
	if rec.Header().Get(HeaderTraceID) != "trace-abc-123" {
		t.Fatalf("响应 Header TraceID = %q", rec.Header().Get(HeaderTraceID))
	}

	var logged map[string]any
	if err := json.Unmarshal(logBuf.Bytes(), &logged); err != nil {
		t.Fatalf("日志应为合法 JSON: %v，原始=%s", err, logBuf.String())
	}
	if logged["trace_id"] != "trace-abc-123" || logged["path"] != "/users" {
		t.Fatalf("日志字段异常: %+v", logged)
	}
	if strings.Contains(logBuf.String(), "should-not-log") {
		t.Fatal("访问日志不得记录查询字符串中的敏感信息")
	}
}

func TestTraceMiddlewareGeneratesTraceIDWhenInvalid(t *testing.T) {
	t.Parallel()

	logger := NewLogger(slog.LevelError, &bytes.Buffer{})
	var ctxTraceID string
	next := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		ctxTraceID = TraceIDFromContext(r.Context())
	})

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/healthz", http.NoBody)
	req.Header.Set(HeaderTraceID, "bad trace id!")
	rec := httptest.NewRecorder()
	TraceWithLogger(logger, next).ServeHTTP(rec, req)

	if ctxTraceID == "" || len(ctxTraceID) != 32 {
		t.Fatalf("应生成 32 位 TraceID，实际=%q", ctxTraceID)
	}
	if ctxTraceID == "bad trace id!" {
		t.Fatal("非法 TraceID 不应透传")
	}
	if rec.Header().Get(HeaderTraceID) != ctxTraceID {
		t.Fatal("响应头 TraceID 应与 context 一致")
	}
}
