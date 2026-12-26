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

func TestLoggerRedactsSensitiveFields(t *testing.T) {
	t.Parallel()

	sensitiveKeys := []string{
		"password",
		"db_PASSWORD",
		"client_secret",
		"access_token",
		"Authorization",
		"x-signature",
		"Cookie",
	}
	secrets := []string{"p@ss-value", "db-pass", "client-secret-value", "token-value", "Bearer abc", "sig-value", "sid=1"}

	for i, key := range sensitiveKeys {
		t.Run(key, func(t *testing.T) {
			t.Parallel()
			var buf bytes.Buffer
			logger := NewLogger(slog.LevelInfo, &buf)
			logger.Info("敏感字段测试", slog.String(key, secrets[i]))

			var logged map[string]any
			if err := json.Unmarshal(buf.Bytes(), &logged); err != nil {
				t.Fatalf("日志不是合法 JSON: %v，原始=%s", err, buf.String())
			}
			if logged[key] != redactedValue {
				t.Fatalf("字段 %q = %v，期望 %q", key, logged[key], redactedValue)
			}
			if strings.Contains(buf.String(), secrets[i]) {
				t.Fatalf("日志泄露了敏感值: %s", buf.String())
			}
		})
	}
}

func TestLoggerKeepsSafeFieldsAndRedactsGroups(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	logger := NewLogger(slog.LevelInfo, &buf)
	logger.Info("组合日志",
		slog.String("project_id", "proj-1"),
		slog.Group("auth", slog.String("token", "group-secret"), slog.String("scheme", "Bearer")),
	)

	raw := buf.String()
	if strings.Contains(raw, "group-secret") {
		t.Fatalf("分组内敏感字段未被脱敏: %s", raw)
	}
	var logged map[string]any
	if err := json.Unmarshal(buf.Bytes(), &logged); err != nil {
		t.Fatalf("日志不是合法 JSON: %v", err)
	}
	if logged["project_id"] != "proj-1" {
		t.Fatalf("普通字段 project_id 被误改: %v", logged["project_id"])
	}
	auth, ok := logged["auth"].(map[string]any)
	if !ok {
		t.Fatalf("分组 auth 解析失败: %T", logged["auth"])
	}
	if auth["token"] != redactedValue || auth["scheme"] != "Bearer" {
		t.Fatalf("分组字段脱敏异常: %+v", auth)
	}
}

func TestWithTaskContext(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	logger := NewLogger(slog.LevelInfo, &buf)
	taskLogger := WithTaskContext(logger, "trace-1", "proj-1", "daily-sync", "run-1", 3)
	taskLogger.Info("任务执行")

	var logged map[string]any
	if err := json.Unmarshal(buf.Bytes(), &logged); err != nil {
		t.Fatalf("日志不是合法 JSON: %v", err)
	}
	want := map[string]any{
		"trace_id":   "trace-1",
		"project_id": "proj-1",
		"job_key":    "daily-sync",
		"run_id":     "run-1",
		"attempt":    float64(3),
	}
	for key, value := range want {
		if logged[key] != value {
			t.Fatalf("字段 %s = %v，期望 %v", key, logged[key], value)
		}
	}
}

func TestRequestLogger(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		method      string
		target      string
		ctxTraceID  string
		headerTrace string
		status      int
		wantTrace   string
		wantPath    string
	}{
		{
			name:       "使用 context 中 TraceID",
			method:     http.MethodPost,
			target:     "/submit?token=query-secret",
			ctxTraceID: "ctx-trace",
			status:     http.StatusCreated,
			wantTrace:  "ctx-trace",
			wantPath:   "/submit",
		},
		{
			name:        "使用请求头 TraceID",
			method:      http.MethodGet,
			target:      "/jobs",
			headerTrace: "header-trace",
			status:      http.StatusOK,
			wantTrace:   "header-trace",
			wantPath:    "/jobs",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var buf bytes.Buffer
			logger := NewLogger(slog.LevelInfo, &buf)

			var gotTrace string
			next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotTrace = TraceIDFromContext(r.Context())
				w.WriteHeader(tc.status)
				if _, err := w.Write([]byte("body-secret")); err != nil {
					t.Errorf("写入响应失败: %v", err)
				}
			})

			ctx := context.Background()
			if tc.ctxTraceID != "" {
				ctx = WithTraceID(ctx, tc.ctxTraceID)
			}
			req := httptest.NewRequestWithContext(ctx, tc.method, tc.target, strings.NewReader("request-body-secret"))
			req.Header.Set("Authorization", "Bearer header-secret")
			req.Header.Set("Cookie", "sid=cookie-secret")
			if tc.headerTrace != "" {
				req.Header.Set(HeaderTraceID, tc.headerTrace)
			}
			rec := httptest.NewRecorder()
			RequestLogger(logger, next).ServeHTTP(rec, req)

			if gotTrace != tc.wantTrace {
				t.Fatalf("context TraceID = %q，期望 %q", gotTrace, tc.wantTrace)
			}
			if rec.Header().Get(HeaderTraceID) != tc.wantTrace {
				t.Fatalf("响应 TraceID Header = %q", rec.Header().Get(HeaderTraceID))
			}

			var logged map[string]any
			if err := json.Unmarshal(buf.Bytes(), &logged); err != nil {
				t.Fatalf("日志不是合法 JSON: %v，原始=%s", err, buf.String())
			}
			if logged["method"] != tc.method || logged["path"] != tc.wantPath {
				t.Fatalf("请求方法或路径日志异常: %+v", logged)
			}
			if logged["trace_id"] != tc.wantTrace {
				t.Fatalf("trace_id = %v，期望 %q", logged["trace_id"], tc.wantTrace)
			}
			if int(logged["status"].(float64)) != tc.status {
				t.Fatalf("status = %v，期望 %d", logged["status"], tc.status)
			}
			if _, ok := logged["duration_ms"].(float64); !ok {
				t.Fatalf("缺少 duration_ms 字段: %+v", logged)
			}
			raw := buf.String()
			for _, secret := range []string{"query-secret", "request-body-secret", "header-secret", "cookie-secret"} {
				if strings.Contains(raw, secret) {
					t.Fatalf("访问日志泄露敏感内容 %q: %s", secret, raw)
				}
			}
		})
	}
}

func TestRequestLoggerGeneratesTraceID(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	logger := NewLogger(slog.LevelInfo, &buf)
	var gotTrace string
	next := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		gotTrace = TraceIDFromContext(r.Context())
	})
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/healthz", http.NoBody)
	rec := httptest.NewRecorder()
	RequestLogger(logger, next).ServeHTTP(rec, req)

	if len(gotTrace) != 32 {
		t.Fatalf("缺失 TraceID 时应生成 32 位 ID，实际 %q", gotTrace)
	}
	if rec.Header().Get(HeaderTraceID) != gotTrace {
		t.Fatal("响应头应回写生成的 TraceID")
	}
	if !strings.Contains(buf.String(), gotTrace) {
		t.Fatalf("访问日志应包含生成的 TraceID: %s", buf.String())
	}
}
