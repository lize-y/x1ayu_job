package httpadmin

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lize-y/x1ayu_job/internal/domain/auth"
	"github.com/lize-y/x1ayu_job/internal/domain/scheduler"
	"github.com/lize-y/x1ayu_job/pkg/contract"
)

func newHeartbeatRequest(t *testing.T, runID, projectID, token string, body any) *http.Request {
	t.Helper()
	payload, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("序列化心跳请求失败: %v", err)
	}
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost,
		"/api/v1/callbacks/runs/"+runID+"/heartbeat", bytes.NewReader(payload))
	req.Header.Set(contract.HeaderContentType, contract.ContentTypeJSON)
	if projectID != "" {
		req.Header.Set(contract.HeaderProjectID, projectID)
	}
	if token != "" {
		req.Header.Set(contract.HeaderCallbackToken, token)
	}
	req.Header.Set(contract.HeaderTraceID, "trace-heartbeat-1")
	return req
}

func TestHeartbeatRouteExtendsLeaseWithoutAdminSession(t *testing.T) {
	t.Parallel()

	leaseUntil := time.Date(2026, 12, 26, 7, 0, 0, 0, time.UTC)
	schedulerSvc := &fakeSchedulerAPI{
		extendLeaseRes: scheduler.ExtendLeaseResult{
			Outcome:    scheduler.LeaseExtendResultExtended,
			RunID:      "run-heartbeat-1",
			ProjectID:  "order-center",
			JobKey:     "close-order",
			Attempt:    1,
			RunStatus:  scheduler.RunStatusAccepted,
			LeaseUntil: &leaseUntil,
		},
	}
	// 未登录管理台、未携带 CSRF 也必须可以进入心跳续租端点。
	authSvc := &fakeAuthAPI{authErr: auth.ErrUnauthorized}
	router, _ := newSchedulerTestRouter(t, authSvc, schedulerSvc)

	req := newHeartbeatRequest(t, "run-heartbeat-1", "order-center", "callback-token-secret", contract.HeartbeatRequest{
		RunID:           "run-heartbeat-1",
		ProjectID:       "order-center",
		JobKey:          "close-order",
		Attempt:         1,
		ExtendSeconds:   60,
		ProgressMessage: "processed 50%",
	})
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
	}
	var resp contract.HeartbeatResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("解析心跳响应失败: %v，响应体=%s", err, rec.Body.String())
	}
	if resp.Code != contract.ResponseCodeOK || resp.Result != scheduler.LeaseExtendResultExtended || !resp.LeaseUntil.Equal(leaseUntil) {
		t.Fatalf("心跳响应异常: %+v", resp)
	}
	if schedulerSvc.extendLeaseCalls != 1 {
		t.Fatalf("ExtendAcceptedLease 调用次数 = %d，期望 1", schedulerSvc.extendLeaseCalls)
	}
	input := schedulerSvc.extendLeaseInput
	if input.RunID != "run-heartbeat-1" || input.ProjectID != "order-center" ||
		input.CallbackToken != "callback-token-secret" || input.Attempt != 1 ||
		input.ExtendSeconds != 60 || input.ProgressMessage != "processed 50%" {
		t.Fatalf("心跳续租入参异常: %+v", input)
	}
}

func TestHeartbeatRouteIgnoredStaleReturns200(t *testing.T) {
	t.Parallel()

	schedulerSvc := &fakeSchedulerAPI{
		extendLeaseRes: scheduler.ExtendLeaseResult{
			Outcome:        scheduler.LeaseExtendResultIgnoredStale,
			RunID:          "run-heartbeat-2",
			ProjectID:      "order-center",
			JobKey:         "close-order",
			Attempt:        1,
			CurrentAttempt: 2,
			RunStatus:      scheduler.RunStatusDead,
		},
	}
	router, _ := newSchedulerTestRouter(t, &fakeAuthAPI{}, schedulerSvc)
	req := newHeartbeatRequest(t, "run-heartbeat-2", "order-center", "callback-token-secret", contract.HeartbeatRequest{
		RunID:   "run-heartbeat-2",
		Attempt: 1,
	})
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, want := range []string{scheduler.LeaseExtendResultIgnoredStale, `"current_attempt":2`, scheduler.RunStatusDead} {
		if !strings.Contains(body, want) {
			t.Fatalf("响应体缺少 %q: %s", want, body)
		}
	}
}

func TestHeartbeatRouteRejectsInvalidRequests(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		projectID   string
		token       string
		body        any
		storeErr    error
		wantStatus  int
		wantCode    string
		wantNoStore bool
	}{
		{
			name:        "缺少 Callback Token",
			projectID:   "order-center",
			token:       "",
			body:        contract.HeartbeatRequest{RunID: "run-1", Attempt: 1},
			wantStatus:  http.StatusUnauthorized,
			wantCode:    contract.ErrorCodeUnauthorized,
			wantNoStore: true,
		},
		{
			name:        "缺少项目请求头",
			projectID:   "",
			token:       "callback-token-secret",
			body:        contract.HeartbeatRequest{RunID: "run-1", Attempt: 1},
			wantStatus:  http.StatusBadRequest,
			wantCode:    contract.ErrorCodeInvalidArgument,
			wantNoStore: true,
		},
		{
			name:        "run_id 与路径不一致",
			projectID:   "order-center",
			token:       "callback-token-secret",
			body:        contract.HeartbeatRequest{RunID: "run-other", Attempt: 1},
			wantStatus:  http.StatusBadRequest,
			wantCode:    contract.ErrorCodeInvalidArgument,
			wantNoStore: true,
		},
		{
			name:        "attempt 非法",
			projectID:   "order-center",
			token:       "callback-token-secret",
			body:        contract.HeartbeatRequest{RunID: "run-1", Attempt: 0},
			wantStatus:  http.StatusBadRequest,
			wantCode:    contract.ErrorCodeInvalidArgument,
			wantNoStore: true,
		},
		{
			name:        "extend_seconds 为负数",
			projectID:   "order-center",
			token:       "callback-token-secret",
			body:        contract.HeartbeatRequest{RunID: "run-1", Attempt: 1, ExtendSeconds: -1},
			wantStatus:  http.StatusBadRequest,
			wantCode:    contract.ErrorCodeInvalidArgument,
			wantNoStore: true,
		},
		{
			name:       "Callback Token 校验失败",
			projectID:  "order-center",
			token:      "wrong-secret-token",
			body:       contract.HeartbeatRequest{RunID: "run-1", Attempt: 1},
			storeErr:   scheduler.ErrUnauthorized,
			wantStatus: http.StatusUnauthorized,
			wantCode:   contract.ErrorCodeUnauthorized,
		},
		{
			name:       "项目归属不匹配",
			projectID:  "other-project",
			token:      "callback-token-secret",
			body:       contract.HeartbeatRequest{RunID: "run-1", Attempt: 1},
			storeErr:   scheduler.ErrForbidden,
			wantStatus: http.StatusForbidden,
			wantCode:   contract.ErrorCodeForbidden,
		},
		{
			name:       "执行记录不存在",
			projectID:  "order-center",
			token:      "callback-token-secret",
			body:       contract.HeartbeatRequest{RunID: "run-1", Attempt: 1},
			storeErr:   scheduler.ErrNotFound,
			wantStatus: http.StatusNotFound,
			wantCode:   contract.ErrorCodeNotFound,
		},
		{
			name:       "超过总存活时长上限",
			projectID:  "order-center",
			token:      "callback-token-secret",
			body:       contract.HeartbeatRequest{RunID: "run-1", Attempt: 1},
			storeErr:   scheduler.ErrStateConflict,
			wantStatus: http.StatusConflict,
			wantCode:   contract.ErrorCodeConflict,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			schedulerSvc := &fakeSchedulerAPI{extendLeaseErr: tt.storeErr}
			router, _ := newSchedulerTestRouter(t, &fakeAuthAPI{}, schedulerSvc)
			req := newHeartbeatRequest(t, "run-1", tt.projectID, tt.token, tt.body)
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Fatalf("状态码 = %d，期望 %d，响应体=%s", rec.Code, tt.wantStatus, rec.Body.String())
			}
			if !strings.Contains(rec.Body.String(), tt.wantCode) {
				t.Fatalf("响应体缺少错误码 %q: %s", tt.wantCode, rec.Body.String())
			}
			if tt.token != "" && strings.Contains(rec.Body.String(), tt.token) {
				t.Fatalf("响应体泄露了 Callback Token: %s", rec.Body.String())
			}
			if tt.wantNoStore && schedulerSvc.extendLeaseCalls != 0 {
				t.Fatalf("请求校验失败时不应调用 ExtendAcceptedLease，实际 %d 次", schedulerSvc.extendLeaseCalls)
			}
		})
	}
}

func TestHeartbeatRouteLogsTraceContextWithoutToken(t *testing.T) {
	var logBuf bytes.Buffer
	original := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logBuf, nil)))
	t.Cleanup(func() { slog.SetDefault(original) })

	schedulerSvc := &fakeSchedulerAPI{
		extendLeaseRes: scheduler.ExtendLeaseResult{
			Outcome:        scheduler.LeaseExtendResultIgnoredStale,
			RunID:          "run-heartbeat-log",
			ProjectID:      "order-center",
			JobKey:         "close-order",
			Attempt:        1,
			CurrentAttempt: 2,
			RunStatus:      scheduler.RunStatusAccepted,
		},
	}
	router, _ := newSchedulerTestRouter(t, &fakeAuthAPI{}, schedulerSvc)
	const token = "heartbeat-token-never-logged"
	req := newHeartbeatRequest(t, "run-heartbeat-log", "order-center", token, contract.HeartbeatRequest{
		RunID:   "run-heartbeat-log",
		Attempt: 1,
	})
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("状态码 = %d，期望 200", rec.Code)
	}
	logs := logBuf.String()
	for _, required := range []string{
		`"trace_id":"trace-heartbeat-1"`,
		`"project_id":"order-center"`,
		`"job_key":"close-order"`,
		`"run_id":"run-heartbeat-log"`,
		`"attempt":1`,
		`"current_attempt":2`,
		`"result":"ignored_stale"`,
	} {
		if !strings.Contains(logs, required) {
			t.Fatalf("心跳日志缺少关联字段 %s: %s", required, logs)
		}
	}
	if strings.Contains(logs, token) {
		t.Fatalf("心跳日志泄露了 Callback Token: %s", logs)
	}
}
