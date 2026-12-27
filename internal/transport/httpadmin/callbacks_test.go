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

func newCallbackRequest(t *testing.T, runID, projectID, token string, body any) *http.Request {
	t.Helper()
	payload, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("序列化回调请求失败: %v", err)
	}
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost,
		"/api/v1/callbacks/runs/"+runID, bytes.NewReader(payload))
	req.Header.Set(contract.HeaderContentType, contract.ContentTypeJSON)
	if projectID != "" {
		req.Header.Set(contract.HeaderProjectID, projectID)
	}
	if token != "" {
		req.Header.Set(contract.HeaderCallbackToken, token)
	}
	req.Header.Set(contract.HeaderTraceID, "trace-callback-1")
	return req
}

func TestCallbackRouteProcessesResultsWithoutAdminSession(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		status     string
		retryable  *bool
		wantResult string
		wantRun    string
	}{
		{
			name:       "成功回调推进 SUCCEEDED",
			status:     contract.CallbackStatusSucceeded,
			wantResult: scheduler.CallbackResultSucceeded,
			wantRun:    scheduler.RunStatusSucceeded,
		},
		{
			name:       "可重试失败回调安排重试",
			status:     contract.CallbackStatusFailed,
			retryable:  boolPtr(true),
			wantResult: scheduler.CallbackResultRetryScheduled,
			wantRun:    scheduler.RunStatusRetryWait,
		},
		{
			name:       "不可重试失败回调进入 DEAD",
			status:     contract.CallbackStatusFailed,
			retryable:  boolPtr(false),
			wantResult: scheduler.CallbackResultDead,
			wantRun:    scheduler.RunStatusDead,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			finishedAt := time.Date(2026, 12, 26, 6, 30, 18, 0, time.UTC)
			schedulerSvc := &fakeSchedulerAPI{
				applyCallbackRes: scheduler.CallbackResult{
					Outcome:   tt.wantResult,
					RunID:     "run-callback-1",
					ProjectID: "order-center",
					JobKey:    "close-order",
					Attempt:   1,
					RunStatus: tt.wantRun,
				},
			}
			// 未登录管理台、未携带 CSRF 也必须可以进入回调端点。
			authSvc := &fakeAuthAPI{authErr: auth.ErrUnauthorized}
			router, _ := newSchedulerTestRouter(t, authSvc, schedulerSvc)

			body := contract.CallbackRequest{
				RunID:      "run-callback-1",
				Attempt:    1,
				Status:     tt.status,
				Code:       contract.ResponseCodeOK,
				Message:    "closed 142 expired orders",
				FinishedAt: finishedAt,
				Retryable:  tt.retryable,
			}
			req := newCallbackRequest(t, "run-callback-1", "order-center", "callback-token-secret", body)
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
			}
			bodyText := rec.Body.String()
			for _, want := range []string{tt.wantResult, tt.wantRun, contract.ResponseCodeOK} {
				if !strings.Contains(bodyText, want) {
					t.Fatalf("响应体缺少 %q: %s", want, bodyText)
				}
			}
			if schedulerSvc.applyCallbackCalls != 1 {
				t.Fatalf("ApplyCallback 调用次数 = %d，期望 1", schedulerSvc.applyCallbackCalls)
			}
			input := schedulerSvc.applyCallbackInput
			if input.RunID != "run-callback-1" || input.ProjectID != "order-center" ||
				input.CallbackToken != "callback-token-secret" || input.Attempt != 1 ||
				input.Status != tt.status || input.Message != "closed 142 expired orders" ||
				!input.FinishedAt.Equal(finishedAt) {
				t.Fatalf("回调入参异常: %+v", input)
			}
			if tt.retryable != nil && (input.Retryable == nil || *input.Retryable != *tt.retryable) {
				t.Fatalf("retryable 透传异常: %+v", input.Retryable)
			}
		})
	}
}

func TestCallbackRouteIdempotentAndStaleResponses(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		res         scheduler.CallbackResult
		wantMessage string
	}{
		{
			name: "旧 attempt 迟到幂等返回 200",
			res: scheduler.CallbackResult{
				Outcome:        scheduler.CallbackResultIgnoredStale,
				RunID:          "run-callback-2",
				ProjectID:      "order-center",
				JobKey:         "close-order",
				Attempt:        1,
				CurrentAttempt: 2,
				RunStatus:      scheduler.RunStatusAccepted,
			},
			wantMessage: "ignored_stale_attempt",
		},
		{
			name: "重复回调已终态幂等返回 200",
			res: scheduler.CallbackResult{
				Outcome:   scheduler.CallbackResultAlreadyFinalized,
				RunID:     "run-callback-2",
				ProjectID: "order-center",
				JobKey:    "close-order",
				Attempt:   1,
				RunStatus: scheduler.RunStatusSucceeded,
			},
			wantMessage: "already_finalized",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			schedulerSvc := &fakeSchedulerAPI{applyCallbackRes: tt.res}
			router, _ := newSchedulerTestRouter(t, &fakeAuthAPI{}, schedulerSvc)
			req := newCallbackRequest(t, "run-callback-2", "order-center", "callback-token-secret", contract.CallbackRequest{
				RunID:   "run-callback-2",
				Attempt: 1,
				Status:  contract.CallbackStatusSucceeded,
			})
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
			}
			if !strings.Contains(rec.Body.String(), tt.wantMessage) {
				t.Fatalf("响应体缺少 %q: %s", tt.wantMessage, rec.Body.String())
			}
		})
	}
}

func TestCallbackRouteRejectsInvalidRequests(t *testing.T) {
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
			body:        contract.CallbackRequest{RunID: "run-1", Attempt: 1, Status: contract.CallbackStatusSucceeded},
			wantStatus:  http.StatusUnauthorized,
			wantCode:    contract.ErrorCodeUnauthorized,
			wantNoStore: true,
		},
		{
			name:        "缺少项目请求头",
			projectID:   "",
			token:       "callback-token-secret",
			body:        contract.CallbackRequest{RunID: "run-1", Attempt: 1, Status: contract.CallbackStatusSucceeded},
			wantStatus:  http.StatusBadRequest,
			wantCode:    contract.ErrorCodeInvalidArgument,
			wantNoStore: true,
		},
		{
			name:        "status 非法",
			projectID:   "order-center",
			token:       "callback-token-secret",
			body:        contract.CallbackRequest{RunID: "run-1", Attempt: 1, Status: "RUNNING"},
			wantStatus:  http.StatusBadRequest,
			wantCode:    contract.ErrorCodeInvalidArgument,
			wantNoStore: true,
		},
		{
			name:        "attempt 非法",
			projectID:   "order-center",
			token:       "callback-token-secret",
			body:        contract.CallbackRequest{RunID: "run-1", Attempt: 0, Status: contract.CallbackStatusSucceeded},
			wantStatus:  http.StatusBadRequest,
			wantCode:    contract.ErrorCodeInvalidArgument,
			wantNoStore: true,
		},
		{
			name:        "run_id 与路径不一致",
			projectID:   "order-center",
			token:       "callback-token-secret",
			body:        contract.CallbackRequest{RunID: "run-other", Attempt: 1, Status: contract.CallbackStatusSucceeded},
			wantStatus:  http.StatusBadRequest,
			wantCode:    contract.ErrorCodeInvalidArgument,
			wantNoStore: true,
		},
		{
			name:       "Callback Token 校验失败",
			projectID:  "order-center",
			token:      "wrong-secret-token",
			body:       contract.CallbackRequest{RunID: "run-1", Attempt: 1, Status: contract.CallbackStatusSucceeded},
			storeErr:   scheduler.ErrUnauthorized,
			wantStatus: http.StatusUnauthorized,
			wantCode:   contract.ErrorCodeUnauthorized,
		},
		{
			name:       "项目归属不匹配",
			projectID:  "other-project",
			token:      "callback-token-secret",
			body:       contract.CallbackRequest{RunID: "run-1", Attempt: 1, Status: contract.CallbackStatusSucceeded},
			storeErr:   scheduler.ErrForbidden,
			wantStatus: http.StatusForbidden,
			wantCode:   contract.ErrorCodeForbidden,
		},
		{
			name:       "执行记录不存在",
			projectID:  "order-center",
			token:      "callback-token-secret",
			body:       contract.CallbackRequest{RunID: "run-1", Attempt: 1, Status: contract.CallbackStatusSucceeded},
			storeErr:   scheduler.ErrNotFound,
			wantStatus: http.StatusNotFound,
			wantCode:   contract.ErrorCodeNotFound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			schedulerSvc := &fakeSchedulerAPI{applyCallbackErr: tt.storeErr}
			router, _ := newSchedulerTestRouter(t, &fakeAuthAPI{}, schedulerSvc)
			req := newCallbackRequest(t, "run-1", tt.projectID, tt.token, tt.body)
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
			if tt.wantNoStore && schedulerSvc.applyCallbackCalls != 0 {
				t.Fatalf("请求校验失败时不应调用 ApplyCallback，实际 %d 次", schedulerSvc.applyCallbackCalls)
			}
		})
	}
}

func TestCallbackRouteLogsTraceContextWithoutToken(t *testing.T) {
	var logBuf bytes.Buffer
	original := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logBuf, nil)))
	t.Cleanup(func() { slog.SetDefault(original) })

	schedulerSvc := &fakeSchedulerAPI{
		applyCallbackRes: scheduler.CallbackResult{
			Outcome:        scheduler.CallbackResultIgnoredStale,
			RunID:          "run-callback-log",
			ProjectID:      "order-center",
			JobKey:         "close-order",
			Attempt:        1,
			CurrentAttempt: 2,
			RunStatus:      scheduler.RunStatusAccepted,
		},
	}
	router, _ := newSchedulerTestRouter(t, &fakeAuthAPI{}, schedulerSvc)
	const token = "callback-token-never-logged"
	req := newCallbackRequest(t, "run-callback-log", "order-center", token, contract.CallbackRequest{
		RunID:   "run-callback-log",
		Attempt: 1,
		Status:  contract.CallbackStatusSucceeded,
	})
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("状态码 = %d，期望 200", rec.Code)
	}
	logs := logBuf.String()
	for _, required := range []string{
		`"trace_id":"trace-callback-1"`,
		`"project_id":"order-center"`,
		`"job_key":"close-order"`,
		`"run_id":"run-callback-log"`,
		`"attempt":1`,
		`"current_attempt":2`,
		`"result":"ignored_stale_attempt"`,
	} {
		if !strings.Contains(logs, required) {
			t.Fatalf("回调日志缺少关联字段 %s: %s", required, logs)
		}
	}
	if strings.Contains(logs, token) {
		t.Fatalf("回调日志泄露了 Callback Token: %s", logs)
	}
}

func boolPtr(v bool) *bool { return &v }
