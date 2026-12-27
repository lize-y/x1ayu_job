package httpcallback

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lize-y/x1ayu_job/internal/domain/scheduler"
	"github.com/lize-y/x1ayu_job/internal/platform/observability"
	"github.com/lize-y/x1ayu_job/pkg/contract"
)

// fakeCallbackAPI 记录回调领域调用的入参与返回值，用于验证路由参数校验与状态映射。
type fakeCallbackAPI struct {
	mu sync.Mutex

	applyCallbackCalls int
	applyCallbackInput scheduler.CallbackParams
	applyCallbackRes   scheduler.CallbackResult
	applyCallbackErr   error

	extendLeaseCalls int
	extendLeaseInput scheduler.ExtendLeaseParams
	extendLeaseRes   scheduler.ExtendLeaseResult
	extendLeaseErr   error
}

func (f *fakeCallbackAPI) ApplyCallback(_ context.Context, p scheduler.CallbackParams) (scheduler.CallbackResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.applyCallbackCalls++
	f.applyCallbackInput = p
	if f.applyCallbackErr != nil {
		return scheduler.CallbackResult{}, f.applyCallbackErr
	}
	if f.applyCallbackRes.Outcome != "" {
		return f.applyCallbackRes, nil
	}
	return scheduler.CallbackResult{
		Outcome:   scheduler.CallbackResultSucceeded,
		RunID:     p.RunID,
		ProjectID: p.ProjectID,
		JobKey:    "close-order",
		Attempt:   p.Attempt,
		RunStatus: scheduler.RunStatusSucceeded,
	}, nil
}

func (f *fakeCallbackAPI) ExtendAcceptedLease(_ context.Context, p scheduler.ExtendLeaseParams) (scheduler.ExtendLeaseResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.extendLeaseCalls++
	f.extendLeaseInput = p
	if f.extendLeaseErr != nil {
		return scheduler.ExtendLeaseResult{}, f.extendLeaseErr
	}
	if f.extendLeaseRes.Outcome != "" {
		return f.extendLeaseRes, nil
	}
	leaseUntil := time.Date(2026, 12, 26, 7, 0, 0, 0, time.UTC)
	return scheduler.ExtendLeaseResult{
		Outcome:    scheduler.LeaseExtendResultExtended,
		RunID:      p.RunID,
		ProjectID:  p.ProjectID,
		JobKey:     "close-order",
		Attempt:    p.Attempt,
		RunStatus:  scheduler.RunStatusAccepted,
		LeaseUntil: &leaseUntil,
	}, nil
}

func newCallbackRouter(api CallbackAPI) http.Handler {
	return NewHandler(api).Routes()
}

func newCallbackRequest(t *testing.T, runID, projectID, token string, body any) *http.Request {
	t.Helper()
	payload, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("序列化回调请求失败: %v", err)
	}
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost,
		"/api/v1/callbacks/runs/"+runID, bytes.NewReader(payload))
	req.SetPathValue("run_id", runID)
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

func newHeartbeatRequest(t *testing.T, runID, projectID, token string, body any) *http.Request {
	t.Helper()
	payload, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("序列化心跳请求失败: %v", err)
	}
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost,
		"/api/v1/callbacks/runs/"+runID+"/heartbeat", bytes.NewReader(payload))
	req.SetPathValue("run_id", runID)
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
			api := &fakeCallbackAPI{
				applyCallbackRes: scheduler.CallbackResult{
					Outcome:   tt.wantResult,
					RunID:     "run-callback-1",
					ProjectID: "order-center",
					JobKey:    "close-order",
					Attempt:   1,
					RunStatus: tt.wantRun,
				},
			}
			router := newCallbackRouter(api)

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
			if api.applyCallbackCalls != 1 {
				t.Fatalf("ApplyCallback 调用次数 = %d，期望 1", api.applyCallbackCalls)
			}
			input := api.applyCallbackInput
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

			api := &fakeCallbackAPI{applyCallbackRes: tt.res}
			router := newCallbackRouter(api)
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

			api := &fakeCallbackAPI{applyCallbackErr: tt.storeErr}
			router := newCallbackRouter(api)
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
			if tt.wantNoStore && api.applyCallbackCalls != 0 {
				t.Fatalf("请求校验失败时不应调用 ApplyCallback，实际 %d 次", api.applyCallbackCalls)
			}
		})
	}
}

func TestCallbackRouteLogsTraceContextWithoutToken(t *testing.T) {
	var logBuf bytes.Buffer
	original := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logBuf, nil)))
	t.Cleanup(func() { slog.SetDefault(original) })

	api := &fakeCallbackAPI{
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
	router := newCallbackRouter(api)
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

func TestHeartbeatRouteExtendsLeaseWithoutAdminSession(t *testing.T) {
	t.Parallel()

	leaseUntil := time.Date(2026, 12, 26, 7, 0, 0, 0, time.UTC)
	api := &fakeCallbackAPI{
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
	router := newCallbackRouter(api)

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
	if api.extendLeaseCalls != 1 {
		t.Fatalf("ExtendAcceptedLease 调用次数 = %d，期望 1", api.extendLeaseCalls)
	}
	input := api.extendLeaseInput
	if input.RunID != "run-heartbeat-1" || input.ProjectID != "order-center" ||
		input.CallbackToken != "callback-token-secret" || input.Attempt != 1 ||
		input.ExtendSeconds != 60 || input.ProgressMessage != "processed 50%" {
		t.Fatalf("心跳续租入参异常: %+v", input)
	}
}

func TestHeartbeatRouteIgnoredStaleReturns200(t *testing.T) {
	t.Parallel()

	api := &fakeCallbackAPI{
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
	router := newCallbackRouter(api)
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

			api := &fakeCallbackAPI{extendLeaseErr: tt.storeErr}
			router := newCallbackRouter(api)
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
			if tt.wantNoStore && api.extendLeaseCalls != 0 {
				t.Fatalf("请求校验失败时不应调用 ExtendAcceptedLease，实际 %d 次", api.extendLeaseCalls)
			}
		})
	}
}

func TestHeartbeatRouteLogsTraceContextWithoutToken(t *testing.T) {
	var logBuf bytes.Buffer
	original := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logBuf, nil)))
	t.Cleanup(func() { slog.SetDefault(original) })

	api := &fakeCallbackAPI{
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
	router := newCallbackRouter(api)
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

func boolPtr(v bool) *bool { return &v }

func TestCallbackAndHeartbeatPropagateTraceID(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		makeRequest func() *http.Request
		api         *fakeCallbackAPI
	}{
		{
			name: "回调请求头 TraceID 写入响应头并透传给领域层",
			makeRequest: func() *http.Request {
				return newCallbackRequest(t, "run-trace-cb", "order-center", "callback-token-secret", contract.CallbackRequest{
					RunID:   "run-trace-cb",
					Attempt: 1,
					Status:  contract.CallbackStatusSucceeded,
				})
			},
			api: &fakeCallbackAPI{applyCallbackRes: scheduler.CallbackResult{
				Outcome:   scheduler.CallbackResultSucceeded,
				RunID:     "run-trace-cb",
				ProjectID: "order-center",
				JobKey:    "close-order",
				Attempt:   1,
				RunStatus: scheduler.RunStatusSucceeded,
			}},
		},
		{
			name: "心跳请求头 TraceID 写入响应头并透传给领域层",
			makeRequest: func() *http.Request {
				return newHeartbeatRequest(t, "run-trace-hb", "order-center", "callback-token-secret", contract.HeartbeatRequest{
					RunID:   "run-trace-hb",
					Attempt: 1,
				})
			},
			api: &fakeCallbackAPI{extendLeaseRes: scheduler.ExtendLeaseResult{
				Outcome:    scheduler.LeaseExtendResultExtended,
				RunID:      "run-trace-hb",
				ProjectID:  "order-center",
				JobKey:     "close-order",
				Attempt:    1,
				RunStatus:  scheduler.RunStatusAccepted,
				LeaseUntil: timePtrForTest(time.Date(2026, 12, 27, 7, 0, 0, 0, time.UTC)),
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var capturedTraceID string
			api := &capturingTraceCallbackAPI{inner: tt.api, onCall: func(ctx context.Context) {
				capturedTraceID = observability.TraceIDFromContext(ctx)
			}}
			router := newCallbackRouter(api)
			req := tt.makeRequest()
			wantTrace := req.Header.Get(contract.HeaderTraceID)
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
			}
			if got := rec.Header().Get(contract.HeaderTraceID); got != wantTrace {
				t.Fatalf("响应头 X-Trace-ID = %q，期望 %q", got, wantTrace)
			}
			if capturedTraceID != wantTrace {
				t.Fatalf("领域层 context TraceID = %q，期望 %q", capturedTraceID, wantTrace)
			}
		})
	}
}

// capturingTraceCallbackAPI 在委托真实替身前后捕获 context 中的 TraceID，用于验证 TraceID 注入。
type capturingTraceCallbackAPI struct {
	inner  *fakeCallbackAPI
	onCall func(ctx context.Context)
}

func (c *capturingTraceCallbackAPI) ApplyCallback(ctx context.Context, p scheduler.CallbackParams) (scheduler.CallbackResult, error) {
	c.onCall(ctx)
	return c.inner.ApplyCallback(ctx, p)
}

func (c *capturingTraceCallbackAPI) ExtendAcceptedLease(ctx context.Context, p scheduler.ExtendLeaseParams) (scheduler.ExtendLeaseResult, error) {
	c.onCall(ctx)
	return c.inner.ExtendAcceptedLease(ctx, p)
}

func timePtrForTest(t time.Time) *time.Time { return &t }
