package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lize-y/x1ayu_job/pkg/contract"
)

const (
	testEndpointKeyID   = "k_active"
	testEndpointSecret  = "super-secret-active-key"
	testProjectID       = "order-center"
	testJobKey          = "close-order"
	testRunID           = "run-123"
	testTraceID         = "trace-123"
	testIdempotencyKey  = "order-center:close-order:202612261430"
	testCallbackBaseURL = "http://scheduler.local/api/v1/callbacks/runs"
)

func testNow() time.Time {
	return time.Unix(1700000000, 0).UTC()
}

type syncCall struct {
	RunID      string
	Attempt    int
	HTTPStatus int
	FinishedAt time.Time
}

type acceptedCall struct {
	RunID             string
	Attempt           int
	HTTPStatus        int
	CallbackTokenHash string
	LeaseUntil        time.Time
}

type retryCall struct {
	RunID      string
	Attempt    int
	HTTPStatus int
	LastError  string
	NextRunAt  time.Time
}

type deadCall struct {
	RunID      string
	Attempt    int
	HTTPStatus int
	LastError  string
	FinishedAt time.Time
}

type fakeDispatchStore struct {
	mu sync.Mutex

	endpoint    ProjectEndpoint
	endpointErr error
	jobDef      JobDefinition
	jobDefErr   error
	claims      []ClaimedRun
	claimErr    error
	claimLimit  int
	claimLease  time.Duration

	attempts      []AttemptRecord
	syncCalls     []syncCall
	acceptedCalls []acceptedCall
	retryCalls    []retryCall
	deadCalls     []deadCall
}

func (f *fakeDispatchStore) ClaimDueRuns(_ context.Context, limit int, defaultDispatchLease time.Duration) ([]ClaimedRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.claimLimit = limit
	f.claimLease = defaultDispatchLease
	if f.claimErr != nil {
		return nil, f.claimErr
	}
	out := make([]ClaimedRun, len(f.claims))
	copy(out, f.claims)
	return out, nil
}

func (f *fakeDispatchStore) GetEndpointByProjectID(_ context.Context, _ string) (ProjectEndpoint, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.endpointErr != nil {
		return ProjectEndpoint{}, f.endpointErr
	}
	return f.endpoint, nil
}

func (f *fakeDispatchStore) GetJobDefinition(_ context.Context, _, _ string) (JobDefinition, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.jobDefErr != nil {
		return JobDefinition{}, f.jobDefErr
	}
	return f.jobDef, nil
}

func (f *fakeDispatchStore) RecordAttempt(_ context.Context, rec AttemptRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attempts = append(f.attempts, rec)
	return nil
}

func (f *fakeDispatchStore) CompleteSyncSuccess(_ context.Context, runID string, attempt, httpStatus int, finishedAt time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.syncCalls = append(f.syncCalls, syncCall{RunID: runID, Attempt: attempt, HTTPStatus: httpStatus, FinishedAt: finishedAt})
	return nil
}

func (f *fakeDispatchStore) MarkAccepted(_ context.Context, runID string, attempt, httpStatus int, callbackTokenHash string, leaseUntil time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acceptedCalls = append(f.acceptedCalls, acceptedCall{
		RunID: runID, Attempt: attempt, HTTPStatus: httpStatus,
		CallbackTokenHash: callbackTokenHash, LeaseUntil: leaseUntil,
	})
	return nil
}

func (f *fakeDispatchStore) ScheduleRetry(_ context.Context, runID string, attempt, httpStatus int, lastError string, nextRunAt time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.retryCalls = append(f.retryCalls, retryCall{
		RunID: runID, Attempt: attempt, HTTPStatus: httpStatus,
		LastError: lastError, NextRunAt: nextRunAt,
	})
	return nil
}

func (f *fakeDispatchStore) MarkDead(_ context.Context, runID string, attempt, httpStatus int, lastError string, finishedAt time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deadCalls = append(f.deadCalls, deadCall{
		RunID: runID, Attempt: attempt, HTTPStatus: httpStatus,
		LastError: lastError, FinishedAt: finishedAt,
	})
	return nil
}

func (f *fakeDispatchStore) snapshot() (attempts []AttemptRecord, syncs []syncCall, accepted []acceptedCall, retries []retryCall, dead []deadCall) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]AttemptRecord(nil), f.attempts...),
		append([]syncCall(nil), f.syncCalls...),
		append([]acceptedCall(nil), f.acceptedCalls...),
		append([]retryCall(nil), f.retryCalls...),
		append([]deadCall(nil), f.deadCalls...)
}

type capturedTrigger struct {
	Method  string
	Path    string
	Headers http.Header
	Body    contract.TriggerRequest
	RawBody []byte
}

type triggerCapture struct {
	mu       sync.Mutex
	requests []capturedTrigger
}

func (c *triggerCapture) add(req capturedTrigger) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.requests = append(c.requests, req)
}

func (c *triggerCapture) last() capturedTrigger {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.requests) == 0 {
		return capturedTrigger{}
	}
	return c.requests[len(c.requests)-1]
}

func (c *triggerCapture) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.requests)
}

func newContractServer(
	t *testing.T,
	respond func(w http.ResponseWriter, r *http.Request, trig contract.TriggerRequest),
) (*httptest.Server, *triggerCapture) {
	t.Helper()
	capture := &triggerCapture{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("读取触发请求体失败: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		verifyErr := contract.Verify(contract.VerifyInput{
			Method:    r.Method,
			Path:      r.URL.RequestURI(),
			ProjectID: r.Header.Get(contract.HeaderProjectID),
			KeyID:     r.Header.Get(contract.HeaderKeyID),
			Timestamp: r.Header.Get(contract.HeaderTimestamp),
			Nonce:     r.Header.Get(contract.HeaderNonce),
			RunID:     r.Header.Get(contract.HeaderRunID),
			Attempt:   r.Header.Get(contract.HeaderAttempt),
			Signature: r.Header.Get(contract.HeaderSignature),
			Body:      raw,
			Now:       testNow(),
			Lookup: contract.KeyPair{
				ActiveKeyID:  testEndpointKeyID,
				ActiveSecret: testEndpointSecret,
			},
		})
		if verifyErr != nil {
			t.Errorf("下发请求契约验签失败: %v", verifyErr)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var trig contract.TriggerRequest
		if unmarshalErr := json.Unmarshal(raw, &trig); unmarshalErr != nil {
			t.Errorf("反序列化触发请求体失败: %v", unmarshalErr)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		capture.add(capturedTrigger{
			Method:  r.Method,
			Path:    r.URL.Path,
			Headers: r.Header.Clone(),
			Body:    trig,
			RawBody: raw,
		})
		respond(w, r, trig)
	}))
	t.Cleanup(server.Close)
	return server, capture
}

func baseEndpoint(baseURL string) ProjectEndpoint {
	return ProjectEndpoint{
		ID:            1,
		ProjectID:     testProjectID,
		Name:          "订单中心",
		BaseURL:       baseURL,
		ActiveKeyID:   testEndpointKeyID,
		ActiveSecret:  testEndpointSecret,
		HTTPTimeoutMS: 200,
		Status:        EndpointStatusActive,
	}
}

func baseJobDef() JobDefinition {
	return JobDefinition{
		ID:                  1,
		ProjectID:           testProjectID,
		JobKey:              testJobKey,
		Name:                "关闭超时订单",
		TargetPath:          "/jobs/execute?mode=fast",
		HTTPMethod:          HTTPMethodPost,
		ScheduleType:        ScheduleTypeCron,
		CronExpr:            "*/5 * * * *",
		Timezone:            "UTC",
		Payload:             []byte(`{"batch_size":200}`),
		MaxRetries:          3,
		AllowAsync:          false,
		DispatchLeaseTTLSec: 4,
		AcceptedLeaseTTLSec: 30,
		Status:              JobStatusEnabled,
	}
}

func baseClaimedRun() ClaimedRun {
	return ClaimedRun{
		JobRun: JobRun{
			ID:             1,
			RunID:          testRunID,
			ProjectID:      testProjectID,
			JobKey:         testJobKey,
			IdempotencyKey: testIdempotencyKey,
			Status:         RunStatusDispatching,
			Attempt:        1,
			MaxRetries:     3,
			ScheduledAt:    testNow().Add(-time.Minute),
			NextRunAt:      testNow(),
			Payload:        []byte(`{"batch_size":200}`),
			TraceID:        testTraceID,
			IsReplay:       false,
		},
		DispatchLeaseTTL: 4 * time.Second,
	}
}

func newTestDispatcher(t *testing.T, store DispatchStore, callbackBaseURL string, logger *slog.Logger) *Dispatcher {
	t.Helper()
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	dispatcher, err := NewDispatcher(DispatcherConfig{
		Store:           store,
		Logger:          logger,
		CallbackBaseURL: callbackBaseURL,
		Now:             testNow,
		Backoff: BackoffPolicy{
			Base:        time.Second,
			Max:         10 * time.Second,
			JitterRatio: 0,
		},
	})
	if err != nil {
		t.Fatalf("NewDispatcher() 返回错误: %v", err)
	}
	return dispatcher
}

func TestNewDispatcherValidation(t *testing.T) {
	t.Parallel()
	if _, err := NewDispatcher(DispatcherConfig{}); err == nil {
		t.Fatalf("缺少 Store 应返回错误")
	}
}

func TestDispatcherSyncSuccess200(t *testing.T) {
	t.Parallel()
	const responseBody = `{"code":"OK","message":"done","data":{"closed":142}}`
	server, capture := newContractServer(t, func(w http.ResponseWriter, _ *http.Request, _ contract.TriggerRequest) {
		w.Header().Set(contract.HeaderContentType, contract.ContentTypeJSON)
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write([]byte(responseBody)); err != nil {
			t.Errorf("写响应失败: %v", err)
		}
	})

	store := &fakeDispatchStore{endpoint: baseEndpoint(server.URL), jobDef: baseJobDef()}
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	dispatcher := newTestDispatcher(t, store, testCallbackBaseURL, logger)
	run := baseClaimedRun()
	if err := dispatcher.Dispatch(context.Background(), run); err != nil {
		t.Fatalf("Dispatch() 返回错误: %v", err)
	}

	if capture.count() != 1 {
		t.Fatalf("下游收到请求次数 = %d, want 1", capture.count())
	}
	got := capture.last()
	if got.Method != http.MethodPost || got.Path != "/jobs/execute" {
		t.Fatalf("请求方法/路径 = %s %s", got.Method, got.Path)
	}
	if got.Headers.Get(contract.HeaderProjectID) != testProjectID ||
		got.Headers.Get(contract.HeaderKeyID) != testEndpointKeyID ||
		got.Headers.Get(contract.HeaderTimestamp) != "1700000000" ||
		got.Headers.Get(contract.HeaderRunID) != testRunID ||
		got.Headers.Get(contract.HeaderAttempt) != "1" ||
		got.Headers.Get(contract.HeaderIdempotencyKey) != testIdempotencyKey ||
		got.Headers.Get(contract.HeaderTraceID) != testTraceID ||
		got.Headers.Get(contract.HeaderReplay) != "false" ||
		got.Headers.Get(contract.HeaderNonce) == "" ||
		got.Headers.Get(contract.HeaderSignature) == "" {
		t.Fatalf("触发请求头不符合契约: %+v", got.Headers)
	}
	if got.Headers.Get(contract.HeaderCallbackURL) != "" || got.Headers.Get(contract.HeaderCallbackToken) != "" {
		t.Fatalf("同步任务不应携带回调头")
	}
	if got.Body.RunID != testRunID || got.Body.ProjectID != testProjectID || got.Body.JobKey != testJobKey ||
		got.Body.Attempt != 1 || got.Body.IdempotencyKey != testIdempotencyKey || got.Body.Replay ||
		!got.Body.ScheduledAt.Equal(testNow().Add(-time.Minute)) ||
		string(got.Body.Payload) != `{"batch_size":200}` {
		t.Fatalf("触发请求体不符合契约: %+v", got.Body)
	}

	attempts, syncs, accepted, retries, dead := store.snapshot()
	if len(attempts) != 1 || attempts[0].HTTPStatus != 200 || attempts[0].ResponseSummary != responseBody ||
		attempts[0].Attempt != 1 || attempts[0].RunID != testRunID || attempts[0].ErrorMessage != "" {
		t.Fatalf("job_attempts 留痕异常: %+v", attempts)
	}
	if len(syncs) != 1 || syncs[0].RunID != testRunID || syncs[0].Attempt != 1 ||
		syncs[0].HTTPStatus != 200 || !syncs[0].FinishedAt.Equal(testNow()) {
		t.Fatalf("同步成功推进异常: %+v", syncs)
	}
	if len(accepted) != 0 || len(retries) != 0 || len(dead) != 0 {
		t.Fatalf("不应出现其他状态推进: accepted=%v retries=%v dead=%v", accepted, retries, dead)
	}
	logs := logBuf.String()
	if strings.Contains(logs, testEndpointSecret) || strings.Contains(logs, got.Headers.Get(contract.HeaderSignature)) {
		t.Fatalf("日志泄露了密钥或签名原文: %s", logs)
	}
	for _, required := range []string{
		`"trace_id":"` + testTraceID + `"`,
		`"project_id":"` + testProjectID + `"`,
		`"job_key":"` + testJobKey + `"`,
		`"run_id":"` + testRunID + `"`,
		`"attempt":1`,
	} {
		if !strings.Contains(logs, required) {
			t.Fatalf("任务链路日志缺少关联字段 %s: %s", required, logs)
		}
	}
}

func TestDispatcherAsyncAccepted202(t *testing.T) {
	t.Parallel()
	server, capture := newContractServer(t, func(w http.ResponseWriter, _ *http.Request, _ contract.TriggerRequest) {
		w.Header().Set(contract.HeaderContentType, contract.ContentTypeJSON)
		w.WriteHeader(http.StatusAccepted)
		if _, err := w.Write([]byte(`{"code":"OK","message":"accepted"}`)); err != nil {
			t.Errorf("写响应失败: %v", err)
		}
	})

	def := baseJobDef()
	def.AllowAsync = true
	store := &fakeDispatchStore{endpoint: baseEndpoint(server.URL), jobDef: def}
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	dispatcher := newTestDispatcher(t, store, testCallbackBaseURL, logger)
	run := baseClaimedRun()
	run.Attempt = 2
	if err := dispatcher.Dispatch(context.Background(), run); err != nil {
		t.Fatalf("Dispatch() 返回错误: %v", err)
	}

	got := capture.last()
	callbackToken := got.Headers.Get(contract.HeaderCallbackToken)
	if callbackToken == "" {
		t.Fatalf("202 异步请求必须携带 X-Callback-Token")
	}
	wantCallbackURL := testCallbackBaseURL + "/" + testRunID
	if got.Headers.Get(contract.HeaderCallbackURL) != wantCallbackURL {
		t.Fatalf("X-Callback-URL = %q, want %q", got.Headers.Get(contract.HeaderCallbackURL), wantCallbackURL)
	}
	if got.Body.Attempt != 2 {
		t.Fatalf("触发请求体 attempt = %d, want 2", got.Body.Attempt)
	}

	_, syncs, accepted, retries, dead := store.snapshot()
	if len(syncs) != 0 || len(retries) != 0 || len(dead) != 0 {
		t.Fatalf("202 不应推进为其他状态")
	}
	if len(accepted) != 1 {
		t.Fatalf("应推进 ACCEPTED 一次，实际 %d", len(accepted))
	}
	acc := accepted[0]
	if acc.RunID != testRunID || acc.Attempt != 2 || acc.HTTPStatus != 202 {
		t.Fatalf("ACCEPTED 推进记录异常: %+v", acc)
	}
	if acc.CallbackTokenHash != HashCallbackToken(callbackToken) || acc.CallbackTokenHash == callbackToken {
		t.Fatalf("回调令牌必须仅保存 SHA-256 哈希")
	}
	if !acc.LeaseUntil.Equal(testNow().Add(30 * time.Second)) {
		t.Fatalf("ACCEPTED 租约到期 = %v, want %v", acc.LeaseUntil, testNow().Add(30*time.Second))
	}

	logs := logBuf.String()
	for _, sensitive := range []string{testEndpointSecret, callbackToken, got.Headers.Get(contract.HeaderSignature)} {
		if strings.Contains(logs, sensitive) {
			t.Fatalf("日志泄露敏感信息: %s", logs)
		}
	}
	for _, required := range []string{
		`"trace_id":"` + testTraceID + `"`,
		`"project_id":"` + testProjectID + `"`,
		`"job_key":"` + testJobKey + `"`,
		`"run_id":"` + testRunID + `"`,
		`"attempt":2`,
	} {
		if !strings.Contains(logs, required) {
			t.Fatalf("日志缺少关联字段 %s: %s", required, logs)
		}
	}
}

func TestDispatcherStatusMachineBranches(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name              string
		status            int
		retryAfter        string
		allowAsync        bool
		attempt           int
		maxRetries        int
		wantSync          int
		wantAccepted      int
		wantRetry         int
		wantDead          int
		wantRetryDelay    time.Duration
		wantDeadHTTP      int
		wantDeadErrSubstr string
		wantAttemptHTTP   int
	}{
		{
			name:              "202 未启用异步按契约不匹配进 DEAD",
			status:            http.StatusAccepted,
			allowAsync:        false,
			attempt:           1,
			maxRetries:        3,
			wantDead:          1,
			wantDeadHTTP:      202,
			wantDeadErrSubstr: "未启用异步模式",
			wantAttemptHTTP:   202,
		},
		{
			name:              "400 不可重试直接 DEAD",
			status:            http.StatusBadRequest,
			attempt:           1,
			maxRetries:        3,
			wantDead:          1,
			wantDeadHTTP:      400,
			wantDeadErrSubstr: "http status 400",
			wantAttemptHTTP:   400,
		},
		{
			name:              "404 不可重试直接 DEAD",
			status:            http.StatusNotFound,
			attempt:           1,
			maxRetries:        3,
			wantDead:          1,
			wantDeadHTTP:      404,
			wantDeadErrSubstr: "http status 404",
			wantAttemptHTTP:   404,
		},
		{
			name:            "429 遵循 Retry-After 安排重试",
			status:          http.StatusTooManyRequests,
			retryAfter:      "7",
			attempt:         1,
			maxRetries:      3,
			wantRetry:       1,
			wantRetryDelay:  7 * time.Second,
			wantAttemptHTTP: 429,
		},
		{
			name:              "429 达到最大尝试次数进 DEAD",
			status:            http.StatusTooManyRequests,
			retryAfter:        "7",
			attempt:           3,
			maxRetries:        3,
			wantDead:          1,
			wantDeadHTTP:      429,
			wantDeadErrSubstr: "http status 429",
			wantAttemptHTTP:   429,
		},
		{
			name:            "500 指数退避重试",
			status:          http.StatusInternalServerError,
			attempt:         2,
			maxRetries:      3,
			wantRetry:       1,
			wantRetryDelay:  2 * time.Second,
			wantAttemptHTTP: 500,
		},
		{
			name:              "500 达到最大尝试次数进 DEAD",
			status:            http.StatusInternalServerError,
			attempt:           3,
			maxRetries:        3,
			wantDead:          1,
			wantDeadHTTP:      500,
			wantDeadErrSubstr: "http status 500",
			wantAttemptHTTP:   500,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			server, _ := newContractServer(t, func(w http.ResponseWriter, _ *http.Request, _ contract.TriggerRequest) {
				if tt.retryAfter != "" {
					w.Header().Set(contract.HeaderRetryAfter, tt.retryAfter)
				}
				w.WriteHeader(tt.status)
				if _, err := w.Write([]byte(`{"code":"MOCK","message":"mock response"}`)); err != nil {
					t.Errorf("写响应失败: %v", err)
				}
			})
			def := baseJobDef()
			def.AllowAsync = tt.allowAsync
			store := &fakeDispatchStore{endpoint: baseEndpoint(server.URL), jobDef: def}
			dispatcher := newTestDispatcher(t, store, testCallbackBaseURL, nil)
			run := baseClaimedRun()
			run.Attempt = tt.attempt
			run.MaxRetries = tt.maxRetries
			if err := dispatcher.Dispatch(context.Background(), run); err != nil {
				t.Fatalf("Dispatch() 返回错误: %v", err)
			}

			attempts, syncs, accepted, retries, dead := store.snapshot()
			if len(attempts) != 1 || attempts[0].HTTPStatus != tt.wantAttemptHTTP ||
				attempts[0].ResponseSummary != `{"code":"MOCK","message":"mock response"}` {
				t.Fatalf("投递留痕异常: %+v", attempts)
			}
			if len(syncs) != tt.wantSync || len(accepted) != tt.wantAccepted ||
				len(retries) != tt.wantRetry || len(dead) != tt.wantDead {
				t.Fatalf("状态推进数量异常: sync=%d accepted=%d retry=%d dead=%d",
					len(syncs), len(accepted), len(retries), len(dead))
			}
			if tt.wantRetry == 1 {
				wantNext := testNow().Add(tt.wantRetryDelay)
				if !retries[0].NextRunAt.Equal(wantNext) || retries[0].HTTPStatus != tt.status ||
					retries[0].LastError != "http status "+strconv.Itoa(tt.status) {
					t.Fatalf("重试推进异常: %+v, want next=%v", retries[0], wantNext)
				}
			}
			if tt.wantDead == 1 {
				if dead[0].HTTPStatus != tt.wantDeadHTTP || !strings.Contains(dead[0].LastError, tt.wantDeadErrSubstr) {
					t.Fatalf("死信推进异常: %+v", dead[0])
				}
			}
		})
	}
}

func TestDispatcherTimeoutBudgetAndRetry(t *testing.T) {
	t.Parallel()
	server, _ := newContractServer(t, func(_ http.ResponseWriter, r *http.Request, _ contract.TriggerRequest) {
		<-r.Context().Done()
	})

	store := &fakeDispatchStore{endpoint: baseEndpoint(server.URL), jobDef: baseJobDef()}
	dispatcher := newTestDispatcher(t, store, testCallbackBaseURL, nil)
	run := baseClaimedRun()
	run.DispatchLeaseTTL = 400 * time.Millisecond
	store.endpoint.HTTPTimeoutMS = 5000

	start := time.Now()
	if err := dispatcher.Dispatch(context.Background(), run); err != nil {
		t.Fatalf("Dispatch() 返回错误: %v", err)
	}
	elapsed := time.Since(start)
	if elapsed < 150*time.Millisecond || elapsed > 350*time.Millisecond {
		t.Fatalf("超时预算钳制异常: elapsed=%v, 期望约 200ms（lease/2）", elapsed)
	}

	attempts, syncs, accepted, retries, dead := store.snapshot()
	if len(attempts) != 1 || attempts[0].HTTPStatus != 0 || attempts[0].ErrorMessage == "" ||
		attempts[0].DurationMS < 150 {
		t.Fatalf("超时留痕异常: %+v", attempts)
	}
	if len(syncs) != 0 || len(accepted) != 0 || len(retries) != 1 || len(dead) != 0 {
		t.Fatalf("超时后应安排重试: sync=%v accepted=%v retry=%v dead=%v", syncs, accepted, retries, dead)
	}
	if !retries[0].NextRunAt.Equal(testNow().Add(time.Second)) {
		t.Fatalf("超时重试时间 = %v, want %v", retries[0].NextRunAt, testNow().Add(time.Second))
	}
}

func TestDispatcherPreDispatchFailures(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name         string
		setup        func(store *fakeDispatchStore, def *JobDefinition)
		callbackBase string
		wantErr      string
	}{
		{
			name: "接入点不存在",
			setup: func(store *fakeDispatchStore, _ *JobDefinition) {
				store.endpointErr = ErrNotFound
			},
			callbackBase: testCallbackBaseURL,
			wantErr:      "加载接入点配置失败",
		},
		{
			name: "接入点禁用",
			setup: func(store *fakeDispatchStore, _ *JobDefinition) {
				store.endpoint.Status = EndpointStatusDisabled
			},
			callbackBase: testCallbackBaseURL,
			wantErr:      "接入点未启用",
		},
		{
			name: "任务定义不存在",
			setup: func(store *fakeDispatchStore, _ *JobDefinition) {
				store.jobDefErr = ErrNotFound
			},
			callbackBase: testCallbackBaseURL,
			wantErr:      "加载任务定义失败",
		},
		{
			name: "异步任务缺少回调前缀",
			setup: func(_ *fakeDispatchStore, def *JobDefinition) {
				def.AllowAsync = true
			},
			callbackBase: "",
			wantErr:      "异步任务未配置回调地址前缀",
		},
		{
			name: "payload 非法 JSON",
			setup: func(_ *fakeDispatchStore, _ *JobDefinition) {
			},
			callbackBase: testCallbackBaseURL,
			wantErr:      "任务 payload 不是合法 JSON",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			server, capture := newContractServer(t, func(w http.ResponseWriter, _ *http.Request, _ contract.TriggerRequest) {
				w.WriteHeader(http.StatusOK)
			})
			def := baseJobDef()
			store := &fakeDispatchStore{endpoint: baseEndpoint(server.URL), jobDef: def}
			tt.setup(store, &store.jobDef)
			dispatcher := newTestDispatcher(t, store, tt.callbackBase, nil)
			run := baseClaimedRun()
			if tt.name == "payload 非法 JSON" {
				run.Payload = []byte("{bad")
			}
			if err := dispatcher.Dispatch(context.Background(), run); err != nil {
				t.Fatalf("Dispatch() 返回错误: %v", err)
			}
			if capture.count() != 0 {
				t.Fatalf("投递前失败不应发出 HTTP 请求")
			}
			attempts, _, _, _, dead := store.snapshot()
			if len(attempts) != 1 || attempts[0].HTTPStatus != 0 ||
				!strings.Contains(attempts[0].ErrorMessage, tt.wantErr) {
				t.Fatalf("投递前失败留痕异常: %+v", attempts)
			}
			if len(dead) != 1 || !strings.Contains(dead[0].LastError, tt.wantErr) {
				t.Fatalf("投递前失败应进 DEAD: %+v", dead)
			}
		})
	}
}

func TestDispatcherDispatchDue(t *testing.T) {
	t.Parallel()
	server, capture := newContractServer(t, func(w http.ResponseWriter, _ *http.Request, _ contract.TriggerRequest) {
		w.WriteHeader(http.StatusOK)
	})
	run1 := baseClaimedRun()
	run2 := baseClaimedRun()
	run2.RunID = "run-456"
	run2.IdempotencyKey = "order-center:close-order:202612261435"
	store := &fakeDispatchStore{
		endpoint: baseEndpoint(server.URL),
		jobDef:   baseJobDef(),
		claims:   []ClaimedRun{run1, run2},
	}
	dispatcher := newTestDispatcher(t, store, testCallbackBaseURL, nil)
	processed, err := dispatcher.DispatchDue(context.Background(), 5, 3*time.Second)
	if err != nil {
		t.Fatalf("DispatchDue() 返回错误: %v", err)
	}
	if processed != 2 || capture.count() != 2 {
		t.Fatalf("processed=%d requests=%d, want 2/2", processed, capture.count())
	}
	_, syncs, _, _, _ := store.snapshot()
	if len(syncs) != 2 {
		t.Fatalf("应推进两条 SUCCEEDED，实际 %d", len(syncs))
	}
	store.mu.Lock()
	gotLimit, gotLease := store.claimLimit, store.claimLease
	store.mu.Unlock()
	if gotLimit != 5 || gotLease != 3*time.Second {
		t.Fatalf("ClaimDueRuns 参数 = (%d, %v), want (5, 3s)", gotLimit, gotLease)
	}
}

func TestDispatcherDispatchDueClaimError(t *testing.T) {
	t.Parallel()
	store := &fakeDispatchStore{claimErr: errors.New("db down")}
	dispatcher := newTestDispatcher(t, store, "", nil)
	if _, err := dispatcher.DispatchDue(context.Background(), 5, time.Second); err == nil {
		t.Fatalf("抢占失败应返回错误")
	}
}
