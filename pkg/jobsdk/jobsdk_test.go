package jobsdk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lize-y/x1ayu_job/pkg/contract"
)

const (
	testProjectID     = "order-center"
	testActiveKeyID   = "k_active"
	testActiveSecret  = "secret-active"
	testOldKeyID      = "k_old"
	testOldSecret     = "secret-old"
	testRunID         = "run-0001"
	testIdempotency   = "order-center:close-order:202612261430"
	testCallbackURL   = "http://scheduler.local/api/v1/callbacks/runs/run-0001"
	testCallbackToken = "cb-token-abc"
	testTraceID       = "trace-abc"
)

func buildTriggerBody(t *testing.T) []byte {
	t.Helper()
	req := contract.TriggerRequest{
		RunID:          testRunID,
		ProjectID:      testProjectID,
		JobKey:         "close-order",
		Attempt:        2,
		IdempotencyKey: testIdempotency,
		ScheduledAt:    time.Date(2026, 12, 26, 6, 30, 0, 0, time.UTC),
		Replay:         false,
		Payload:        json.RawMessage(`{"batch_size":200}`),
	}
	body, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("序列化触发请求失败: %v", err)
	}
	return body
}

type signedRequestOptions struct {
	method         string
	path           string
	body           []byte
	projectID      string
	keyID          string
	secret         string
	timestamp      string
	nonce          string
	runID          string
	attempt        string
	idempotencyKey string
	replayHeader   string
	callbackURL    string
	callbackToken  string
	traceID        string
}

func newSignedRequest(t *testing.T, opts signedRequestOptions) *http.Request {
	t.Helper()
	if opts.method == "" {
		opts.method = http.MethodPost
	}
	if opts.path == "" {
		opts.path = "/jobs/ok?mode=fast"
	}
	if opts.projectID == "" {
		opts.projectID = testProjectID
	}
	if opts.keyID == "" {
		opts.keyID = testActiveKeyID
	}
	if opts.secret == "" {
		opts.secret = testActiveSecret
	}
	if opts.timestamp == "" {
		opts.timestamp = "1700000000"
	}
	if opts.nonce == "" {
		opts.nonce = "nonce-0001"
	}
	if opts.runID == "" {
		opts.runID = testRunID
	}
	if opts.attempt == "" {
		opts.attempt = "2"
	}
	if opts.idempotencyKey == "" {
		opts.idempotencyKey = testIdempotency
	}
	if opts.body == nil {
		opts.body = buildTriggerBody(t)
	}

	req := httptest.NewRequestWithContext(context.Background(), opts.method, opts.path, bytes.NewReader(opts.body))
	req.Header.Set(contract.HeaderContentType, contract.ContentTypeJSON)
	req.Header.Set(contract.HeaderProjectID, opts.projectID)
	req.Header.Set(contract.HeaderKeyID, opts.keyID)
	req.Header.Set(contract.HeaderTimestamp, opts.timestamp)
	req.Header.Set(contract.HeaderNonce, opts.nonce)
	req.Header.Set(contract.HeaderRunID, opts.runID)
	req.Header.Set(contract.HeaderAttempt, opts.attempt)
	req.Header.Set(contract.HeaderIdempotencyKey, opts.idempotencyKey)
	if opts.replayHeader != "" {
		req.Header.Set(contract.HeaderReplay, opts.replayHeader)
	}
	if opts.callbackURL != "" {
		req.Header.Set(contract.HeaderCallbackURL, opts.callbackURL)
	}
	if opts.callbackToken != "" {
		req.Header.Set(contract.HeaderCallbackToken, opts.callbackToken)
	}
	if opts.traceID != "" {
		req.Header.Set(contract.HeaderTraceID, opts.traceID)
	}

	sig := contract.Sign(opts.secret, contract.SignInput{
		Method:    opts.method,
		Path:      req.URL.RequestURI(),
		ProjectID: opts.projectID,
		KeyID:     opts.keyID,
		Timestamp: opts.timestamp,
		Nonce:     opts.nonce,
		RunID:     opts.runID,
		Attempt:   opts.attempt,
		Body:      opts.body,
	})
	req.Header.Set(contract.HeaderSignature, sig)
	return req
}

func fixedVerifyConfig(now time.Time) VerifyConfig {
	return VerifyConfig{
		ProjectID:        testProjectID,
		ActiveKeyID:      testActiveKeyID,
		ActiveSecret:     testActiveSecret,
		SecondaryKeyID:   testOldKeyID,
		SecondarySecret:  testOldSecret,
		NonceStore:       NewMemoryNonceStore(),
		MaxTimestampSkew: 300 * time.Second,
		Now:              func() time.Time { return now },
	}
}

func TestVerifyMiddlewareSuccess(t *testing.T) {
	t.Parallel()
	now := time.Unix(1700000000, 0)
	cases := []struct {
		name string
		opts signedRequestOptions
	}{
		{
			name: "active 密钥同步请求",
			opts: signedRequestOptions{
				keyID:          testActiveKeyID,
				secret:         testActiveSecret,
				callbackURL:    testCallbackURL,
				callbackToken:  testCallbackToken,
				traceID:        testTraceID,
				replayHeader:   "false",
				idempotencyKey: testIdempotency,
			},
		},
		{
			name: "secondary 旧密钥轮换请求",
			opts: signedRequestOptions{
				keyID:  testOldKeyID,
				secret: testOldSecret,
				nonce:  "nonce-secondary",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var (
				gotInfo     TriggerContext
				gotOK       bool
				gotBodyText string
			)
			handler := VerifyMiddleware(fixedVerifyConfig(now))(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotInfo, gotOK = TriggerFromContext(r.Context())
				bodyBuf := new(bytes.Buffer)
				if _, err := bodyBuf.ReadFrom(r.Body); err != nil {
					t.Errorf("读取恢复后的请求体失败: %v", err)
				}
				gotBodyText = bodyBuf.String()
				WriteOK(w, "ok", map[string]any{"received": true})
			}))

			req := newSignedRequest(t, tc.opts)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("状态码 = %d, want 200, body=%s", rec.Code, rec.Body.String())
			}
			if ct := rec.Header().Get(contract.HeaderContentType); ct != contract.ContentTypeJSON {
				t.Fatalf("Content-Type = %q, want %q", ct, contract.ContentTypeJSON)
			}
			var resp contract.TriggerResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("响应不是合法 JSON: %v", err)
			}
			if resp.Code != contract.ResponseCodeOK || resp.Message != "ok" {
				t.Fatalf("响应体 = %+v", resp)
			}
			if !gotOK {
				t.Fatalf("TriggerFromContext 应返回 true")
			}
			if gotInfo.Request.RunID != testRunID || gotInfo.Request.JobKey != "close-order" {
				t.Fatalf("TriggerContext.Request = %+v", gotInfo.Request)
			}
			if gotInfo.CallbackURL != tc.opts.callbackURL || gotInfo.CallbackToken != tc.opts.callbackToken ||
				gotInfo.TraceID != tc.opts.traceID || gotInfo.Replay != false {
				t.Fatalf("TriggerContext 元信息 = %+v", gotInfo)
			}
			if gotBodyText != string(tc.opts.body) && tc.opts.body != nil {
				t.Fatalf("下游读取到的请求体与原始请求体不一致")
			}
			if tc.opts.body == nil && gotBodyText != string(buildTriggerBody(t)) {
				t.Fatalf("下游读取到的默认请求体与原始请求体不一致")
			}
			if gotInfo.KeyID != tc.opts.keyID {
				t.Fatalf("KeyID = %q, want %q", gotInfo.KeyID, tc.opts.keyID)
			}
		})
	}
}

type failingNonceStore struct{}

func (failingNonceStore) CheckAndStore(_ context.Context, _, _ string, _ time.Duration) (bool, error) {
	return false, errors.New("nonce store unavailable")
}

func TestVerifyMiddlewareFailures(t *testing.T) {
	t.Parallel()
	now := time.Unix(1700000000, 0)
	validBody := buildTriggerBody(t)

	tests := []struct {
		name       string
		configure  func(cfg *VerifyConfig)
		buildReq   func(t *testing.T) *http.Request
		wantStatus int
		wantCode   string
	}{
		{
			name: "签名被篡改",
			buildReq: func(t *testing.T) *http.Request {
				req := newSignedRequest(t, signedRequestOptions{})
				req.Header.Set(contract.HeaderSignature, "v1=deadbeef")
				return req
			},
			wantStatus: http.StatusUnauthorized,
			wantCode:   contract.ErrorCodeUnauthorized,
		},
		{
			name: "缺少签名头",
			buildReq: func(t *testing.T) *http.Request {
				req := newSignedRequest(t, signedRequestOptions{})
				req.Header.Del(contract.HeaderSignature)
				return req
			},
			wantStatus: http.StatusUnauthorized,
			wantCode:   contract.ErrorCodeUnauthorized,
		},
		{
			name: "时间戳超窗",
			buildReq: func(t *testing.T) *http.Request {
				return newSignedRequest(t, signedRequestOptions{timestamp: "1699999699"})
			},
			wantStatus: http.StatusUnauthorized,
			wantCode:   contract.ErrorCodeUnauthorized,
		},
		{
			name: "未知密钥版本",
			buildReq: func(t *testing.T) *http.Request {
				return newSignedRequest(t, signedRequestOptions{keyID: "k_unknown", secret: "secret-x"})
			},
			wantStatus: http.StatusUnauthorized,
			wantCode:   contract.ErrorCodeUnauthorized,
		},
		{
			name: "项目标识不匹配",
			buildReq: func(t *testing.T) *http.Request {
				body := buildBodyWithOverrides(t, map[string]any{"project_id": "other-project"})
				return newSignedRequest(t, signedRequestOptions{
					body:           body,
					projectID:      "other-project",
					idempotencyKey: testIdempotency,
				})
			},
			wantStatus: http.StatusForbidden,
			wantCode:   contract.ErrorCodeForbidden,
		},
		{
			name: "请求体不是合法 JSON",
			buildReq: func(t *testing.T) *http.Request {
				return newSignedRequest(t, signedRequestOptions{body: []byte("{not-json")})
			},
			wantStatus: http.StatusBadRequest,
			wantCode:   contract.ErrorCodeInvalidArgument,
		},
		{
			name: "请求体与签名头不一致",
			buildReq: func(t *testing.T) *http.Request {
				body := buildBodyWithOverrides(t, map[string]any{"run_id": "run-other"})
				return newSignedRequest(t, signedRequestOptions{body: body})
			},
			wantStatus: http.StatusBadRequest,
			wantCode:   contract.ErrorCodeInvalidArgument,
		},
		{
			name: "X-Replay 非法取值",
			buildReq: func(t *testing.T) *http.Request {
				return newSignedRequest(t, signedRequestOptions{replayHeader: "not-bool"})
			},
			wantStatus: http.StatusBadRequest,
			wantCode:   contract.ErrorCodeInvalidArgument,
		},
		{
			name: "X-Replay 与请求体不一致",
			buildReq: func(t *testing.T) *http.Request {
				return newSignedRequest(t, signedRequestOptions{replayHeader: "true"})
			},
			wantStatus: http.StatusBadRequest,
			wantCode:   contract.ErrorCodeInvalidArgument,
		},
		{
			name: "请求体超过大小限制",
			configure: func(cfg *VerifyConfig) {
				cfg.MaxBodyBytes = 32
			},
			buildReq: func(t *testing.T) *http.Request {
				return newSignedRequest(t, signedRequestOptions{body: validBody})
			},
			wantStatus: http.StatusBadRequest,
			wantCode:   contract.ErrorCodeInvalidArgument,
		},
		{
			name: "Nonce 存储异常返回 500",
			configure: func(cfg *VerifyConfig) {
				cfg.NonceStore = failingNonceStore{}
			},
			buildReq: func(t *testing.T) *http.Request {
				return newSignedRequest(t, signedRequestOptions{})
			},
			wantStatus: http.StatusInternalServerError,
			wantCode:   contract.ErrorCodeInternalError,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := fixedVerifyConfig(now)
			if tt.configure != nil {
				tt.configure(&cfg)
			}
			nextCalled := false
			handler := VerifyMiddleware(cfg)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				nextCalled = true
				WriteOK(w, "should not reach", nil)
			}))
			req := tt.buildReq(t)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Fatalf("状态码 = %d, want %d, body=%s", rec.Code, tt.wantStatus, rec.Body.String())
			}
			if nextCalled {
				t.Fatalf("验签失败时不应调用下游处理器")
			}
			var resp contract.ErrorResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("错误响应不是合法 JSON: %v", err)
			}
			if resp.Code != tt.wantCode {
				t.Fatalf("错误码 = %q, want %q", resp.Code, tt.wantCode)
			}
		})
	}
}

func buildBodyWithOverrides(t *testing.T, overrides map[string]any) []byte {
	t.Helper()
	req := contract.TriggerRequest{
		RunID:          testRunID,
		ProjectID:      testProjectID,
		JobKey:         "close-order",
		Attempt:        2,
		IdempotencyKey: testIdempotency,
		ScheduledAt:    time.Date(2026, 12, 26, 6, 30, 0, 0, time.UTC),
		Replay:         false,
		Payload:        json.RawMessage(`{"batch_size":200}`),
	}
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("序列化基础请求失败: %v", err)
	}
	var payload map[string]any
	if unmarshalErr := json.Unmarshal(raw, &payload); unmarshalErr != nil {
		t.Fatalf("反序列化基础请求失败: %v", unmarshalErr)
	}
	for k, v := range overrides {
		payload[k] = v
	}
	out, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("序列化覆盖后的请求失败: %v", err)
	}
	return out
}

func TestVerifyMiddlewareRejectsReplayNonce(t *testing.T) {
	t.Parallel()
	now := time.Unix(1700000000, 0)
	cfg := fixedVerifyConfig(now)
	handler := VerifyMiddleware(cfg)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		WriteAccepted(w, "accepted", nil)
	}))

	req1 := newSignedRequest(t, signedRequestOptions{nonce: "same-nonce"})
	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusAccepted {
		t.Fatalf("首次请求状态码 = %d, want 202", rec1.Code)
	}

	req2 := newSignedRequest(t, signedRequestOptions{nonce: "same-nonce"})
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusUnauthorized {
		t.Fatalf("重复 Nonce 状态码 = %d, want 401", rec2.Code)
	}
}

func TestWriteHelpers(t *testing.T) {
	t.Parallel()
	t.Run("WriteOK", func(t *testing.T) {
		t.Parallel()
		rec := httptest.NewRecorder()
		WriteOK(rec, "done", map[string]any{"count": 2})
		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d, want 200", rec.Code)
		}
		var resp contract.TriggerResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("反序列化失败: %v", err)
		}
		if resp.Code != contract.ResponseCodeOK || resp.Message != "done" {
			t.Fatalf("响应体 = %+v", resp)
		}
	})
	t.Run("WriteAccepted", func(t *testing.T) {
		t.Parallel()
		rec := httptest.NewRecorder()
		WriteAccepted(rec, "accepted", nil)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("状态码 = %d, want 202", rec.Code)
		}
		var resp contract.TriggerResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("反序列化失败: %v", err)
		}
		if resp.Code != contract.ResponseCodeOK {
			t.Fatalf("响应体 = %+v", resp)
		}
	})
	t.Run("WriteError", func(t *testing.T) {
		t.Parallel()
		rec := httptest.NewRecorder()
		WriteError(rec, http.StatusTooManyRequests, contract.ErrorCodeRateLimited, "slow down")
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("状态码 = %d, want 429", rec.Code)
		}
		var resp contract.ErrorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("反序列化失败: %v", err)
		}
		if resp.Code != contract.ErrorCodeRateLimited || resp.Message != "slow down" {
			t.Fatalf("响应体 = %+v", resp)
		}
	})
}

func TestMemoryNonceStore(t *testing.T) {
	t.Parallel()
	store := NewMemoryNonceStore()
	current := time.Unix(1700000000, 0)
	store.now = func() time.Time { return current }

	ctx := context.Background()
	ok, err := store.CheckAndStore(ctx, "p1", "n1", 10*time.Second)
	if err != nil || !ok {
		t.Fatalf("首次写入 = (%v, %v), want (true, nil)", ok, err)
	}
	ok, err = store.CheckAndStore(ctx, "p1", "n1", 10*time.Second)
	if err != nil || ok {
		t.Fatalf("TTL 内重复写入 = (%v, %v), want (false, nil)", ok, err)
	}
	ok, err = store.CheckAndStore(ctx, "p2", "n1", 10*time.Second)
	if err != nil || !ok {
		t.Fatalf("不同项目相同 nonce 应允许 = (%v, %v), want (true, nil)", ok, err)
	}
	current = current.Add(11 * time.Second)
	ok, err = store.CheckAndStore(ctx, "p1", "n1", 10*time.Second)
	if err != nil || !ok {
		t.Fatalf("TTL 过期后应允许 = (%v, %v), want (true, nil)", ok, err)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := store.CheckAndStore(canceled, "p1", "n2", time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("已取消 context 应返回 context.Canceled, got %v", err)
	}
}

func TestMemoryNonceStoreConcurrent(t *testing.T) {
	t.Parallel()
	store := NewMemoryNonceStore()
	const workers = 16
	var allowed atomic.Int32
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			ok, err := store.CheckAndStore(context.Background(), "p", "same", time.Minute)
			if err != nil {
				t.Errorf("CheckAndStore 失败: %v", err)
				return
			}
			if ok {
				allowed.Add(1)
			}
		}()
	}
	wg.Wait()
	if allowed.Load() != 1 {
		t.Fatalf("并发同一 nonce 允许次数 = %d, want 1", allowed.Load())
	}
}

func TestCallbackClientReport(t *testing.T) {
	t.Parallel()
	fixedNow := time.Unix(1700000100, 0)
	var (
		mu            sync.Mutex
		gotMethod     string
		gotPath       string
		gotHeaders    http.Header
		gotCallback   contract.CallbackRequest
		responseCode  = http.StatusOK
		responseCount atomic.Int32
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		responseCount.Add(1)
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotHeaders = r.Header.Clone()
		if err := json.NewDecoder(r.Body).Decode(&gotCallback); err != nil {
			t.Errorf("回调请求体解码失败: %v", err)
		}
		w.WriteHeader(responseCode)
	}))
	defer server.Close()

	client := NewCallbackClient(server.Client())
	client.now = func() time.Time { return fixedNow }
	retryable := false
	err := client.Report(context.Background(),
		server.URL+"/api/v1/callbacks/runs/"+testRunID,
		testProjectID,
		testCallbackToken,
		testTraceID,
		contract.CallbackRequest{
			RunID:     testRunID,
			Attempt:   2,
			Status:    contract.CallbackStatusFailed,
			Code:      "ORDER_LOCKED",
			Message:   "orders locked",
			Retryable: &retryable,
		},
	)
	if err != nil {
		t.Fatalf("Report() 返回错误: %v", err)
	}
	if responseCount.Load() != 1 {
		t.Fatalf("回调请求次数 = %d, want 1", responseCount.Load())
	}
	if gotMethod != http.MethodPost || gotPath != "/api/v1/callbacks/runs/"+testRunID {
		t.Fatalf("回调请求方法/路径 = %s %s", gotMethod, gotPath)
	}
	if gotHeaders.Get(contract.HeaderProjectID) != testProjectID ||
		gotHeaders.Get(contract.HeaderCallbackToken) != testCallbackToken ||
		gotHeaders.Get(contract.HeaderTraceID) != testTraceID ||
		gotHeaders.Get(contract.HeaderContentType) != contract.ContentTypeJSON {
		t.Fatalf("回调请求头不符合契约: %+v", gotHeaders)
	}
	if gotCallback.Status != contract.CallbackStatusFailed || gotCallback.Attempt != 2 ||
		!gotCallback.FinishedAt.Equal(fixedNow) || gotCallback.Retryable == nil || *gotCallback.Retryable {
		t.Fatalf("回调请求体 = %+v", gotCallback)
	}

	responseCode = http.StatusInternalServerError
	err = client.Report(context.Background(), server.URL+"/cb", testProjectID, testCallbackToken, "",
		contract.CallbackRequest{RunID: testRunID, Attempt: 1, Status: contract.CallbackStatusSucceeded})
	if err == nil {
		t.Fatalf("500 回调响应应返回错误")
	}
	if strings.Contains(err.Error(), testCallbackToken) {
		t.Fatalf("错误信息不应泄露回调令牌: %v", err)
	}
}

func TestCallbackClientValidation(t *testing.T) {
	t.Parallel()
	client := NewCallbackClient(nil)
	valid := contract.CallbackRequest{RunID: testRunID, Attempt: 1, Status: contract.CallbackStatusSucceeded}
	tests := []struct {
		name    string
		url     string
		project string
		token   string
		req     contract.CallbackRequest
	}{
		{name: "缺少 callback URL", url: "", project: testProjectID, token: testCallbackToken, req: valid},
		{name: "缺少 project id", url: "http://example.invalid/cb", project: "", token: testCallbackToken, req: valid},
		{name: "缺少 token", url: "http://example.invalid/cb", project: testProjectID, token: "", req: valid},
		{name: "缺少 run id", url: "http://example.invalid/cb", project: testProjectID, token: testCallbackToken,
			req: contract.CallbackRequest{Attempt: 1, Status: contract.CallbackStatusSucceeded}},
		{name: "非法状态枚举", url: "http://example.invalid/cb", project: testProjectID, token: testCallbackToken,
			req: contract.CallbackRequest{RunID: testRunID, Attempt: 1, Status: "DONE"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if err := client.Report(context.Background(), tt.url, tt.project, tt.token, "", tt.req); err == nil {
				t.Fatalf("应返回参数校验错误")
			}
		})
	}
}

func TestTriggerFromContextMissing(t *testing.T) {
	t.Parallel()
	if _, ok := TriggerFromContext(context.Background()); ok {
		t.Fatalf("空 context 不应返回 true")
	}
}

func TestCallbackClientExtendLease(t *testing.T) {
	t.Parallel()
	var (
		mu             sync.Mutex
		gotPath        string
		gotHeaders     http.Header
		gotReq         contract.HeartbeatRequest
		gotCalls       int
		responseStatus = http.StatusOK
		responseBody   = `{"code":"OK","message":"heartbeat processed","lease_until":"2026-12-26T07:00:00Z","result":"extended"}`
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		gotCalls++
		gotPath = r.URL.Path
		gotHeaders = r.Header.Clone()
		if err := json.NewDecoder(r.Body).Decode(&gotReq); err != nil {
			t.Errorf("心跳请求体解码失败: %v", err)
		}
		w.Header().Set(contract.HeaderContentType, contract.ContentTypeJSON)
		w.WriteHeader(responseStatus)
		_, _ = w.Write([]byte(responseBody))
	}))
	defer server.Close()

	client := NewCallbackClient(server.Client())
	callbackURL := server.URL + "/api/v1/callbacks/runs/" + testRunID

	// 传入原 callback_url 时应自动拼接 /heartbeat，并补齐 run_id。
	resp, err := client.ExtendLease(context.Background(), callbackURL, testProjectID, testCallbackToken, contract.HeartbeatRequest{
		Attempt:         2,
		ExtendSeconds:   60,
		ProgressMessage: "processed 50%",
	})
	if err != nil {
		t.Fatalf("ExtendLease() 返回错误: %v", err)
	}
	if gotCalls != 1 || gotPath != "/api/v1/callbacks/runs/"+testRunID+"/heartbeat" {
		t.Fatalf("心跳请求路径 = %s (calls=%d)", gotPath, gotCalls)
	}
	if gotHeaders.Get(contract.HeaderProjectID) != testProjectID ||
		gotHeaders.Get(contract.HeaderCallbackToken) != testCallbackToken ||
		gotHeaders.Get(contract.HeaderContentType) != contract.ContentTypeJSON {
		t.Fatalf("心跳请求头不符合契约: %+v", gotHeaders)
	}
	if gotReq.RunID != testRunID || gotReq.ProjectID != testProjectID || gotReq.Attempt != 2 ||
		gotReq.ExtendSeconds != 60 || gotReq.ProgressMessage != "processed 50%" {
		t.Fatalf("心跳请求体 = %+v", gotReq)
	}
	wantLease := time.Date(2026, 12, 26, 7, 0, 0, 0, time.UTC)
	if resp.Code != contract.ResponseCodeOK || resp.Result != "extended" || !resp.LeaseUntil.Equal(wantLease) {
		t.Fatalf("心跳响应 = %+v", resp)
	}

	// 直接传入 heartbeat URL 时不应重复拼接后缀。
	directURL := callbackURL + "/heartbeat"
	if _, directErr := client.ExtendLease(context.Background(), directURL, testProjectID, testCallbackToken, contract.HeartbeatRequest{
		RunID:   testRunID,
		Attempt: 2,
	}); directErr != nil {
		t.Fatalf("直接传入 heartbeat URL 失败: %v", directErr)
	}
	if gotPath != "/api/v1/callbacks/runs/"+testRunID+"/heartbeat" {
		t.Fatalf("直接传入 heartbeat URL 被重复拼接: %s", gotPath)
	}

	// 非 2xx 响应返回错误且不泄露回调令牌。
	responseStatus = http.StatusConflict
	responseBody = `{"code":"CONFLICT","message":"执行记录状态不允许该回调"}`
	_, err = client.ExtendLease(context.Background(), callbackURL, testProjectID, testCallbackToken, contract.HeartbeatRequest{
		RunID:   testRunID,
		Attempt: 2,
	})
	if err == nil {
		t.Fatal("409 心跳响应应返回错误")
	}
	if strings.Contains(err.Error(), testCallbackToken) {
		t.Fatalf("错误信息不应泄露回调令牌: %v", err)
	}
	if !strings.Contains(err.Error(), contract.ErrorCodeConflict) {
		t.Fatalf("错误信息应包含错误码 CONFLICT: %v", err)
	}
}

func TestCallbackClientExtendLeaseValidation(t *testing.T) {
	t.Parallel()
	client := NewCallbackClient(nil)
	valid := contract.HeartbeatRequest{RunID: testRunID, Attempt: 1}
	tests := []struct {
		name    string
		url     string
		project string
		token   string
		req     contract.HeartbeatRequest
	}{
		{name: "缺少 callback URL", url: "", project: testProjectID, token: testCallbackToken, req: valid},
		{name: "缺少 project id", url: "http://example.invalid/hb", project: "", token: testCallbackToken, req: valid},
		{name: "缺少 token", url: "http://example.invalid/hb", project: testProjectID, token: "", req: valid},
		{name: "缺少 run id", url: "http://example.invalid/hb", project: testProjectID, token: testCallbackToken,
			req: contract.HeartbeatRequest{Attempt: 1}},
		{name: "attempt 非正数", url: "http://example.invalid/hb", project: testProjectID, token: testCallbackToken,
			req: contract.HeartbeatRequest{RunID: testRunID}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if _, err := client.ExtendLease(context.Background(), tt.url, tt.project, tt.token, tt.req); err == nil {
				t.Fatalf("应返回参数校验错误")
			}
		})
	}
}

func TestWithTriggerContextPropagatesTraceIDToCallbackAndHeartbeat(t *testing.T) {
	t.Parallel()

	var (
		mu       sync.Mutex
		gotTrace []string
		gotPaths []string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotTrace = append(gotTrace, r.Header.Get(contract.HeaderTraceID))
		gotPaths = append(gotPaths, r.URL.Path)
		mu.Unlock()
		w.Header().Set(contract.HeaderContentType, contract.ContentTypeJSON)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"code":"OK","message":"heartbeat processed","lease_until":"2026-12-27T07:00:00Z","result":"extended"}`))
	}))
	defer server.Close()

	// 模拟触发请求验签后注入的 TriggerContext，并在主请求结束后由后台协程继续持有。
	triggerCtx := WithTriggerContext(context.Background(), TriggerContext{
		Request:       contract.TriggerRequest{RunID: testRunID, ProjectID: testProjectID, Attempt: 1},
		CallbackURL:   server.URL + "/api/v1/callbacks/runs/" + testRunID,
		CallbackToken: testCallbackToken,
		TraceID:       testTraceID,
	})

	client := NewCallbackClient(server.Client())

	// 回调：显式 traceID 留空时应回退读取 ctx 中的 TriggerContext.TraceID。
	if err := client.Report(triggerCtx, server.URL+"/api/v1/callbacks/runs/"+testRunID,
		testProjectID, testCallbackToken, "",
		contract.CallbackRequest{RunID: testRunID, Attempt: 1, Status: contract.CallbackStatusSucceeded}); err != nil {
		t.Fatalf("Report() 返回错误: %v", err)
	}
	// 心跳：未传 req.TraceID 时应回退读取 ctx 中的 TriggerContext.TraceID。
	if _, err := client.ExtendLease(triggerCtx, server.URL+"/api/v1/callbacks/runs/"+testRunID,
		testProjectID, testCallbackToken, contract.HeartbeatRequest{Attempt: 1}); err != nil {
		t.Fatalf("ExtendLease() 返回错误: %v", err)
	}
	// 心跳：显式 req.TraceID 优先于 ctx 中的 TraceID。
	if _, err := client.ExtendLease(context.Background(), server.URL+"/api/v1/callbacks/runs/"+testRunID,
		testProjectID, testCallbackToken, contract.HeartbeatRequest{Attempt: 1, TraceID: "trace-explicit"}); err != nil {
		t.Fatalf("ExtendLease() 返回错误: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	wantTraces := []string{testTraceID, testTraceID, "trace-explicit"}
	if len(gotTrace) != len(wantTraces) {
		t.Fatalf("回调/心跳请求次数 = %d，期望 %d", len(gotTrace), len(wantTraces))
	}
	for i := range wantTraces {
		if gotTrace[i] != wantTraces[i] {
			t.Fatalf("第 %d 次请求 X-Trace-ID = %q，期望 %q", i, gotTrace[i], wantTraces[i])
		}
	}
	if len(gotPaths) != 3 || gotPaths[1] != "/api/v1/callbacks/runs/"+testRunID+"/heartbeat" {
		t.Fatalf("请求路径异常: %v", gotPaths)
	}
}
