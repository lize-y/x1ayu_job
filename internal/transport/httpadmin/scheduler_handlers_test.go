package httpadmin

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lize-y/x1ayu_job/internal/domain/audit"
	"github.com/lize-y/x1ayu_job/internal/domain/auth"
	"github.com/lize-y/x1ayu_job/internal/domain/perm"
	"github.com/lize-y/x1ayu_job/internal/domain/scheduler"
	"github.com/lize-y/x1ayu_job/internal/platform/observability"
)

type fakeAuditAPI struct {
	mu      sync.Mutex
	entries []audit.Entry
	err     error
}

func (f *fakeAuditAPI) Record(_ context.Context, entry audit.Entry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.entries = append(f.entries, entry)
	return nil
}

func (f *fakeAuditAPI) snapshot() []audit.Entry {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]audit.Entry(nil), f.entries...)
}

type fakeSchedulerAPI struct {
	mu sync.Mutex

	endpoints        []scheduler.ProjectEndpoint
	listEndpointsErr error

	createEndpointCalls int
	createEndpointInput scheduler.CreateEndpointParams
	createEndpointRes   scheduler.ProjectEndpoint
	createEndpointErr   error

	toggleEndpointCalls     int
	toggleEndpointProjectID string
	toggleEndpointRes       scheduler.ProjectEndpoint
	toggleEndpointErr       error

	rotateEndpointCalls     int
	rotateEndpointProjectID string
	rotateEndpointNewKeyID  string
	rotateEndpointNewSecret string
	rotateEndpointRes       scheduler.ProjectEndpoint
	rotateEndpointErr       error

	clearSecondaryCalls     int
	clearSecondaryProjectID string
	clearSecondaryRes       scheduler.ProjectEndpoint
	clearSecondaryErr       error

	jobs           []scheduler.JobDefinition
	listJobsErr    error
	createJobCalls int
	createJobInput scheduler.CreateJobDefinitionParams
	createJobRes   scheduler.JobDefinition
	createJobErr   error

	updateJobCalls     int
	updateJobInput     scheduler.UpdateJobDefinitionParams
	updateJobProjectID string
	updateJobKey       string
	updateJobRes       scheduler.JobDefinition
	updateJobErr       error

	toggleJobCalls     int
	toggleJobProjectID string
	toggleJobKey       string
	toggleJobRes       scheduler.JobDefinition
	toggleJobErr       error

	runs          []scheduler.JobRun
	listRunsErr   error
	lastRunFilter scheduler.JobRunFilter

	getRunCalls int
	getRunID    string
	getRunRes   scheduler.JobRun
	getRunErr   error

	listAttemptsCalls int
	listAttemptsRunID string
	attempts          []scheduler.AttemptRecord
	attemptsErr       error

	createManualRunCalls int
	createManualRunInput scheduler.CreateManualRunParams
	createManualRunRes   scheduler.JobRun
	createManualRunErr   error

	applyCallbackCalls int
	applyCallbackInput scheduler.CallbackParams
	applyCallbackRes   scheduler.CallbackResult
	applyCallbackErr   error

	extendLeaseCalls int
	extendLeaseInput scheduler.ExtendLeaseParams
	extendLeaseRes   scheduler.ExtendLeaseResult
	extendLeaseErr   error

	replayDeadRunCalls int
	replayDeadRunID    string
	replayDeadRunRes   scheduler.JobRun
	replayDeadRunErr   error

	replayDeadRunsBatchCalls int
	replayDeadRunsBatchInput []string
	replayDeadRunsBatchRes   scheduler.BatchReplayResult
	replayDeadRunsBatchErr   error
}

func (f *fakeSchedulerAPI) ApplyCallback(_ context.Context, p scheduler.CallbackParams) (scheduler.CallbackResult, error) {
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

func (f *fakeSchedulerAPI) ExtendAcceptedLease(_ context.Context, p scheduler.ExtendLeaseParams) (scheduler.ExtendLeaseResult, error) {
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

func (f *fakeSchedulerAPI) CreateEndpoint(_ context.Context, p scheduler.CreateEndpointParams) (scheduler.ProjectEndpoint, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createEndpointCalls++
	f.createEndpointInput = p
	return f.createEndpointRes, f.createEndpointErr
}

func (f *fakeSchedulerAPI) ListEndpoints(_ context.Context) ([]scheduler.ProjectEndpoint, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listEndpointsErr != nil {
		return nil, f.listEndpointsErr
	}
	return append([]scheduler.ProjectEndpoint(nil), f.endpoints...), nil
}

func (f *fakeSchedulerAPI) ToggleEndpointStatus(_ context.Context, projectID string) (scheduler.ProjectEndpoint, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.toggleEndpointCalls++
	f.toggleEndpointProjectID = projectID
	return f.toggleEndpointRes, f.toggleEndpointErr
}

func (f *fakeSchedulerAPI) RotateEndpointKey(_ context.Context, projectID, newKeyID, newSecret string) (scheduler.ProjectEndpoint, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rotateEndpointCalls++
	f.rotateEndpointProjectID = projectID
	f.rotateEndpointNewKeyID = newKeyID
	f.rotateEndpointNewSecret = newSecret
	return f.rotateEndpointRes, f.rotateEndpointErr
}

func (f *fakeSchedulerAPI) ClearEndpointSecondaryKey(_ context.Context, projectID string) (scheduler.ProjectEndpoint, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.clearSecondaryCalls++
	f.clearSecondaryProjectID = projectID
	return f.clearSecondaryRes, f.clearSecondaryErr
}

func (f *fakeSchedulerAPI) CreateJobDefinition(_ context.Context, p scheduler.CreateJobDefinitionParams) (scheduler.JobDefinition, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createJobCalls++
	f.createJobInput = p
	return f.createJobRes, f.createJobErr
}

func (f *fakeSchedulerAPI) UpdateJobDefinition(_ context.Context, p scheduler.UpdateJobDefinitionParams) (scheduler.JobDefinition, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updateJobCalls++
	f.updateJobInput = p
	f.updateJobProjectID = p.ProjectID
	f.updateJobKey = p.JobKey
	return f.updateJobRes, f.updateJobErr
}

func (f *fakeSchedulerAPI) ListJobDefinitions(_ context.Context) ([]scheduler.JobDefinition, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listJobsErr != nil {
		return nil, f.listJobsErr
	}
	return append([]scheduler.JobDefinition(nil), f.jobs...), nil
}

func (f *fakeSchedulerAPI) ToggleJobDefinitionStatus(_ context.Context, projectID, jobKey string) (scheduler.JobDefinition, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.toggleJobCalls++
	f.toggleJobProjectID = projectID
	f.toggleJobKey = jobKey
	return f.toggleJobRes, f.toggleJobErr
}

func (f *fakeSchedulerAPI) CreateManualRun(_ context.Context, p scheduler.CreateManualRunParams) (scheduler.JobRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createManualRunCalls++
	f.createManualRunInput = p
	if f.createManualRunErr != nil {
		return scheduler.JobRun{}, f.createManualRunErr
	}
	if f.createManualRunRes.RunID != "" {
		return f.createManualRunRes, nil
	}
	return scheduler.JobRun{
		RunID:     "run-manual-auto",
		ProjectID: p.ProjectID,
		JobKey:    p.JobKey,
		Status:    scheduler.RunStatusPending,
	}, nil
}

func (f *fakeSchedulerAPI) ListJobRuns(_ context.Context, filter scheduler.JobRunFilter) ([]scheduler.JobRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastRunFilter = filter
	if f.listRunsErr != nil {
		return nil, f.listRunsErr
	}
	return append([]scheduler.JobRun(nil), f.runs...), nil
}

func (f *fakeSchedulerAPI) GetJobRunByRunID(_ context.Context, runID string) (scheduler.JobRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getRunCalls++
	f.getRunID = runID
	return f.getRunRes, f.getRunErr
}

func (f *fakeSchedulerAPI) ListAttemptsByRunID(_ context.Context, runID string) ([]scheduler.AttemptRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listAttemptsCalls++
	f.listAttemptsRunID = runID
	if f.attemptsErr != nil {
		return nil, f.attemptsErr
	}
	return append([]scheduler.AttemptRecord(nil), f.attempts...), nil
}

func (f *fakeSchedulerAPI) ReplayDeadRun(_ context.Context, runID string) (scheduler.JobRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.replayDeadRunCalls++
	f.replayDeadRunID = runID
	if f.replayDeadRunErr != nil {
		return scheduler.JobRun{}, f.replayDeadRunErr
	}
	if f.replayDeadRunRes.RunID != "" {
		return f.replayDeadRunRes, nil
	}
	return scheduler.JobRun{
		RunID:       "run-replay-auto",
		ParentRunID: &runID,
		Status:      scheduler.RunStatusPending,
		IsReplay:    true,
	}, nil
}

func (f *fakeSchedulerAPI) ReplayDeadRunsBatch(_ context.Context, runIDs []string) (scheduler.BatchReplayResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.replayDeadRunsBatchCalls++
	f.replayDeadRunsBatchInput = append([]string(nil), runIDs...)
	if f.replayDeadRunsBatchErr != nil {
		return scheduler.BatchReplayResult{}, f.replayDeadRunsBatchErr
	}
	return f.replayDeadRunsBatchRes, nil
}

func writerCalls(f *fakeSchedulerAPI) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.createEndpointCalls + f.toggleEndpointCalls + f.rotateEndpointCalls +
		f.clearSecondaryCalls + f.createJobCalls + f.toggleJobCalls +
		f.createManualRunCalls + f.replayDeadRunCalls + f.replayDeadRunsBatchCalls
}

func newSchedulerTestRouter(t *testing.T, authSvc *fakeAuthAPI, schedulerSvc *fakeSchedulerAPI) (http.Handler, *fakeAuditAPI) {
	t.Helper()
	renderer, err := NewRenderer()
	if err != nil {
		t.Fatalf("NewRenderer 返回错误: %v", err)
	}
	auditSvc := &fakeAuditAPI{}
	router := NewHandler(authSvc, &fakeUserAPI{}, &fakeRoleAPI{}, &fakeMenuAPI{}, schedulerSvc, auditSvc, renderer).Routes()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	return observability.TraceWithLogger(logger, router), auditSvc
}

func schedulerSessionAuth(perms map[string]bool) *fakeAuthAPI {
	return &fakeAuthAPI{
		session: testSession(),
		allowed: true,
		perms:   perms,
	}
}

func TestSchedulerRoutesPermissionDenied(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		method   string
		path     string
		wantPerm string
	}{
		{name: "接入点列表", method: http.MethodGet, path: "/api/v1/endpoints", wantPerm: perm.EndpointRead},
		{name: "接入点创建", method: http.MethodPost, path: "/endpoints", wantPerm: perm.EndpointWrite},
		{name: "接入点切换", method: http.MethodPost, path: "/endpoints/order-center/toggle", wantPerm: perm.EndpointWrite},
		{name: "轮换接入点密钥", method: http.MethodPost, path: "/endpoints/order-center/rotate-key", wantPerm: perm.EndpointWrite},
		{name: "清理接入点备密钥", method: http.MethodPost, path: "/endpoints/order-center/clear-secondary-key", wantPerm: perm.EndpointWrite},
		{name: "API 轮换接入点密钥", method: http.MethodPost, path: "/api/v1/endpoints/order-center/rotate-key", wantPerm: perm.EndpointWrite},
		{name: "API 清理接入点备密钥", method: http.MethodPost, path: "/api/v1/endpoints/order-center/clear-secondary-key", wantPerm: perm.EndpointWrite},
		{name: "任务列表", method: http.MethodGet, path: "/api/v1/jobs", wantPerm: perm.JobRead},
		{name: "任务创建", method: http.MethodPost, path: "/jobs", wantPerm: perm.JobWrite},
		{name: "任务切换", method: http.MethodPost, path: "/jobs/order-center/close-order/toggle", wantPerm: perm.JobWrite},
		{name: "任务触发", method: http.MethodPost, path: "/jobs/order-center/close-order/trigger", wantPerm: perm.JobTrigger},
		{name: "执行记录列表", method: http.MethodGet, path: "/api/v1/runs", wantPerm: perm.RunRead},
		{name: "执行记录明细", method: http.MethodGet, path: "/api/v1/runs/run-1", wantPerm: perm.RunRead},
		{name: "单条死信重放", method: http.MethodPost, path: "/runs/run-1/replay", wantPerm: perm.RunReplay},
		{name: "API 单条死信重放", method: http.MethodPost, path: "/api/v1/runs/run-1/replay", wantPerm: perm.RunReplay},
		{name: "批量死信重放", method: http.MethodPost, path: "/runs/replay-batch", wantPerm: perm.RunReplay},
		{name: "API 批量死信重放", method: http.MethodPost, path: "/api/v1/runs/replay-batch", wantPerm: perm.RunReplay},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			authSvc := &fakeAuthAPI{session: testSession(), allowed: false}
			schedulerSvc := &fakeSchedulerAPI{}
			router, auditSvc := newSchedulerTestRouter(t, authSvc, schedulerSvc)

			req := httptest.NewRequestWithContext(context.Background(), tc.method, tc.path, http.NoBody)
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			req.Header.Set(auth.HeaderCSRF, "csrf-ok")
			if strings.HasPrefix(tc.path, "/api/") {
				req.Header.Set("Accept", "application/json")
			}
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			if rec.Code != http.StatusForbidden {
				t.Fatalf("状态码 = %d，期望 403，响应体=%s", rec.Code, rec.Body.String())
			}
			if authSvc.gotPermCode != tc.wantPerm {
				t.Fatalf("校验权限码 = %q，期望 %q", authSvc.gotPermCode, tc.wantPerm)
			}
			if !strings.Contains(rec.Body.String(), tc.wantPerm) {
				t.Fatalf("403 响应体缺少权限码 %q: %s", tc.wantPerm, rec.Body.String())
			}
			if writerCalls(schedulerSvc) != 0 {
				t.Fatalf("无权限时不应调用调度写方法，调用次数=%d", writerCalls(schedulerSvc))
			}
			if len(auditSvc.snapshot()) != 0 {
				t.Fatal("无权限时不应写入审计日志")
			}
		})
	}
}

func TestSchedulerWriteRoutesRequireCSRF(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		path        string
		contentType string
		body        string
	}{
		{name: "创建接入点", path: "/endpoints", contentType: "application/x-www-form-urlencoded", body: "project_id=p1&name=n&base_url=http://x&active_key_id=k&active_secret=s"},
		{name: "切换接入点", path: "/endpoints/p1/toggle", contentType: "application/x-www-form-urlencoded", body: ""},
		{name: "轮换接入点密钥", path: "/endpoints/p1/rotate-key", contentType: "application/x-www-form-urlencoded", body: "new_key_id=k2&new_secret=s2"},
		{name: "清理接入点备密钥", path: "/endpoints/p1/clear-secondary-key", contentType: "application/x-www-form-urlencoded", body: ""},
		{name: "创建任务", path: "/jobs", contentType: "application/x-www-form-urlencoded", body: "project_id=p1&job_key=j1&name=n&target_path=/run"},
		{name: "切换任务", path: "/jobs/p1/j1/toggle", contentType: "application/x-www-form-urlencoded", body: ""},
		{name: "触发任务", path: "/jobs/p1/j1/trigger", contentType: "application/x-www-form-urlencoded", body: ""},
		{name: "单条死信重放", path: "/runs/run-1/replay", contentType: "application/x-www-form-urlencoded", body: ""},
		{name: "批量死信重放", path: "/runs/replay-batch", contentType: "application/x-www-form-urlencoded", body: "run_id=run-1"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			authSvc := schedulerSessionAuth(map[string]bool{
				perm.EndpointRead: true, perm.EndpointWrite: true,
				perm.JobRead: true, perm.JobWrite: true, perm.JobTrigger: true,
				perm.RunRead: true, perm.RunReplay: true,
			})
			schedulerSvc := &fakeSchedulerAPI{}
			router, auditSvc := newSchedulerTestRouter(t, authSvc, schedulerSvc)

			req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, tc.path, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", tc.contentType)
			req.Header.Set("HX-Request", "true")
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			if rec.Code != http.StatusForbidden {
				t.Fatalf("状态码 = %d，期望 403，响应体=%s", rec.Code, rec.Body.String())
			}
			if !strings.Contains(rec.Body.String(), "CSRF 校验失败") {
				t.Fatalf("响应体缺少 CSRF 提示: %s", rec.Body.String())
			}
			if writerCalls(schedulerSvc) != 0 {
				t.Fatalf("CSRF 校验失败时不应调用调度写方法")
			}
			if len(auditSvc.snapshot()) != 0 {
				t.Fatal("CSRF 校验失败时不应写入审计日志")
			}
		})
	}
}

func TestEndpointsHandlersMaskSecretsAndRenderFragments(t *testing.T) {
	t.Parallel()

	const (
		activeSecret    = "req-active-secret-777"
		secondarySecret = "req-secondary-secret-888"
	)

	t.Run("JSON 列表脱敏且不泄露密钥", func(t *testing.T) {
		t.Parallel()

		schedulerSvc := &fakeSchedulerAPI{
			endpoints: []scheduler.ProjectEndpoint{{
				ID:              1,
				ProjectID:       "order-center",
				Name:            "订单中心",
				BaseURL:         "http://gateway.local",
				ActiveKeyID:     "k_active",
				ActiveSecret:    activeSecret,
				SecondaryKeyID:  "k_secondary",
				SecondarySecret: secondarySecret,
				HTTPTimeoutMS:   5000,
				Status:          scheduler.EndpointStatusActive,
			}},
		}
		authSvc := schedulerSessionAuth(map[string]bool{perm.EndpointRead: true})
		router, _ := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v1/endpoints", http.NoBody)
		req.Header.Set("Accept", "application/json")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		for _, want := range []string{"order-center", "k_active", "k_secondary", `"active_credential_configured":true`, `"secondary_credential_configured":true`} {
			if !strings.Contains(body, want) {
				t.Fatalf("JSON 响应缺少 %q: %s", want, body)
			}
		}
		for _, secret := range []string{activeSecret, secondarySecret, `"active_secret":`, `"secondary_secret":`, "active_secret", "secondary_secret"} {
			if strings.Contains(body, secret) {
				t.Fatalf("JSON 响应泄露密钥或明文字段 %q: %s", secret, body)
			}
		}
	})

	t.Run("HX 列表渲染局部片段并按权限隐藏写按钮", func(t *testing.T) {
		t.Parallel()

		schedulerSvc := &fakeSchedulerAPI{
			endpoints: []scheduler.ProjectEndpoint{{
				ID:            1,
				ProjectID:     "order-center",
				Name:          "订单中心",
				BaseURL:       "http://gateway.local",
				ActiveKeyID:   "k_active",
				ActiveSecret:  activeSecret,
				HTTPTimeoutMS: 5000,
				Status:        scheduler.EndpointStatusActive,
			}},
		}
		authSvc := schedulerSessionAuth(map[string]bool{perm.EndpointRead: true})
		router, _ := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/endpoints", http.NoBody)
		req.Header.Set("HX-Request", "true")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200", rec.Code)
		}
		if !strings.Contains(rec.Header().Get("Content-Type"), "text/html") {
			t.Fatalf("Content-Type = %q，期望 text/html", rec.Header().Get("Content-Type"))
		}
		body := rec.Body.String()
		if strings.Contains(body, "<!doctype html>") {
			t.Fatal("HX 请求应返回局部片段")
		}
		for _, want := range []string{`id="endpoints-table"`, "order-center", "k_active", "已配置（脱敏）"} {
			if !strings.Contains(body, want) {
				t.Fatalf("HX 片段缺少 %q: %s", want, body)
			}
		}
		if strings.Contains(body, activeSecret) {
			t.Fatalf("页面泄露主密钥明文: %s", body)
		}
		if strings.Contains(body, "注册接入点") || strings.Contains(body, "停用") {
			t.Fatal("无 endpoint:write 权限时不应渲染创建与切换按钮")
		}
	})

	t.Run("创建接入点响应与审计不泄露密钥", func(t *testing.T) {
		t.Parallel()

		schedulerSvc := &fakeSchedulerAPI{
			createEndpointRes: scheduler.ProjectEndpoint{
				ID:              2,
				ProjectID:       "pay-center",
				Name:            "支付中心",
				BaseURL:         "http://pay.local",
				ActiveKeyID:     "k_pay",
				ActiveSecret:    activeSecret,
				SecondaryKeyID:  "k_pay_sec",
				SecondarySecret: secondarySecret,
				HTTPTimeoutMS:   3000,
				Status:          scheduler.EndpointStatusActive,
			},
		}
		authSvc := schedulerSessionAuth(map[string]bool{perm.EndpointRead: true, perm.EndpointWrite: true})
		router, auditSvc := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		payload, err := json.Marshal(map[string]any{
			"project_id":       "pay-center",
			"name":             "支付中心",
			"base_url":         "http://pay.local",
			"active_key_id":    "k_pay",
			"active_secret":    activeSecret,
			"secondary_key_id": "k_pay_sec",
			"secondary_secret": secondarySecret,
			"http_timeout_ms":  3000,
		})
		if err != nil {
			t.Fatalf("序列化请求失败: %v", err)
		}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/endpoints", strings.NewReader(string(payload)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(auth.HeaderCSRF, "csrf-ok")
		req.Header.Set(observability.HeaderTraceID, "trace-endpoint-create")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusCreated {
			t.Fatalf("状态码 = %d，期望 201，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		for _, secret := range []string{activeSecret, secondarySecret} {
			if strings.Contains(body, secret) {
				t.Fatalf("创建响应泄露密钥 %q: %s", secret, body)
			}
		}
		if schedulerSvc.createEndpointCalls != 1 || schedulerSvc.createEndpointInput.ActiveSecret != activeSecret ||
			schedulerSvc.createEndpointInput.SecondarySecret != secondarySecret {
			t.Fatalf("创建接入点入参异常: calls=%d input=%+v", schedulerSvc.createEndpointCalls, schedulerSvc.createEndpointInput)
		}
		entries := auditSvc.snapshot()
		if len(entries) != 1 || entries[0].Action != "endpoint.create" || entries[0].TargetID != "pay-center" {
			t.Fatalf("审计记录异常: %+v", entries)
		}
		if entries[0].TraceID != "trace-endpoint-create" {
			t.Fatalf("审计 TraceID = %q，期望 trace-endpoint-create", entries[0].TraceID)
		}
		detailJSON, marshalErr := json.Marshal(entries[0].Detail)
		if marshalErr != nil {
			t.Fatalf("序列化审计详情失败: %v", marshalErr)
		}
		for _, secret := range []string{activeSecret, secondarySecret} {
			if strings.Contains(string(detailJSON), secret) {
				t.Fatalf("审计详情泄露密钥 %q: %s", secret, detailJSON)
			}
		}
	})

	t.Run("HX 切换接入点状态写入审计", func(t *testing.T) {
		t.Parallel()

		schedulerSvc := &fakeSchedulerAPI{
			toggleEndpointRes: scheduler.ProjectEndpoint{
				ID:            1,
				ProjectID:     "order-center",
				Name:          "订单中心",
				BaseURL:       "http://gateway.local",
				ActiveKeyID:   "k_active",
				HTTPTimeoutMS: 5000,
				Status:        scheduler.EndpointStatusDisabled,
			},
		}
		authSvc := schedulerSessionAuth(map[string]bool{perm.EndpointRead: true, perm.EndpointWrite: true})
		router, auditSvc := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/endpoints/order-center/toggle", http.NoBody)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("HX-Request", "true")
		req.Header.Set(auth.HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		if strings.Contains(body, "<!doctype html>") || !strings.Contains(body, `id="endpoints-table"`) || !strings.Contains(body, "DISABLED") {
			t.Fatalf("HX 切换响应片段异常: %s", body)
		}
		if schedulerSvc.toggleEndpointCalls != 1 || schedulerSvc.toggleEndpointProjectID != "order-center" {
			t.Fatalf("切换接入点入参异常: calls=%d project=%q", schedulerSvc.toggleEndpointCalls, schedulerSvc.toggleEndpointProjectID)
		}
		entries := auditSvc.snapshot()
		if len(entries) != 1 || entries[0].Action != "endpoint.toggle" || entries[0].Detail["status"] != "DISABLED" {
			t.Fatalf("审计记录异常: %+v", entries)
		}
	})
}

func TestJobsHandlersCreateToggleTriggerAndAudit(t *testing.T) {
	t.Parallel()

	t.Run("HX 列表返回 jobs_table 片段", func(t *testing.T) {
		t.Parallel()

		schedulerSvc := &fakeSchedulerAPI{
			jobs: []scheduler.JobDefinition{{
				ID:                  1,
				ProjectID:           "order-center",
				JobKey:              "close-order",
				Name:                "关闭超时订单",
				TargetPath:          "/jobs/close-order",
				HTTPMethod:          scheduler.HTTPMethodPost,
				ScheduleType:        scheduler.ScheduleTypeCron,
				CronExpr:            "*/5 * * * *",
				Timezone:            "UTC",
				MaxRetries:          3,
				DispatchLeaseTTLSec: 60,
				AcceptedLeaseTTLSec: 300,
				Status:              scheduler.JobStatusEnabled,
			}},
		}
		authSvc := schedulerSessionAuth(map[string]bool{perm.JobRead: true})
		router, _ := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/jobs", http.NoBody)
		req.Header.Set("HX-Request", "true")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200", rec.Code)
		}
		body := rec.Body.String()
		if strings.Contains(body, "<!doctype html>") {
			t.Fatal("HX 请求应返回局部片段")
		}
		for _, want := range []string{`id="jobs-table"`, "close-order", "*/5 * * * *", "POST /jobs/close-order", "ENABLED"} {
			if !strings.Contains(body, want) {
				t.Fatalf("jobs_table 缺少 %q: %s", want, body)
			}
		}
		if strings.Contains(body, "创建任务定义") {
			t.Fatal("无 job:write 权限时不应渲染创建表单")
		}
	})

	t.Run("API 创建任务定义写入审计", func(t *testing.T) {
		t.Parallel()

		schedulerSvc := &fakeSchedulerAPI{
			createJobRes: scheduler.JobDefinition{
				ID:                  3,
				ProjectID:           "order-center",
				JobKey:              "close-order",
				Name:                "关闭超时订单",
				TargetPath:          "/jobs/close-order",
				HTTPMethod:          scheduler.HTTPMethodPost,
				ScheduleType:        scheduler.ScheduleTypeManual,
				MaxRetries:          2,
				DispatchLeaseTTLSec: 60,
				AcceptedLeaseTTLSec: 300,
				Status:              scheduler.JobStatusEnabled,
			},
		}
		authSvc := schedulerSessionAuth(map[string]bool{perm.JobRead: true, perm.JobWrite: true})
		router, auditSvc := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		requestBody := `{"project_id":"order-center","job_key":"close-order","name":"关闭超时订单","target_path":"/jobs/close-order","http_method":"POST","schedule_type":"MANUAL","payload":{"batch_size":10},"max_retries":2}`
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/jobs", strings.NewReader(requestBody))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(auth.HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusCreated {
			t.Fatalf("状态码 = %d，期望 201，响应体=%s", rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "close-order") {
			t.Fatalf("响应体缺少任务键: %s", rec.Body.String())
		}
		if schedulerSvc.createJobCalls != 1 {
			t.Fatalf("CreateJobDefinition 调用次数 = %d，期望 1", schedulerSvc.createJobCalls)
		}
		input := schedulerSvc.createJobInput
		if input.ProjectID != "order-center" || input.JobKey != "close-order" || input.MaxRetries != 2 ||
			string(input.Payload) != `{"batch_size":10}` {
			t.Fatalf("创建任务入参异常: %+v", input)
		}
		entries := auditSvc.snapshot()
		if len(entries) != 1 || entries[0].Action != "job.create" || entries[0].TargetID != "3" {
			t.Fatalf("审计记录异常: %+v", entries)
		}
		if entries[0].Detail["job_key"] != "close-order" {
			t.Fatalf("审计详情缺少任务键: %+v", entries[0].Detail)
		}
	})

	t.Run("HX 切换任务状态写入审计", func(t *testing.T) {
		t.Parallel()

		schedulerSvc := &fakeSchedulerAPI{
			toggleJobRes: scheduler.JobDefinition{
				ID:         3,
				ProjectID:  "order-center",
				JobKey:     "close-order",
				Name:       "关闭超时订单",
				Status:     scheduler.JobStatusDisabled,
				TargetPath: "/jobs/close-order",
			},
		}
		authSvc := schedulerSessionAuth(map[string]bool{perm.JobRead: true, perm.JobWrite: true})
		router, auditSvc := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/jobs/order-center/close-order/toggle", http.NoBody)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("HX-Request", "true")
		req.Header.Set(auth.HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		if strings.Contains(rec.Body.String(), "<!doctype html>") || !strings.Contains(rec.Body.String(), `id="jobs-table"`) {
			t.Fatalf("HX 切换响应异常: %s", rec.Body.String())
		}
		if schedulerSvc.toggleJobCalls != 1 || schedulerSvc.toggleJobProjectID != "order-center" || schedulerSvc.toggleJobKey != "close-order" {
			t.Fatalf("切换任务入参异常: calls=%d project=%q key=%q",
				schedulerSvc.toggleJobCalls, schedulerSvc.toggleJobProjectID, schedulerSvc.toggleJobKey)
		}
		entries := auditSvc.snapshot()
		if len(entries) != 1 || entries[0].Action != "job.toggle" || entries[0].Detail["status"] != scheduler.JobStatusDisabled {
			t.Fatalf("审计记录异常: %+v", entries)
		}
	})

	t.Run("HX 手动触发返回含 run_id 提示片段并写入审计", func(t *testing.T) {
		t.Parallel()

		schedulerSvc := &fakeSchedulerAPI{
			createManualRunRes: scheduler.JobRun{
				ID:        9,
				RunID:     "run-manual-9",
				ProjectID: "order-center",
				JobKey:    "close-order",
				Status:    scheduler.RunStatusPending,
			},
		}
		authSvc := schedulerSessionAuth(map[string]bool{perm.JobRead: true, perm.JobTrigger: true})
		router, auditSvc := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		form := url.Values{
			"_csrf":           {"csrf-ok"},
			"idempotency_key": {"manual-test-1"},
			"payload":         {`{"source":"admin"}`},
		}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/jobs/order-center/close-order/trigger", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("HX-Request", "true")
		req.Header.Set(observability.HeaderTraceID, "trace-trigger-1")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		if strings.Contains(body, "<!doctype html>") {
			t.Fatal("HX 触发应返回提示片段")
		}
		for _, want := range []string{`id="job-trigger-result"`, "手动触发成功", "run-manual-9"} {
			if !strings.Contains(body, want) {
				t.Fatalf("触发提示片段缺少 %q: %s", want, body)
			}
		}
		if schedulerSvc.createManualRunCalls != 1 {
			t.Fatalf("CreateManualRun 调用次数 = %d，期望 1", schedulerSvc.createManualRunCalls)
		}
		input := schedulerSvc.createManualRunInput
		if input.ProjectID != "order-center" || input.JobKey != "close-order" ||
			input.IdempotencyKey != "manual-test-1" || string(input.Payload) != `{"source":"admin"}` ||
			input.TraceID != "trace-trigger-1" {
			t.Fatalf("手动触发入参异常: %+v", input)
		}
		entries := auditSvc.snapshot()
		if len(entries) != 1 || entries[0].Action != "job.trigger" || entries[0].TargetType != "job_run" || entries[0].TargetID != "run-manual-9" {
			t.Fatalf("审计记录异常: %+v", entries)
		}
		if entries[0].Detail["run_id"] != "run-manual-9" || entries[0].TraceID != "trace-trigger-1" {
			t.Fatalf("触发审计详情异常: %+v", entries[0])
		}
	})
}

func TestRunsHandlersListFilterFragmentAndDetail(t *testing.T) {
	t.Parallel()

	dispatchedAt := time.Date(2026, 12, 26, 6, 30, 0, 0, time.UTC)
	callbackAt := dispatchedAt.Add(2 * time.Second)
	lastStatus := 202
	run := scheduler.JobRun{
		ID:             7,
		RunID:          "run-detail-1",
		ProjectID:      "order-center",
		JobKey:         "close-order",
		IdempotencyKey: "order-center:close-order:manual:1",
		Status:         scheduler.RunStatusAccepted,
		Attempt:        1,
		MaxRetries:     3,
		ScheduledAt:    dispatchedAt,
		NextRunAt:      dispatchedAt,
		TraceID:        "trace-run-1",
		LastHTTPStatus: &lastStatus,
		CreatedAt:      dispatchedAt,
		UpdatedAt:      dispatchedAt,
	}
	attempts := []scheduler.AttemptRecord{{
		RunID:           "run-detail-1",
		Attempt:         1,
		Outcome:         scheduler.AttemptOutcomeAccepted202,
		HTTPStatus:      202,
		DurationMS:      35,
		ResponseSummary: `{"code":"OK","message":"accepted"}`,
		ErrorMessage:    "",
		DispatchedAt:    dispatchedAt,
		CallbackAt:      &callbackAt,
	}}

	t.Run("HX 列表筛选返回 runs_table 片段", func(t *testing.T) {
		t.Parallel()

		schedulerSvc := &fakeSchedulerAPI{runs: []scheduler.JobRun{run}}
		authSvc := schedulerSessionAuth(map[string]bool{perm.RunRead: true})
		router, _ := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/runs?project_id=order-center&status=ACCEPTED", http.NoBody)
		req.Header.Set("HX-Request", "true")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200", rec.Code)
		}
		body := rec.Body.String()
		if strings.Contains(body, "<!doctype html>") {
			t.Fatal("HX 请求应返回 runs_table 片段")
		}
		for _, want := range []string{`id="runs-table"`, "run-detail-1", "order-center", "close-order", "ACCEPTED"} {
			if !strings.Contains(body, want) {
				t.Fatalf("runs_table 缺少 %q: %s", want, body)
			}
		}
		if schedulerSvc.lastRunFilter.ProjectID != "order-center" || schedulerSvc.lastRunFilter.Status != "ACCEPTED" {
			t.Fatalf("列表筛选参数异常: %+v", schedulerSvc.lastRunFilter)
		}
	})

	t.Run("API 执行记录明细返回汇总与投递流水", func(t *testing.T) {
		t.Parallel()

		schedulerSvc := &fakeSchedulerAPI{getRunRes: run, attempts: attempts}
		authSvc := schedulerSessionAuth(map[string]bool{perm.RunRead: true})
		router, _ := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v1/runs/run-detail-1", http.NoBody)
		req.Header.Set("Accept", "application/json")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		for _, want := range []string{
			"run-detail-1", "order-center", "close-order", "ACCEPTED",
			`"attempts"`, "ACCEPTED_202", `"http_status":202`, `"duration_ms":35`,
			`"response_summary"`, `"error_message"`, "callback_at",
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("明细 JSON 缺少 %q: %s", want, body)
			}
		}
		if schedulerSvc.getRunID != "run-detail-1" || schedulerSvc.listAttemptsRunID != "run-detail-1" {
			t.Fatalf("明细查询参数异常: get=%q attempts=%q", schedulerSvc.getRunID, schedulerSvc.listAttemptsRunID)
		}
	})

	t.Run("HTML 执行记录明细展示投递流水", func(t *testing.T) {
		t.Parallel()

		schedulerSvc := &fakeSchedulerAPI{getRunRes: run, attempts: attempts}
		authSvc := schedulerSessionAuth(map[string]bool{perm.RunRead: true})
		router, _ := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/runs/run-detail-1", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		for _, want := range []string{
			"<!doctype html>", "执行记录明细", "run-detail-1", "ACCEPTED_202",
			"202", "35", "&#34;message&#34;:&#34;accepted&#34;", "投递明细", "回调时间",
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("明细页面缺少 %q: %s", want, body)
			}
		}
	})

	t.Run("不存在的执行记录返回 404", func(t *testing.T) {
		t.Parallel()

		schedulerSvc := &fakeSchedulerAPI{getRunErr: scheduler.ErrNotFound}
		authSvc := schedulerSessionAuth(map[string]bool{perm.RunRead: true})
		router, _ := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v1/runs/missing-run", http.NoBody)
		req.Header.Set("Accept", "application/json")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusNotFound {
			t.Fatalf("状态码 = %d，期望 404，响应体=%s", rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "RUN_OPERATION_FAILED") {
			t.Fatalf("404 响应体异常: %s", rec.Body.String())
		}
	})
}

func TestEndpointKeyRotationAndClearHandlers(t *testing.T) {
	t.Parallel()

	const (
		oldSecret = "rotate-old-secret-111"
		newSecret = "rotate-new-secret-222"
	)
	rotated := scheduler.ProjectEndpoint{
		ID:              1,
		ProjectID:       "order-center",
		Name:            "订单中心",
		BaseURL:         "http://gateway.local",
		ActiveKeyID:     "k_new",
		ActiveSecret:    newSecret,
		SecondaryKeyID:  "k_old",
		SecondarySecret: oldSecret,
		HTTPTimeoutMS:   5000,
		Status:          scheduler.EndpointStatusActive,
	}

	t.Run("API 轮换密钥写审计且不泄露密钥", func(t *testing.T) {
		t.Parallel()
		schedulerSvc := &fakeSchedulerAPI{rotateEndpointRes: rotated}
		authSvc := schedulerSessionAuth(map[string]bool{perm.EndpointRead: true, perm.EndpointWrite: true})
		router, auditSvc := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/endpoints/order-center/rotate-key",
			strings.NewReader(`{"new_key_id":"k_new","new_secret":"`+newSecret+`"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(auth.HeaderCSRF, "csrf-ok")
		req.Header.Set(observability.HeaderTraceID, "trace-rotate-key")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		if !strings.Contains(body, "k_new") {
			t.Fatalf("响应缺少新 Key ID: %s", body)
		}
		for _, secret := range []string{oldSecret, newSecret} {
			if strings.Contains(body, secret) {
				t.Fatalf("响应泄露密钥 %q: %s", secret, body)
			}
		}
		if schedulerSvc.rotateEndpointCalls != 1 || schedulerSvc.rotateEndpointProjectID != "order-center" ||
			schedulerSvc.rotateEndpointNewKeyID != "k_new" || schedulerSvc.rotateEndpointNewSecret != newSecret {
			t.Fatalf("轮换密钥入参异常: calls=%d project=%q key=%q",
				schedulerSvc.rotateEndpointCalls, schedulerSvc.rotateEndpointProjectID, schedulerSvc.rotateEndpointNewKeyID)
		}
		entries := auditSvc.snapshot()
		if len(entries) != 1 || entries[0].Action != "endpoint.rotate_key" ||
			entries[0].TargetType != "endpoint" || entries[0].TargetID != "order-center" {
			t.Fatalf("轮换审计记录异常: %+v", entries)
		}
		if entries[0].TraceID != "trace-rotate-key" {
			t.Fatalf("审计 TraceID = %q，期望 trace-rotate-key", entries[0].TraceID)
		}
		if entries[0].Detail["old_key_id"] != "k_old" || entries[0].Detail["new_key_id"] != "k_new" {
			t.Fatalf("轮换审计详情缺少旧/新 Key ID: %+v", entries[0].Detail)
		}
		if len(entries[0].Detail) != 2 {
			t.Fatalf("轮换审计详情仅应记录 old_key_id 与 new_key_id: %+v", entries[0].Detail)
		}
		detailJSON, marshalErr := json.Marshal(entries[0].Detail)
		if marshalErr != nil {
			t.Fatalf("序列化审计详情失败: %v", marshalErr)
		}
		for _, secret := range []string{oldSecret, newSecret} {
			if strings.Contains(string(detailJSON), secret) {
				t.Fatalf("审计详情泄露密钥 %q: %s", secret, detailJSON)
			}
		}
	})

	t.Run("HX 轮换密钥返回局部片段并关闭弹窗", func(t *testing.T) {
		t.Parallel()
		schedulerSvc := &fakeSchedulerAPI{
			rotateEndpointRes: rotated,
			endpoints:         []scheduler.ProjectEndpoint{rotated},
		}
		authSvc := schedulerSessionAuth(map[string]bool{perm.EndpointRead: true, perm.EndpointWrite: true})
		router, auditSvc := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		form := url.Values{"new_key_id": {"k_new"}, "new_secret": {newSecret}}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/endpoints/order-center/rotate-key",
			strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("HX-Request", "true")
		req.Header.Set(auth.HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		if strings.Contains(body, "<!doctype html>") || !strings.Contains(body, `id="endpoints-table"`) {
			t.Fatalf("HX 轮换响应片段异常: %s", body)
		}
		if rec.Header().Get("HX-Trigger") != "close-dialog" {
			t.Fatalf("HX-Trigger = %q，期望 close-dialog", rec.Header().Get("HX-Trigger"))
		}
		if !strings.Contains(body, "密钥轮换成功") || strings.Contains(body, newSecret) {
			t.Fatalf("HX 轮换提示异常或泄露密钥: %s", body)
		}
		if len(auditSvc.snapshot()) != 1 {
			t.Fatalf("HX 轮换应写入 1 条审计日志")
		}
	})

	t.Run("HX 清理备 Key 写审计且不泄露密钥", func(t *testing.T) {
		t.Parallel()
		cleared := rotated
		cleared.SecondaryKeyID = ""
		cleared.SecondarySecret = ""
		schedulerSvc := &fakeSchedulerAPI{
			clearSecondaryRes: cleared,
			endpoints:         []scheduler.ProjectEndpoint{cleared},
		}
		authSvc := schedulerSessionAuth(map[string]bool{perm.EndpointRead: true, perm.EndpointWrite: true})
		router, auditSvc := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/endpoints/order-center/clear-secondary-key", http.NoBody)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("HX-Request", "true")
		req.Header.Set(auth.HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		if strings.Contains(body, "<!doctype html>") || !strings.Contains(body, `id="endpoints-table"`) ||
			!strings.Contains(body, "备 Key 已清理") {
			t.Fatalf("HX 清理备 Key 响应异常: %s", body)
		}
		if rec.Header().Get("HX-Trigger") != "close-dialog" {
			t.Fatalf("HX-Trigger = %q，期望 close-dialog", rec.Header().Get("HX-Trigger"))
		}
		if strings.Contains(body, newSecret) || strings.Contains(body, oldSecret) {
			t.Fatal("HX 清理备 Key 响应泄露密钥")
		}
		if schedulerSvc.clearSecondaryCalls != 1 || schedulerSvc.clearSecondaryProjectID != "order-center" {
			t.Fatalf("清理备 Key 入参异常: calls=%d project=%q",
				schedulerSvc.clearSecondaryCalls, schedulerSvc.clearSecondaryProjectID)
		}
		entries := auditSvc.snapshot()
		if len(entries) != 1 || entries[0].Action != "endpoint.clear_secondary_key" ||
			entries[0].TargetID != "order-center" {
			t.Fatalf("清理备 Key 审计记录异常: %+v", entries)
		}
		detailJSON, marshalErr := json.Marshal(entries[0].Detail)
		if marshalErr != nil {
			t.Fatalf("序列化审计详情失败: %v", marshalErr)
		}
		if strings.Contains(string(detailJSON), newSecret) || strings.Contains(string(detailJSON), oldSecret) {
			t.Fatalf("清理备 Key 审计详情泄露密钥: %s", detailJSON)
		}
	})

	t.Run("模板展示密钥轮换弹窗与清理备 Key 且不回显密钥", func(t *testing.T) {
		t.Parallel()
		schedulerSvc := &fakeSchedulerAPI{endpoints: []scheduler.ProjectEndpoint{rotated}}
		authSvc := schedulerSessionAuth(map[string]bool{perm.EndpointRead: true, perm.EndpointWrite: true})
		router, _ := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/endpoints", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		for _, want := range []string{
			`id="endpoint-key-dialog-1"`,
			"轮换密钥 · order-center",
			"当前主 Key",
			"k_new",
			"备 Key（过渡期）",
			"k_old",
			"清理备 Key",
			`hx-post="/endpoints/order-center/rotate-key"`,
			`hx-post="/endpoints/order-center/clear-secondary-key"`,
			`name="new_key_id"`,
			`name="new_secret"`,
			"轮换期间新旧密钥同时生效，平滑切换不中断业务。",
			"确认轮换",
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("接入点页面缺少 %q", want)
			}
		}
		for _, secret := range []string{oldSecret, newSecret} {
			if strings.Contains(body, secret) {
				t.Fatalf("接入点页面泄露密钥 %q", secret)
			}
		}
	})

	t.Run("无写权限不渲染密钥弹窗", func(t *testing.T) {
		t.Parallel()
		schedulerSvc := &fakeSchedulerAPI{endpoints: []scheduler.ProjectEndpoint{rotated}}
		authSvc := schedulerSessionAuth(map[string]bool{perm.EndpointRead: true})
		router, _ := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/endpoints", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200", rec.Code)
		}
		body := rec.Body.String()
		if strings.Contains(body, `endpoint-key-dialog`) || strings.Contains(body, "清理备 Key") ||
			strings.Contains(body, "确认轮换") {
			t.Fatal("无 endpoint:write 权限时不应渲染密钥轮换弹窗")
		}
	})

	t.Run("轮换密钥参数缺失返回 400 且不调用调度写方法", func(t *testing.T) {
		t.Parallel()
		schedulerSvc := &fakeSchedulerAPI{}
		authSvc := schedulerSessionAuth(map[string]bool{perm.EndpointRead: true, perm.EndpointWrite: true})
		router, auditSvc := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/endpoints/order-center/rotate-key",
			strings.NewReader(`{"new_key_id":"","new_secret":""}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(auth.HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("状态码 = %d，期望 400，响应体=%s", rec.Code, rec.Body.String())
		}
		if writerCalls(schedulerSvc) != 0 || len(auditSvc.snapshot()) != 0 {
			t.Fatal("参数不合法时不应调用调度写方法或写入审计")
		}
	})
}

func TestRunReplayHandlersAndTemplates(t *testing.T) {
	t.Parallel()

	originalRunID := "run-dead-1"
	newReplay := func(id string) scheduler.JobRun {
		return scheduler.JobRun{
			ID:          20,
			RunID:       id,
			ParentRunID: &originalRunID,
			ProjectID:   "order-center",
			JobKey:      "close-order",
			Status:      scheduler.RunStatusPending,
			MaxRetries:  3,
			IsReplay:    true,
		}
	}

	t.Run("API 单条重放返回新记录并写审计", func(t *testing.T) {
		t.Parallel()
		schedulerSvc := &fakeSchedulerAPI{replayDeadRunRes: newReplay("run-new-1")}
		authSvc := schedulerSessionAuth(map[string]bool{perm.RunRead: true, perm.RunReplay: true})
		router, auditSvc := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/runs/run-dead-1/replay", http.NoBody)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(auth.HeaderCSRF, "csrf-ok")
		req.Header.Set(observability.HeaderTraceID, "trace-replay-single")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusCreated {
			t.Fatalf("状态码 = %d，期望 201，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		for _, want := range []string{"run-new-1", `"is_replay":true`, `"status":"PENDING"`} {
			if !strings.Contains(body, want) {
				t.Fatalf("单条重放响应缺少 %q: %s", want, body)
			}
		}
		if !strings.Contains(body, `"run_id":"run-new-1"`) {
			t.Fatalf("响应缺少新 run_id: %s", body)
		}
		if strings.Contains(body, `"run_id":"run-dead-1"`) {
			t.Fatalf("响应不应把父记录误报为新 run_id: %s", body)
		}
		if schedulerSvc.replayDeadRunCalls != 1 || schedulerSvc.replayDeadRunID != "run-dead-1" {
			t.Fatalf("重放入参异常: calls=%d runID=%q", schedulerSvc.replayDeadRunCalls, schedulerSvc.replayDeadRunID)
		}
		entries := auditSvc.snapshot()
		if len(entries) != 1 || entries[0].Action != "run.replay" ||
			entries[0].TargetType != "job_run" || entries[0].TargetID != "run-new-1" {
			t.Fatalf("单条重放审计记录异常: %+v", entries)
		}
		if entries[0].Detail["run_id"] != "run-new-1" ||
			entries[0].Detail["parent_run_id"] != "run-dead-1" ||
			entries[0].Detail["is_replay"] != true {
			t.Fatalf("单条重放审计详情异常: %+v", entries[0].Detail)
		}
		if entries[0].TraceID != "trace-replay-single" {
			t.Fatalf("审计 TraceID = %q，期望 trace-replay-single", entries[0].TraceID)
		}
	})

	t.Run("HX 单条重放刷新列表并提示新 run_id", func(t *testing.T) {
		t.Parallel()
		schedulerSvc := &fakeSchedulerAPI{replayDeadRunRes: newReplay("run-new-2")}
		authSvc := schedulerSessionAuth(map[string]bool{perm.RunRead: true, perm.RunReplay: true})
		router, auditSvc := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		form := url.Values{"origin": {"list"}}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/runs/run-dead-1/replay",
			strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("HX-Request", "true")
		req.Header.Set(auth.HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		if strings.Contains(body, "<!doctype html>") || !strings.Contains(body, `id="runs-table"`) {
			t.Fatalf("HX 单条重放响应片段异常: %s", body)
		}
		if !strings.Contains(body, "重放成功") || !strings.Contains(body, "run-new-2") {
			t.Fatalf("HX 单条重放提示缺少新 run_id: %s", body)
		}
		if rec.Header().Get("HX-Trigger") != "close-dialog" {
			t.Fatalf("HX-Trigger = %q，期望 close-dialog", rec.Header().Get("HX-Trigger"))
		}
		if len(auditSvc.snapshot()) != 1 {
			t.Fatal("HX 单条重放应写入审计日志")
		}
	})

	t.Run("详情页重放通过 HX-Redirect 回到执行记录列表", func(t *testing.T) {
		t.Parallel()
		schedulerSvc := &fakeSchedulerAPI{replayDeadRunRes: newReplay("run-new-detail")}
		authSvc := schedulerSessionAuth(map[string]bool{perm.RunRead: true, perm.RunReplay: true})
		router, _ := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		form := url.Values{"origin": {"detail"}}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/runs/run-dead-1/replay",
			strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("HX-Request", "true")
		req.Header.Set(auth.HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200", rec.Code)
		}
		if got := rec.Header().Get("HX-Redirect"); got != "/runs?replayed=run-new-detail" {
			t.Fatalf("HX-Redirect = %q，期望 /runs?replayed=run-new-detail", got)
		}
		if rec.Header().Get("HX-Trigger") != "close-dialog" {
			t.Fatalf("HX-Trigger = %q，期望 close-dialog", rec.Header().Get("HX-Trigger"))
		}
	})

	t.Run("API 批量重放返回成功列表与跳过原因并写审计", func(t *testing.T) {
		t.Parallel()
		schedulerSvc := &fakeSchedulerAPI{
			replayDeadRunsBatchRes: scheduler.BatchReplayResult{
				Requested: 3,
				Replayed:  []scheduler.JobRun{newReplay("run-batch-1"), newReplay("run-batch-2")},
				Skipped: []scheduler.ReplaySkip{{
					RunID:  "run-skip",
					Reason: "执行记录不存在",
				}},
			},
		}
		authSvc := schedulerSessionAuth(map[string]bool{perm.RunRead: true, perm.RunReplay: true})
		router, auditSvc := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/runs/replay-batch",
			strings.NewReader(`{"run_ids":["run-dead-1","run-dead-2","run-skip"]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(auth.HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		for _, want := range []string{"run-batch-1", "run-batch-2", "run-skip", "执行记录不存在", `"replayed"`, `"skipped"`} {
			if !strings.Contains(body, want) {
				t.Fatalf("批量重放响应缺少 %q: %s", want, body)
			}
		}
		if schedulerSvc.replayDeadRunsBatchCalls != 1 || len(schedulerSvc.replayDeadRunsBatchInput) != 3 ||
			schedulerSvc.replayDeadRunsBatchInput[0] != "run-dead-1" || schedulerSvc.replayDeadRunsBatchInput[2] != "run-skip" {
			t.Fatalf("批量重放入参异常: calls=%d input=%v",
				schedulerSvc.replayDeadRunsBatchCalls, schedulerSvc.replayDeadRunsBatchInput)
		}
		entries := auditSvc.snapshot()
		if len(entries) != 1 || entries[0].Action != "run.replay_batch" || entries[0].TargetID != "batch" {
			t.Fatalf("批量重放审计记录异常: %+v", entries)
		}
		newIDs, ok := entries[0].Detail["new_run_ids"].([]string)
		if !ok || len(newIDs) != 2 || newIDs[0] != "run-batch-1" || newIDs[1] != "run-batch-2" {
			t.Fatalf("批量重放审计详情缺少新 run_id: %+v", entries[0].Detail)
		}
	})

	t.Run("HX 批量重放刷新列表并展示新 run_id", func(t *testing.T) {
		t.Parallel()
		schedulerSvc := &fakeSchedulerAPI{
			replayDeadRunsBatchRes: scheduler.BatchReplayResult{
				Requested: 1,
				Replayed:  []scheduler.JobRun{newReplay("run-batch-hx")},
			},
		}
		authSvc := schedulerSessionAuth(map[string]bool{perm.RunRead: true, perm.RunReplay: true})
		router, auditSvc := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		form := url.Values{"run_id": {"run-dead-1"}}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/runs/replay-batch",
			strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("HX-Request", "true")
		req.Header.Set(auth.HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		if strings.Contains(body, "<!doctype html>") || !strings.Contains(body, `id="runs-table"`) {
			t.Fatalf("HX 批量重放响应片段异常: %s", body)
		}
		if !strings.Contains(body, "批量重放成功 1 条") || !strings.Contains(body, "run-batch-hx") {
			t.Fatalf("HX 批量重放提示缺少新 run_id: %s", body)
		}
		if rec.Header().Get("HX-Trigger") != "close-dialog" {
			t.Fatalf("HX-Trigger = %q，期望 close-dialog", rec.Header().Get("HX-Trigger"))
		}
		if len(auditSvc.snapshot()) != 1 || auditSvc.snapshot()[0].Action != "run.replay_batch" {
			t.Fatal("HX 批量重放应写入 run.replay_batch 审计日志")
		}
	})

	t.Run("重放非 DEAD 返回 409 且不写审计", func(t *testing.T) {
		t.Parallel()
		schedulerSvc := &fakeSchedulerAPI{replayDeadRunErr: scheduler.ErrStateConflict}
		authSvc := schedulerSessionAuth(map[string]bool{perm.RunRead: true, perm.RunReplay: true})
		router, auditSvc := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/runs/run-not-dead/replay", http.NoBody)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(auth.HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusConflict {
			t.Fatalf("状态码 = %d，期望 409，响应体=%s", rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "RUN_OPERATION_FAILED") {
			t.Fatalf("409 响应体异常: %s", rec.Body.String())
		}
		if len(auditSvc.snapshot()) != 0 {
			t.Fatal("重放失败时不应写入审计日志")
		}
	})

	t.Run("批量重放空选择返回 400 且不调用调度", func(t *testing.T) {
		t.Parallel()
		schedulerSvc := &fakeSchedulerAPI{}
		authSvc := schedulerSessionAuth(map[string]bool{perm.RunRead: true, perm.RunReplay: true})
		router, auditSvc := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/runs/replay-batch",
			strings.NewReader(`{"run_ids":[]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(auth.HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("状态码 = %d，期望 400，响应体=%s", rec.Code, rec.Body.String())
		}
		if writerCalls(schedulerSvc) != 0 || len(auditSvc.snapshot()) != 0 {
			t.Fatal("空批量选择不应调用调度写方法或写入审计")
		}
	})

	t.Run("执行记录模板渲染勾选、单条与批量确认弹窗", func(t *testing.T) {
		t.Parallel()
		deadRun := scheduler.JobRun{
			ID:         7,
			RunID:      "run-dead-1",
			ProjectID:  "order-center",
			JobKey:     "close-order",
			Status:     scheduler.RunStatusDead,
			Attempt:    3,
			MaxRetries: 3,
			TraceID:    "trace-dead-1",
		}
		okRun := scheduler.JobRun{
			ID:         8,
			RunID:      "run-ok-2",
			ProjectID:  "order-center",
			JobKey:     "close-order",
			Status:     scheduler.RunStatusSucceeded,
			Attempt:    1,
			MaxRetries: 3,
			TraceID:    "trace-ok-2",
		}
		schedulerSvc := &fakeSchedulerAPI{runs: []scheduler.JobRun{deadRun, okRun}}
		authSvc := schedulerSessionAuth(map[string]bool{perm.RunRead: true, perm.RunReplay: true})
		router, _ := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/runs", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		for _, want := range []string{
			`data-replay-check`,
			`value="run-dead-1"`,
			`id="replay-single-dialog-7"`,
			"重放失败任务（1 条）",
			`id="replay-batch-dialog"`,
			"批量重放",
			"将重新触发以下失败任务，原失败记录会保留用于排查。",
			`hx-post="/runs/run-dead-1/replay"`,
			`hx-post="/runs/replay-batch"`,
			"确认重放",
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("执行记录页面缺少 %q", want)
			}
		}
		if strings.Count(body, `<input type="checkbox" name="run_id"`) != 1 {
			t.Fatalf("仅 DEAD 记录应渲染重放勾选框，命中次数=%d", strings.Count(body, `<input type="checkbox" name="run_id"`))
		}
	})

	t.Run("无重放权限不渲染勾选与重放弹窗", func(t *testing.T) {
		t.Parallel()
		schedulerSvc := &fakeSchedulerAPI{runs: []scheduler.JobRun{{
			ID:        7,
			RunID:     "run-dead-1",
			ProjectID: "order-center",
			JobKey:    "close-order",
			Status:    scheduler.RunStatusDead,
		}}}
		authSvc := schedulerSessionAuth(map[string]bool{perm.RunRead: true})
		router, _ := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/runs", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200", rec.Code)
		}
		body := rec.Body.String()
		if strings.Contains(body, "data-replay-check") || strings.Contains(body, "replay-batch-dialog") ||
			strings.Contains(body, "批量重放") || strings.Contains(body, "确认重放") {
			t.Fatal("无 run:replay 权限时不应渲染重放勾选与弹窗")
		}
	})

	t.Run("执行记录明细页 DEAD 渲染重放确认弹窗", func(t *testing.T) {
		t.Parallel()
		deadRun := scheduler.JobRun{
			ID:         7,
			RunID:      "run-dead-1",
			ProjectID:  "order-center",
			JobKey:     "close-order",
			Status:     scheduler.RunStatusDead,
			Attempt:    3,
			MaxRetries: 3,
			TraceID:    "trace-dead-1",
		}
		schedulerSvc := &fakeSchedulerAPI{getRunRes: deadRun}
		authSvc := schedulerSessionAuth(map[string]bool{perm.RunRead: true, perm.RunReplay: true})
		router, _ := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/runs/run-dead-1", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		for _, want := range []string{
			`id="run-detail-replay-dialog"`,
			`hx-post="/runs/run-dead-1/replay"`,
			`name="origin" value="detail"`,
			"重放失败任务（1 条）",
			"确认重放",
			`id="run-replay-result"`,
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("执行记录明细页缺少 %q", want)
			}
		}
		if !strings.Contains(body, "run-dead-1") {
			t.Fatal("执行记录明细页缺少 run_id")
		}
	})

	t.Run("执行记录列表页内重放参数展示新 run_id 提示", func(t *testing.T) {
		t.Parallel()
		schedulerSvc := &fakeSchedulerAPI{}
		authSvc := schedulerSessionAuth(map[string]bool{perm.RunRead: true})
		router, _ := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/runs?replayed=run-new-notice", http.NoBody)
		req.Header.Set("HX-Request", "true")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200", rec.Code)
		}
		body := rec.Body.String()
		if !strings.Contains(body, "重放成功，新 Run ID：run-new-notice") {
			t.Fatalf("页内重放提示缺少新 run_id: %s", body)
		}
	})
}

func TestJobsAcceptedExpirePolicyFormAndAPI(t *testing.T) {
	t.Parallel()

	t.Run("页面渲染回调超时策略选项与编辑弹窗", func(t *testing.T) {
		t.Parallel()

		schedulerSvc := &fakeSchedulerAPI{
			endpoints: []scheduler.ProjectEndpoint{{ID: 1, ProjectID: "order-center", Name: "订单中心", BaseURL: "https://gw.order.internal", ActiveKeyID: "k_order", HTTPTimeoutMS: 5000, Status: scheduler.EndpointStatusActive}},
			jobs: []scheduler.JobDefinition{{
				ID:                   1,
				ProjectID:            "order-center",
				JobKey:               "close-order",
				Name:                 "关闭超时订单",
				TargetPath:           "/jobs/close-order",
				HTTPMethod:           scheduler.HTTPMethodPost,
				ScheduleType:         scheduler.ScheduleTypeManual,
				MaxRetries:           3,
				DispatchLeaseTTLSec:  60,
				AcceptedLeaseTTLSec:  300,
				AcceptedExpirePolicy: scheduler.AcceptedExpirePolicyRetry,
				Status:               scheduler.JobStatusEnabled,
			}},
		}
		authSvc := schedulerSessionAuth(map[string]bool{perm.JobRead: true, perm.JobWrite: true})
		router, _ := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/jobs?project_id=order-center", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		for _, want := range []string{
			`回调超时策略`,
			`name="accepted_expire_policy"`,
			`转入死信并告警（推荐）`,
			`自动重试`,
			`id="job-edit-order-center-close-order"`,
			`hx-post="/jobs/order-center/close-order"`,
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("任务定义页面缺少 %q", want)
			}
		}
	})

	t.Run("API 创建任务定义透传 accepted_expire_policy", func(t *testing.T) {
		t.Parallel()

		schedulerSvc := &fakeSchedulerAPI{
			createJobRes: scheduler.JobDefinition{
				ID:                   4,
				ProjectID:            "order-center",
				JobKey:               "retry-order",
				Name:                 "重试订单",
				TargetPath:           "/jobs/retry-order",
				HTTPMethod:           scheduler.HTTPMethodPost,
				ScheduleType:         scheduler.ScheduleTypeManual,
				MaxRetries:           2,
				AcceptedExpirePolicy: scheduler.AcceptedExpirePolicyRetry,
				Status:               scheduler.JobStatusEnabled,
			},
		}
		authSvc := schedulerSessionAuth(map[string]bool{perm.JobRead: true, perm.JobWrite: true})
		router, auditSvc := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		requestBody := `{"project_id":"order-center","job_key":"retry-order","name":"重试订单","target_path":"/jobs/retry-order","schedule_type":"MANUAL","accepted_expire_policy":"RETRY"}`
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/jobs", strings.NewReader(requestBody))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(auth.HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusCreated {
			t.Fatalf("状态码 = %d，期望 201，响应体=%s", rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), `"accepted_expire_policy":"RETRY"`) {
			t.Fatalf("响应体缺少 accepted_expire_policy: %s", rec.Body.String())
		}
		if schedulerSvc.createJobInput.AcceptedExpirePolicy != scheduler.AcceptedExpirePolicyRetry {
			t.Fatalf("创建任务入参 accepted_expire_policy = %q，期望 RETRY", schedulerSvc.createJobInput.AcceptedExpirePolicy)
		}
		entries := auditSvc.snapshot()
		if len(entries) != 1 || entries[0].Detail["accepted_expire_policy"] != scheduler.AcceptedExpirePolicyRetry {
			t.Fatalf("审计详情缺少 accepted_expire_policy: %+v", entries)
		}
	})

	t.Run("HX 表单创建任务定义透传 accepted_expire_policy", func(t *testing.T) {
		t.Parallel()

		schedulerSvc := &fakeSchedulerAPI{
			createJobRes: scheduler.JobDefinition{
				ID:                   5,
				ProjectID:            "order-center",
				JobKey:               "form-order",
				Name:                 "表单订单",
				TargetPath:           "/jobs/form-order",
				HTTPMethod:           scheduler.HTTPMethodPost,
				ScheduleType:         scheduler.ScheduleTypeManual,
				AcceptedExpirePolicy: scheduler.AcceptedExpirePolicyDead,
				Status:               scheduler.JobStatusEnabled,
			},
		}
		authSvc := schedulerSessionAuth(map[string]bool{perm.JobRead: true, perm.JobWrite: true})
		router, _ := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		form := url.Values{
			"_csrf":                  {"csrf-ok"},
			"project_id":             {"order-center"},
			"job_key":                {"form-order"},
			"name":                   {"表单订单"},
			"target_path":            {"/jobs/form-order"},
			"schedule_type":          {"MANUAL"},
			"accepted_expire_policy": {"DEAD"},
		}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/jobs", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("HX-Request", "true")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		if schedulerSvc.createJobInput.AcceptedExpirePolicy != scheduler.AcceptedExpirePolicyDead {
			t.Fatalf("表单创建 accepted_expire_policy = %q，期望 DEAD", schedulerSvc.createJobInput.AcceptedExpirePolicy)
		}
	})

	t.Run("API 更新任务定义修改回调超时策略并写入审计", func(t *testing.T) {
		t.Parallel()

		schedulerSvc := &fakeSchedulerAPI{
			updateJobRes: scheduler.JobDefinition{
				ID:                   6,
				ProjectID:            "order-center",
				JobKey:               "close-order",
				Name:                 "关闭超时订单",
				TargetPath:           "/jobs/close-order",
				HTTPMethod:           scheduler.HTTPMethodPost,
				ScheduleType:         scheduler.ScheduleTypeManual,
				AcceptedExpirePolicy: scheduler.AcceptedExpirePolicyDead,
				Status:               scheduler.JobStatusEnabled,
			},
		}
		authSvc := schedulerSessionAuth(map[string]bool{perm.JobRead: true, perm.JobWrite: true})
		router, auditSvc := newSchedulerTestRouter(t, authSvc, schedulerSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/jobs/order-center/close-order",
			strings.NewReader(`{"accepted_expire_policy":"DEAD"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(auth.HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		if schedulerSvc.updateJobCalls != 1 || schedulerSvc.updateJobProjectID != "order-center" || schedulerSvc.updateJobKey != "close-order" {
			t.Fatalf("更新任务入参异常: calls=%d project=%q key=%q",
				schedulerSvc.updateJobCalls, schedulerSvc.updateJobProjectID, schedulerSvc.updateJobKey)
		}
		if schedulerSvc.updateJobInput.AcceptedExpirePolicy != scheduler.AcceptedExpirePolicyDead {
			t.Fatalf("更新任务 accepted_expire_policy = %q，期望 DEAD", schedulerSvc.updateJobInput.AcceptedExpirePolicy)
		}
		entries := auditSvc.snapshot()
		if len(entries) != 1 || entries[0].Action != "job.update" || entries[0].Detail["accepted_expire_policy"] != scheduler.AcceptedExpirePolicyDead {
			t.Fatalf("更新任务审计记录异常: %+v", entries)
		}
	})
}
