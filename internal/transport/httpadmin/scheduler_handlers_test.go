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

	jobs           []scheduler.JobDefinition
	listJobsErr    error
	createJobCalls int
	createJobInput scheduler.CreateJobDefinitionParams
	createJobRes   scheduler.JobDefinition
	createJobErr   error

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

func (f *fakeSchedulerAPI) CreateJobDefinition(_ context.Context, p scheduler.CreateJobDefinitionParams) (scheduler.JobDefinition, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createJobCalls++
	f.createJobInput = p
	return f.createJobRes, f.createJobErr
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

func writerCalls(f *fakeSchedulerAPI) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.createEndpointCalls + f.toggleEndpointCalls + f.createJobCalls +
		f.toggleJobCalls + f.createManualRunCalls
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
		{name: "任务列表", method: http.MethodGet, path: "/api/v1/jobs", wantPerm: perm.JobRead},
		{name: "任务创建", method: http.MethodPost, path: "/jobs", wantPerm: perm.JobWrite},
		{name: "任务切换", method: http.MethodPost, path: "/jobs/order-center/close-order/toggle", wantPerm: perm.JobWrite},
		{name: "任务触发", method: http.MethodPost, path: "/jobs/order-center/close-order/trigger", wantPerm: perm.JobTrigger},
		{name: "执行记录列表", method: http.MethodGet, path: "/api/v1/runs", wantPerm: perm.RunRead},
		{name: "执行记录明细", method: http.MethodGet, path: "/api/v1/runs/run-1", wantPerm: perm.RunRead},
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
		{name: "创建任务", path: "/jobs", contentType: "application/x-www-form-urlencoded", body: "project_id=p1&job_key=j1&name=n&target_path=/run"},
		{name: "切换任务", path: "/jobs/p1/j1/toggle", contentType: "application/x-www-form-urlencoded", body: ""},
		{name: "触发任务", path: "/jobs/p1/j1/trigger", contentType: "application/x-www-form-urlencoded", body: ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			authSvc := schedulerSessionAuth(map[string]bool{
				perm.EndpointRead: true, perm.EndpointWrite: true,
				perm.JobRead: true, perm.JobWrite: true, perm.JobTrigger: true,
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
