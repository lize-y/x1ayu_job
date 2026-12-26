package httpadmin

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lize-y/x1ayu_job/internal/domain/auth"
	"github.com/lize-y/x1ayu_job/internal/domain/perm"
	"github.com/lize-y/x1ayu_job/internal/domain/scheduler"
	"github.com/lize-y/x1ayu_job/internal/platform/i18n"
)

// newPrimerTestRouter 构造带 Primer 模板渲染器的测试路由。
func newPrimerTestRouter(t *testing.T, authSvc *fakeAuthAPI, schedulerSvc *fakeSchedulerAPI) http.Handler {
	t.Helper()
	renderer, err := NewRenderer()
	if err != nil {
		t.Fatalf("NewRenderer 返回错误: %v", err)
	}
	return NewHandler(authSvc, &fakeUserAPI{}, &fakeRoleAPI{}, &fakeMenuAPI{}, schedulerSvc, &fakeAuditAPI{}, renderer).Routes()
}

func TestPrimerLayoutShellAndThemeLang(t *testing.T) {
	t.Parallel()

	schedulerSvc := &fakeSchedulerAPI{}
	authSvc := &fakeAuthAPI{
		session: testSession(),
		allowed: true,
		perms: map[string]bool{
			perm.EndpointRead: true, perm.JobRead: true, perm.RunRead: true,
			perm.UserRead: true, perm.RoleRead: true, perm.MenuRead: true,
		},
	}
	router := newPrimerTestRouter(t, authSvc, schedulerSvc)

	t.Run("默认中文亮色渲染统一布局壳", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200", rec.Code)
		}
		body := rec.Body.String()
		for _, want := range []string{
			`data-semantic="light"`,
			`lang="zh-CN"`,
			"x1ayu_job",
			`class="topbar"`,
			"调度器在线",
			`class="lang-switch"`,
			`id="theme-toggle"`,
			"localStorage",
			`class="sidebar"`,
			"调度中心",
			"系统管理",
			`href="/endpoints"`,
			`href="/jobs"`,
			`href="/runs"`,
			`href="/users"`,
			`href="/roles"`,
			`href="/menus"`,
			`action="/logout"`,
			`/static/app.css`,
			"最近执行记录",
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("页面缺少 %q", want)
			}
		}
	})

	t.Run("英文语言切换渲染 EN 激活态", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/?lang=en-US", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		body := rec.Body.String()
		for _, want := range []string{`lang="en-US"`, `class="lang-option is-active" href="/?lang=en-US"`, "Scheduler online", "Overview"} {
			if !strings.Contains(body, want) {
				t.Fatalf("英文页面缺少 %q", want)
			}
		}
	})

	t.Run("暗色主题 Cookie 渲染 dark 语义", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", http.NoBody)
		req.AddCookie(&http.Cookie{Name: "x1ayu_theme", Value: "dark"})
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if !strings.Contains(rec.Body.String(), `data-semantic="dark"`) {
			t.Fatalf("暗色主题未生效: %s", rec.Body.String())
		}
	})
}

func TestPrimerSidebarFilteredByPermissions(t *testing.T) {
	t.Parallel()

	// 仅授予 endpoint:read，应只渲染调度中心分组与接入点菜单，不渲染系统管理菜单。
	authSvc := &fakeAuthAPI{
		session: testSession(),
		allowed: true,
		perms:   map[string]bool{perm.EndpointRead: true},
	}
	router := newPrimerTestRouter(t, authSvc, &fakeSchedulerAPI{})
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/endpoints", http.NoBody)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("状态码 = %d，期望 200", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, `href="/endpoints"`) {
		t.Fatal("应渲染接入点菜单")
	}
	for _, notWant := range []string{`href="/jobs"`, `href="/runs"`, `href="/users"`, `href="/roles"`, `href="/menus"`, `<div class="nav-group-title">系统管理</div>`} {
		if strings.Contains(body, notWant) {
			t.Fatalf("无权限时不应渲染 %q", notWant)
		}
	}
	if !strings.Contains(body, `class="nav-link is-active" href="/endpoints"`) {
		t.Fatal("当前接入点菜单应高亮激活")
	}
}

func TestEndpointsTaskCountAndViewJobsLink(t *testing.T) {
	t.Parallel()

	schedulerSvc := &fakeSchedulerAPI{
		endpoints: []scheduler.ProjectEndpoint{
			{ID: 1, ProjectID: "order-center", Name: "订单中心", BaseURL: "https://gw.order.internal", ActiveKeyID: "k_order", HTTPTimeoutMS: 5000, Status: scheduler.EndpointStatusActive},
			{ID: 2, ProjectID: "billing-core", Name: "账单对账", BaseURL: "https://gw.billing.internal", ActiveKeyID: "k_bill", HTTPTimeoutMS: 8000, Status: scheduler.EndpointStatusDisabled},
		},
		jobs: []scheduler.JobDefinition{
			{ID: 1, ProjectID: "order-center", JobKey: "close-unpaid-orders"},
			{ID: 2, ProjectID: "order-center", JobKey: "manual-sync-sku"},
			{ID: 3, ProjectID: "billing-core", JobKey: "daily-reconcile"},
		},
	}
	authSvc := &fakeAuthAPI{
		session: testSession(),
		allowed: true,
		perms:   map[string]bool{perm.EndpointRead: true, perm.EndpointWrite: true, perm.JobRead: true},
	}
	router := newPrimerTestRouter(t, authSvc, schedulerSvc)

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/endpoints", http.NoBody)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("状态码 = %d，期望 200", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"order-center · 订单中心",
		"2 个任务",
		"1 个任务",
		"查看任务",
		`href="/jobs?project_id=order-center"`,
		`href="/jobs?project_id=billing-core"`,
		"https://gw.order.internal",
		"超时 5000ms",
		"ACTIVE",
		"DISABLED",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("接入点页面缺少 %q", want)
		}
	}
}

func TestJobsFilteredByProjectQuery(t *testing.T) {
	t.Parallel()

	schedulerSvc := &fakeSchedulerAPI{
		endpoints: []scheduler.ProjectEndpoint{
			{ID: 1, ProjectID: "order-center", Name: "订单中心", BaseURL: "https://gw.order.internal", ActiveKeyID: "k_order", HTTPTimeoutMS: 5000, Status: scheduler.EndpointStatusActive},
			{ID: 2, ProjectID: "billing-core", Name: "账单对账", BaseURL: "https://gw.billing.internal", ActiveKeyID: "k_bill", HTTPTimeoutMS: 8000, Status: scheduler.EndpointStatusActive},
		},
		jobs: []scheduler.JobDefinition{
			{ID: 1, ProjectID: "order-center", JobKey: "close-unpaid-orders", Name: "关闭超时订单", TargetPath: "/jobs/close-orders", HTTPMethod: scheduler.HTTPMethodPost, ScheduleType: scheduler.ScheduleTypeCron, CronExpr: "*/5 * * * *", Timezone: "Asia/Shanghai", MaxRetries: 3, Status: scheduler.JobStatusEnabled},
			{ID: 2, ProjectID: "order-center", JobKey: "manual-sync-sku", Name: "同步 SKU", TargetPath: "/jobs/sync-sku", HTTPMethod: scheduler.HTTPMethodPost, ScheduleType: scheduler.ScheduleTypeManual, MaxRetries: 2, AllowAsync: true, Status: scheduler.JobStatusDisabled},
			{ID: 3, ProjectID: "billing-core", JobKey: "daily-reconcile", Name: "每日对账", TargetPath: "/jobs/reconcile", HTTPMethod: scheduler.HTTPMethodPost, ScheduleType: scheduler.ScheduleTypeCron, CronExpr: "0 2 * * *", Timezone: "UTC", MaxRetries: 3, Status: scheduler.JobStatusEnabled},
		},
	}
	authSvc := &fakeAuthAPI{
		session: testSession(),
		allowed: true,
		perms:   map[string]bool{perm.JobRead: true, perm.JobWrite: true, perm.JobTrigger: true},
	}
	router := newPrimerTestRouter(t, authSvc, schedulerSvc)

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/jobs?project_id=order-center", http.NoBody)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("状态码 = %d，期望 200", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"order-center (2)",
		"billing-core (1)",
		`class="tab is-active" href="/jobs?project_id=order-center"`,
		"所属接入点：order-center · 订单中心",
		"https://gw.order.internal",
		"HMAC k_order",
		"超时 5000ms",
		"close-unpaid-orders",
		"manual-sync-sku",
		"order-center 任务列表（2）",
		"同步 200",
		"异步 202",
		"手动触发",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("任务定义页面缺少 %q", want)
		}
	}
	if strings.Contains(body, "daily-reconcile") {
		t.Fatal("按接入点筛选后不应展示其他接入点的任务")
	}
	if !strings.Contains(body, `<option value="order-center" selected>`) {
		t.Fatal("新建任务表单应默认选中当前接入点")
	}

	t.Run("切换接入点 Tab 仅展示该接入点任务", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/jobs?project_id=billing-core", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		body := rec.Body.String()
		if !strings.Contains(body, "daily-reconcile") {
			t.Fatal("应展示 billing-core 的任务")
		}
		if strings.Contains(body, "close-unpaid-orders") {
			t.Fatal("不应展示 order-center 的任务")
		}
		if !strings.Contains(body, `class="tab is-active" href="/jobs?project_id=billing-core"`) {
			t.Fatal("billing-core Tab 应处于激活态")
		}
	})
}

func TestDashboardAggregatesRealStats(t *testing.T) {
	t.Parallel()

	schedulerSvc := &fakeSchedulerAPI{
		endpoints: []scheduler.ProjectEndpoint{
			{ID: 1, ProjectID: "order-center", Status: scheduler.EndpointStatusActive},
			{ID: 2, ProjectID: "billing-core", Status: scheduler.EndpointStatusDisabled},
		},
		jobs: []scheduler.JobDefinition{
			{ID: 1, ProjectID: "order-center", JobKey: "j1", Status: scheduler.JobStatusEnabled},
			{ID: 2, ProjectID: "order-center", JobKey: "j2", Status: scheduler.JobStatusDisabled},
			{ID: 3, ProjectID: "billing-core", JobKey: "j3", Status: scheduler.JobStatusEnabled},
		},
		runs: []scheduler.JobRun{
			{ID: 1, RunID: "run-1", ProjectID: "order-center", JobKey: "j1", Status: scheduler.RunStatusSucceeded, Attempt: 1, MaxRetries: 3},
			{ID: 2, RunID: "run-2", ProjectID: "order-center", JobKey: "j1", Status: scheduler.RunStatusRetryWait, Attempt: 1, MaxRetries: 3},
			{ID: 3, RunID: "run-3", ProjectID: "billing-core", JobKey: "j3", Status: scheduler.RunStatusDead, Attempt: 4, MaxRetries: 4},
			{ID: 4, RunID: "run-4", ProjectID: "billing-core", JobKey: "j3", Status: scheduler.RunStatusAccepted, Attempt: 1, MaxRetries: 3},
		},
	}
	authSvc := &fakeAuthAPI{
		session: testSession(),
		allowed: true,
		perms:   map[string]bool{perm.RunRead: true},
	}
	router := newPrimerTestRouter(t, authSvc, schedulerSvc)

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", http.NoBody)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("状态码 = %d，期望 200", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"接入点总数",
		"启用任务数",
		"执行总数",
		"死信队列",
		"SUCCEEDED",
		"RETRY_WAIT",
		"DEAD",
		"ACCEPTED",
		"run-1",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("概览页面缺少 %q", want)
		}
	}
}

func TestRunsTabsAndAttemptsPanel(t *testing.T) {
	t.Parallel()

	schedulerSvc := &fakeSchedulerAPI{
		endpoints: []scheduler.ProjectEndpoint{{ID: 1, ProjectID: "order-center", Name: "订单中心"}},
		runs: []scheduler.JobRun{
			{ID: 1, RunID: "run-1", ProjectID: "order-center", JobKey: "j1", Status: scheduler.RunStatusSucceeded, Attempt: 2, MaxRetries: 3, TraceID: "tr_1"},
		},
		attempts: []scheduler.AttemptRecord{
			{RunID: "run-1", Attempt: 1, Outcome: scheduler.AttemptOutcomeRetryableErr, HTTPStatus: 500, DurationMS: 812},
			{RunID: "run-1", Attempt: 2, Outcome: scheduler.AttemptOutcomeSucceeded, HTTPStatus: 200, DurationMS: 328},
		},
	}
	authSvc := &fakeAuthAPI{
		session: testSession(),
		allowed: true,
		perms:   map[string]bool{perm.RunRead: true},
	}
	router := newPrimerTestRouter(t, authSvc, schedulerSvc)

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/runs", http.NoBody)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("状态码 = %d，期望 200", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"全部",
		"等待重试",
		"异步运行中",
		"死信队列",
		"接入点：全部",
		"run-1",
		"tr_1",
		"投递明细",
		"Attempt #1",
		"Attempt #2",
		"RETRYABLE_ERR",
		"HTTP 200",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("执行记录页面缺少 %q", want)
		}
	}
}

func TestLoginPagePrimerStructure(t *testing.T) {
	t.Parallel()

	authSvc := &fakeAuthAPI{authErr: auth.ErrUnauthorized}
	router := newPrimerTestRouter(t, authSvc, &fakeSchedulerAPI{})
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/login", http.NoBody)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("状态码 = %d，期望 200", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"login-page",
		"login-topbar",
		"login-card",
		`action="/login"`,
		"登录 x1ayu_job",
		"仅限授权账号访问",
		`class="lang-switch"`,
		"© 2026 x1ayu_job",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("登录页面缺少 %q", want)
		}
	}
	if strings.Contains(body, `action="/logout"`) {
		t.Fatal("未登录页面不应渲染退出登录表单")
	}
}

func TestStaticAssetsServed(t *testing.T) {
	t.Parallel()

	renderer, err := NewRenderer()
	if err != nil {
		t.Fatalf("NewRenderer 返回错误: %v", err)
	}
	router := NewHandler(&fakeAuthAPI{authErr: auth.ErrUnauthorized}, &fakeUserAPI{}, &fakeRoleAPI{}, &fakeMenuAPI{}, &fakeSchedulerAPI{}, &fakeAuditAPI{}, renderer).Routes()

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/static/app.css", http.NoBody)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("状态码 = %d，期望 200", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{"--color-btn-primary-bg", `[data-semantic="dark"]`, "--color-tab-underline", ".pill", ".switch"} {
		if !strings.Contains(body, want) {
			t.Fatalf("样式表缺少 %q", want)
		}
	}
}

func TestI18nPrimerKeys(t *testing.T) {
	t.Parallel()

	if got := i18n.T(i18n.LocaleZhCN, "nav.endpoints"); got != "接入点管理" {
		t.Fatalf("中文接入点文案 = %q", got)
	}
	if got := i18n.T(i18n.LocaleEnUS, "nav.endpoints"); got != "Endpoints" {
		t.Fatalf("英文接入点文案 = %q", got)
	}
	if got := i18n.T(i18n.LocaleEnUS, "login.title"); got == "" || strings.Contains(got, "login.title") {
		t.Fatalf("英文登录标题异常 = %q", got)
	}
}
