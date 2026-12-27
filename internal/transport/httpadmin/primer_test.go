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
	return NewHandler(authSvc, &fakeUserAPI{}, &fakeRoleAPI{}, &fakeMenuAPI{}, schedulerSvc, schedulerSvc, schedulerSvc, &fakeAuditAPI{}, renderer).Routes()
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
			perm.SystemManage: true, perm.AlertRead: true, perm.AuditRead: true,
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
			`class="user-menu"`,
			"user-menu-panel",
			"外观主题",
			"界面语言",
			"浅色",
			"深色",
			`data-theme-option="light"`,
			`data-theme-option="dark"`,
			`href="/?lang=zh-CN"`,
			`href="/?lang=en-US"`,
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
			`href="/alerts"`,
			`href="/audit"`,
			`action="/logout"`,
			`/static/app.css`,
			"最近执行记录",
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("页面缺少 %q", want)
			}
		}
		for _, notWant := range []string{
			`id="theme-toggle"`,
			`class="sidebar-footer"`,
			`class="sidebar-user"`,
		} {
			if strings.Contains(body, notWant) {
				t.Fatalf("新版顶栏布局不应再渲染 %q", notWant)
			}
		}
	})

	t.Run("顶栏仅保留调度器胶囊与头像下拉触发按钮", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		body := rec.Body.String()
		topbarStart := strings.Index(body, `<header class="topbar">`)
		topbarEnd := strings.Index(body, `</header>`)
		if topbarStart < 0 || topbarEnd < topbarStart {
			t.Fatal("缺少顶栏结构")
		}
		topbar := body[topbarStart:topbarEnd]
		for _, notWant := range []string{`class="lang-switch"`, `class="theme-toggle"`} {
			if strings.Contains(topbar, notWant) {
				t.Fatalf("顶栏外部不应包含 %q", notWant)
			}
		}
		if strings.Count(topbar, `class="topbar-pill"`) != 1 {
			t.Fatalf("顶栏应只保留一个调度器在线胶囊，实际=%s", topbar)
		}
		if !strings.Contains(topbar, `class="user-menu-trigger"`) {
			t.Fatalf("顶栏应包含头像下拉触发按钮: %s", topbar)
		}
	})

	t.Run("侧栏系统管理包含告警配置与审计日志入口", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/audit", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		body := rec.Body.String()
		for _, want := range []string{`href="/alerts"`, `href="/audit"`, `class="nav-link is-active" href="/audit"`, "告警配置", "审计日志"} {
			if !strings.Contains(body, want) {
				t.Fatalf("侧边栏缺少 %q", want)
			}
		}
	})

	t.Run("无告警与审计权限时隐藏对应侧栏入口", func(t *testing.T) {
		t.Parallel()
		limitedAuth := &fakeAuthAPI{
			session: testSession(),
			allowed: true,
			perms:   map[string]bool{perm.UserRead: true},
		}
		limitedRouter := newPrimerTestRouter(t, limitedAuth, &fakeSchedulerAPI{})
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/users", http.NoBody)
		rec := httptest.NewRecorder()
		limitedRouter.ServeHTTP(rec, req)
		body := rec.Body.String()
		for _, notWant := range []string{`href="/alerts"`, `href="/audit"`} {
			if strings.Contains(body, notWant) {
				t.Fatalf("无权限时不应渲染 %q", notWant)
			}
		}
	})

	t.Run("英文语言切换渲染 EN 激活态", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/?lang=en-US", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		body := rec.Body.String()
		for _, want := range []string{`lang="en-US"`, `class="segmented-item is-active" href="/?lang=en-US"`, "Scheduler online", "Overview"} {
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
		"order-center",
		"订单中心网关",
		"2 个任务",
		"1 个任务",
		`href="/jobs?project_id=order-center"`,
		`href="/jobs?project_id=billing-core"`,
		"https://gw.order.internal",
		"ACTIVE",
		"DISABLED",
		`class="btn btn-secondary btn-small" href="/jobs?project_id=order-center">任务</a>`,
		`data-open-dialog="endpoint-create-dialog"`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("接入点页面缺少 %q", want)
		}
	}
	if !strings.Contains(body, `<dialog class="modal-dialog modal-wide" id="endpoint-create-dialog"`) {
		t.Fatal("注册接入点应使用原生 dialog 弹窗")
	}
	if !strings.Contains(body, `name="alert_mode" value="follow" checked`) ||
		!strings.Contains(body, `name="alert_mode" value="custom"`) ||
		!strings.Contains(body, `name="alert_mode" value="off"`) {
		t.Fatal("注册接入点弹窗应包含告警通知三选一字段")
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
		`<form class="endpoint-select-form" method="get" action="/jobs">`,
		`<option value="order-center" selected>order-center (2)</option>`,
		`<option value="billing-core">billing-core (1)</option>`,
		`https://gw.order.internal`,
		`k_order`,
		`5000ms`,
		"close-unpaid-orders",
		"manual-sync-sku",
		"同步 200",
		"异步 202",
		`class="btn btn-small" type="submit">触发</button>`,
		`data-open-dialog="job-create-dialog"`,
		`<dialog class="modal-dialog modal-wide" id="job-create-dialog"`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("任务定义页面缺少 %q", want)
		}
	}
	if strings.Contains(body, `class="tab is-active"`) {
		t.Fatal("任务定义页不应再渲染横向接入点 Tab")
	}
	if strings.Contains(body, "daily-reconcile") {
		t.Fatal("按接入点筛选后不应展示其他接入点的任务")
	}
	if !strings.Contains(body, `<option value="order-center" selected>`) {
		t.Fatal("新建任务表单应默认选中当前接入点")
	}

	t.Run("切换接入点下拉仅展示该接入点任务", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/jobs?project_id=billing-core", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		body := rec.Body.String()
		if !strings.Contains(body, "daily-reconcile") {
			t.Fatal("应展示 billing-core 的任务")
		}
		// 下拉选择器包含所有接入点选项，任务表格仅展示当前选中接入点的任务。
		tableStart := strings.Index(body, `id="jobs-table"`)
		if tableStart < 0 {
			t.Fatal("缺少 jobs-table 区域")
		}
		if strings.Contains(body[tableStart:], `<div class="cell-main">close-unpaid-orders</div>`) {
			t.Fatal("不应展示 order-center 的任务")
		}
		if !strings.Contains(body, `class="endpoint-select-form" method="get" action="/jobs"`) {
			t.Fatal("应渲染接入点下拉选择器表单")
		}
		if !strings.Contains(body, `<option value="order-center">order-center (2)</option>`) ||
			!strings.Contains(body, `<option value="billing-core" selected>billing-core (1)</option>`) {
			t.Fatal("接入点下拉应包含全部接入点并选中当前项目")
		}
		if !strings.Contains(body, `<option value="billing-core" selected>billing-core (1)</option>`) {
			t.Fatal("billing-core 应处于下拉选中态")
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
		`<span class="filter-select-label">按接入点筛选</span>`,
		"run-1",
		"tr_1",
		"投递明细",
		"Attempt #1",
		"Attempt #2",
		"RETRYABLE_ERR",
		"HTTP 200",
		`<th>状态</th>`,
		`<th>任务</th>`,
		`<th>接入点</th>`,
		`<th>Run ID</th>`,
		`<th>尝试 / HTTP</th>`,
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
	router := NewHandler(&fakeAuthAPI{authErr: auth.ErrUnauthorized}, &fakeUserAPI{}, &fakeRoleAPI{}, &fakeMenuAPI{}, &fakeSchedulerAPI{}, &fakeSchedulerAPI{}, &fakeSchedulerAPI{}, &fakeAuditAPI{}, renderer).Routes()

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
