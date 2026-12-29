package httpadmin

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/lize-y/x1ayu_job/internal/domain/alert"
	"github.com/lize-y/x1ayu_job/internal/domain/audit"
	"github.com/lize-y/x1ayu_job/internal/domain/auth"
	"github.com/lize-y/x1ayu_job/internal/domain/perm"
	"github.com/lize-y/x1ayu_job/internal/domain/scheduler"
)

// fakeAuditQueryAPI 为审计日志查询的最小测试替身。
type fakeAuditQueryAPI struct {
	logs        []audit.Log
	err         error
	lastFilter  audit.Filter
	queryCalls  int
	recordCalls int
	entries     []audit.Entry
}

func (f *fakeAuditQueryAPI) Record(_ context.Context, entry audit.Entry) error {
	f.recordCalls++
	f.entries = append(f.entries, entry)
	return nil
}

func (f *fakeAuditQueryAPI) List(_ context.Context, filter audit.Filter) ([]audit.Log, error) {
	f.queryCalls++
	f.lastFilter = filter
	if f.err != nil {
		return nil, f.err
	}
	return append([]audit.Log(nil), f.logs...), nil
}

// fakeAlertsPageAPI 为告警配置页面的最小测试替身。
type fakeAlertsPageAPI struct {
	cfg       alert.Settings
	lastSaved alert.UpdateAlertSettingsParams
	saveErr   error
	testErr   error
	testCalls int
}

func (f *fakeAlertsPageAPI) Get(_ context.Context) (alert.Settings, error) {
	return f.cfg, nil
}

func (f *fakeAlertsPageAPI) Update(_ context.Context, params alert.UpdateAlertSettingsParams) (alert.Settings, error) {
	if f.saveErr != nil {
		return alert.Settings{}, f.saveErr
	}
	f.lastSaved = params
	f.cfg.Enabled = params.Enabled
	f.cfg.NotifyOnDead = params.NotifyOnDead
	f.cfg.NotifyOnLeaseExpired = params.NotifyOnLeaseExpired
	f.cfg.NotifyOnConsecutiveFail = params.NotifyOnConsecutiveFail
	f.cfg.NotifyOnDBError = params.NotifyOnDBError
	f.cfg.AggEnabled = params.AggEnabled
	f.cfg.AggWindowSec = params.AggWindowSec
	f.cfg.BackoffBaseSec = params.BackoffBaseSec
	f.cfg.BackoffMaxSec = params.BackoffMaxSec
	f.cfg.BackoffResetSec = params.BackoffResetSec
	return f.cfg, nil
}

func (f *fakeAlertsPageAPI) SendTestAlert(_ context.Context) error {
	f.testCalls++
	return f.testErr
}

func newAuditTestRouter(t *testing.T, authSvc *fakeAuthAPI, auditSvc *fakeAuditQueryAPI, alertSvc AlertAPI) http.Handler {
	t.Helper()
	renderer, err := NewRenderer()
	if err != nil {
		t.Fatalf("NewRenderer 返回错误: %v", err)
	}
	handler := NewHandler(authSvc, &fakeUserAPI{}, &fakeRoleAPI{}, &fakeMenuAPI{}, &fakeSchedulerAPI{}, &fakeSchedulerAPI{}, &fakeSchedulerAPI{}, auditSvc, renderer)
	if alertSvc != nil {
		handler.WithAlerts(alertSvc)
	}
	return handler.Routes()
}

func TestAuditPagePermissionAndList(t *testing.T) {
	t.Parallel()

	t.Run("无 audit:read 权限返回 403 且不查询日志", func(t *testing.T) {
		t.Parallel()
		auditSvc := &fakeAuditQueryAPI{}
		router := newAuditTestRouter(t, &fakeAuthAPI{session: testSession(), allowed: false}, auditSvc, nil)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/audit", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusForbidden {
			t.Fatalf("状态码 = %d，期望 403", rec.Code)
		}
		if auditSvc.queryCalls != 0 {
			t.Fatal("无权限时不应查询审计日志")
		}
	})

	t.Run("有 audit:read 权限渲染表格与筛选条件", func(t *testing.T) {
		t.Parallel()
		created := time.Date(2026, 12, 26, 14, 35, 12, 0, time.UTC)
		auditSvc := &fakeAuditQueryAPI{logs: []audit.Log{{
			ID:            1,
			ActorUsername: "admin",
			Action:        "endpoint.toggle",
			TargetType:    "endpoint",
			TargetID:      "order-center",
			Detail:        map[string]any{"status": "DISABLED", "secret": "must-not-leak"},
			TraceID:       "tr_91ab02f1",
			CreatedAt:     created,
		}}}
		authSvc := &fakeAuthAPI{
			session: testSession(),
			allowed: true,
			perms:   map[string]bool{perm.AuditRead: true},
		}
		router := newAuditTestRouter(t, authSvc, auditSvc, nil)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/audit?action=endpoint.toggle&q=admin", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		for _, want := range []string{
			"<!doctype html>",
			"审计日志",
			"14:35:12",
			"admin",
			"endpoint.toggle",
			"order-center",
			"status=DISABLED",
			"tr_91ab02f1",
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("审计日志页面缺少 %q", want)
			}
		}
		if strings.Contains(body, "must-not-leak") {
			t.Fatal("审计摘要不得展示敏感字段")
		}
		if auditSvc.queryCalls != 1 {
			t.Fatalf("审计查询次数 = %d，期望 1", auditSvc.queryCalls)
		}
		if auditSvc.lastFilter.Action != "endpoint.toggle" || auditSvc.lastFilter.Keyword != "admin" {
			t.Fatalf("审计查询筛选条件异常: %+v", auditSvc.lastFilter)
		}
		if !strings.Contains(body, `hx-get="/audit"`) || !strings.Contains(body, `id="audit-table"`) {
			t.Fatal("审计页面应支持 htmx 局部筛选")
		}
	})

	t.Run("HX 请求返回 audit_table 局部片段", func(t *testing.T) {
		t.Parallel()
		auditSvc := &fakeAuditQueryAPI{logs: []audit.Log{{
			ID:            2,
			ActorUsername: "ops_li",
			Action:        "run.replay",
			TargetType:    "job_run",
			TargetID:      "run_01jf99a4",
			TraceID:       "tr_88c1e044",
			CreatedAt:     time.Date(2026, 12, 26, 14, 28, 4, 0, time.UTC),
		}}}
		authSvc := &fakeAuthAPI{
			session: testSession(),
			allowed: true,
			perms:   map[string]bool{perm.AuditRead: true},
		}
		router := newAuditTestRouter(t, authSvc, auditSvc, nil)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/audit", http.NoBody)
		req.Header.Set("HX-Request", "true")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		body := rec.Body.String()
		if strings.Contains(body, "<!doctype html>") {
			t.Fatal("HX 请求应返回局部片段")
		}
		for _, want := range []string{`id="audit-table"`, "ops_li", "run.replay", "run_01jf99a4"} {
			if !strings.Contains(body, want) {
				t.Fatalf("审计片段缺少 %q", want)
			}
		}
	})

	t.Run("审计查询失败返回 500", func(t *testing.T) {
		t.Parallel()
		auditSvc := &fakeAuditQueryAPI{err: errors.New("查询失败")}
		authSvc := &fakeAuthAPI{
			session: testSession(),
			allowed: true,
			perms:   map[string]bool{perm.AuditRead: true},
		}
		router := newAuditTestRouter(t, authSvc, auditSvc, nil)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v1/audit", http.NoBody)
		req.Header.Set("Accept", "application/json")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("状态码 = %d，期望 500", rec.Code)
		}
	})
}

func TestAlertsPageEmptyStateAndPermissions(t *testing.T) {
	t.Parallel()

	t.Run("未注入告警存储时展示默认空态", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{
			session: testSession(),
			allowed: true,
			perms:   map[string]bool{perm.SystemManage: true},
		}
		router := newAuditTestRouter(t, authSvc, &fakeAuditQueryAPI{}, nil)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/alerts", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200", rec.Code)
		}
		body := rec.Body.String()
		for _, want := range []string{
			"<!doctype html>",
			"告警配置",
			"全局钉钉机器人",
			"Webhook URL",
			"加签 Secret",
			"触发事件",
			"任务进入死信",
			"任务执行超时",
			"接入点连续失败",
			"数据库异常（DB_ERROR）",
			"聚合与指数退避",
			"聚合窗口（秒）",
			"基础退避（秒）",
			"最大退避（秒）",
			"退避重置窗口（秒）",
			"DINGTALK_WEBHOOK_URL",
			"DINGTALK_SECRET",
			"未配置全局钉钉告警",
			`class="nav-link is-active" href="/alerts"`,
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("告警配置页缺少 %q", want)
			}
		}
		for _, notWant := range []string{`class="switch`, `data-submit-alerts=`, `name="webhook_url"`, `name="secret"`} {
			if strings.Contains(body, notWant) {
				t.Fatalf("未注入存储时不应渲染可操作控件或凭证输入框 %q", notWant)
			}
		}
	})

	t.Run("alert:read 也可访问告警配置页但不能编辑", func(t *testing.T) {
		t.Parallel()
		alertSvc := &fakeAlertsPageAPI{cfg: alert.Settings{
			Enabled:                 true,
			WebhookURL:              "https://oapi.dingtalk.com/robot/send?access_token=secret-token",
			Secret:                  "SEC-secret-value",
			NotifyOnDead:            true,
			NotifyOnLeaseExpired:    true,
			NotifyOnConsecutiveFail: false,
			NotifyOnDBError:         true,
			AggEnabled:              true,
			AggWindowSec:            20,
			BackoffBaseSec:          60,
			BackoffMaxSec:           1800,
			BackoffResetSec:         1800,
		}}
		authSvc := &fakeAuthAPI{
			session: testSession(),
			allowed: true,
			perms:   map[string]bool{perm.AlertRead: true},
		}
		router := newAuditTestRouter(t, authSvc, &fakeAuditQueryAPI{}, alertSvc)

		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/alerts", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		for _, want := range []string{
			"已启用",
			"https://oapi.dingtalk.com/***",
			"已配置（脱敏）",
			"DINGTALK_WEBHOOK_URL",
			"DINGTALK_SECRET",
			`name="event_db_error"`,
			`name="agg_enabled"`,
			`name="agg_window_sec"`,
			`name="backoff_base_sec"`,
			`name="backoff_max_sec"`,
			`name="backoff_reset_sec"`,
			`value="20"`,
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("告警配置页缺少 %q", want)
			}
		}
		for _, notWant := range []string{
			`class="switch`, `data-submit-alerts=`, `name="webhook_url"`, `name="secret"`,
			"secret-token", "SEC-secret-value",
		} {
			if strings.Contains(body, notWant) {
				t.Fatalf("告警配置页不应渲染 %q", notWant)
			}
		}
	})

	t.Run("无 alert:read 与 system:manage 权限返回 403", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{session: testSession(), allowed: false}
		router := newAuditTestRouter(t, authSvc, &fakeAuditQueryAPI{}, &fakeAlertsPageAPI{})

		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/alerts", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusForbidden {
			t.Fatalf("状态码 = %d，期望 403", rec.Code)
		}
	})
}

func TestAlertsSubmitCSRFAuditAndTest(t *testing.T) {
	t.Parallel()

	newAlertsRouter := func(allowed bool, alertSvc *fakeAlertsPageAPI, auditSvc *fakeAuditQueryAPI) http.Handler {
		authSvc := &fakeAuthAPI{
			session: testSession(),
			allowed: allowed,
			perms:   map[string]bool{perm.SystemManage: true, perm.AuditRead: true},
		}
		return newAuditTestRouter(t, authSvc, auditSvc, alertSvc)
	}

	t.Run("缺少 CSRF 的保存请求被拦截", func(t *testing.T) {
		t.Parallel()
		alertSvc := &fakeAlertsPageAPI{}
		router := newAlertsRouter(true, alertSvc, &fakeAuditQueryAPI{})
		form := url.Values{"enabled": {"true"}, "agg_window_sec": {"30"}}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/alerts", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusForbidden {
			t.Fatalf("状态码 = %d，期望 403", rec.Code)
		}
		if alertSvc.lastSaved.AggWindowSec != 0 || alertSvc.lastSaved.Enabled {
			t.Fatal("CSRF 校验失败时不应保存告警配置")
		}
	})

	t.Run("HX 保存告警配置写入脱敏审计", func(t *testing.T) {
		t.Parallel()
		alertSvc := &fakeAlertsPageAPI{}
		auditSvc := &fakeAuditQueryAPI{}
		router := newAlertsRouter(true, alertSvc, auditSvc)

		form := url.Values{
			"_csrf":             {"csrf-ok"},
			"dialog_mode":       {"save"},
			"enabled":           {"true"},
			"event_dead":        {"true"},
			"event_timeout":     {"true"},
			"event_endpoint":    {"false"},
			"event_db_error":    {"true"},
			"agg_enabled":       {"true"},
			"agg_window_sec":    {"20"},
			"backoff_base_sec":  {"30"},
			"backoff_max_sec":   {"600"},
			"backoff_reset_sec": {"900"},
		}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/alerts", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("HX-Request", "true")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "告警配置已保存") {
			t.Fatalf("保存响应缺少成功提示: %s", rec.Body.String())
		}
		saved := alertSvc.lastSaved
		if !saved.Enabled || !saved.NotifyOnDead || !saved.NotifyOnLeaseExpired || saved.NotifyOnConsecutiveFail ||
			!saved.NotifyOnDBError || !saved.AggEnabled || saved.AggWindowSec != 20 ||
			saved.BackoffBaseSec != 30 || saved.BackoffMaxSec != 600 || saved.BackoffResetSec != 900 {
			t.Fatalf("保存告警配置入参异常: %+v", saved)
		}
		if auditSvc.recordCalls != 1 {
			t.Fatalf("审计写入次数 = %d，期望 1", auditSvc.recordCalls)
		}
		if len(auditSvc.entries) != 1 {
			t.Fatalf("审计记录数 = %d，期望 1", len(auditSvc.entries))
		}
		entry := auditSvc.entries[0]
		if entry.Action != "alert.update" || entry.TargetType != "alert" || entry.TargetID != "global_dingtalk" {
			t.Fatalf("审计内容异常: %+v", entry)
		}
		if _, ok := entry.Detail["agg_window_sec"]; !ok {
			t.Fatalf("审计详情缺少聚合退避字段: %+v", entry.Detail)
		}
		for _, forbidden := range []string{"webhook_url", "secret", "password", "token"} {
			if _, ok := entry.Detail[forbidden]; ok {
				t.Fatalf("审计详情不应包含敏感字段 %q: %+v", forbidden, entry.Detail)
			}
		}
	})

	t.Run("空值退避参数回退默认值", func(t *testing.T) {
		t.Parallel()
		alertSvc := &fakeAlertsPageAPI{}
		router := newAlertsRouter(true, alertSvc, &fakeAuditQueryAPI{})
		form := url.Values{
			"_csrf":             {"csrf-ok"},
			"dialog_mode":       {"save"},
			"enabled":           {"true"},
			"event_dead":        {"true"},
			"agg_enabled":       {"true"},
			"agg_window_sec":    {""},
			"backoff_base_sec":  {""},
			"backoff_max_sec":   {""},
			"backoff_reset_sec": {""},
		}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/alerts", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("HX-Request", "true")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		defaults := alert.DefaultPolicy()
		saved := alertSvc.lastSaved
		if rec.Code != http.StatusOK || saved.AggWindowSec != defaults.AggWindowSec ||
			saved.BackoffBaseSec != defaults.BackoffBaseSec || saved.BackoffMaxSec != defaults.BackoffMaxSec ||
			saved.BackoffResetSec != defaults.BackoffResetSec {
			t.Fatalf("空值应回退默认策略: code=%d saved=%+v", rec.Code, saved)
		}
	})

	t.Run("策略参数非法返回友好错误提示且不写审计", func(t *testing.T) {
		t.Parallel()
		alertSvc := &fakeAlertsPageAPI{saveErr: fmt.Errorf("%w: agg_window_sec 必须在 0~300 秒之间", alert.ErrInvalidPolicy)}
		auditSvc := &fakeAuditQueryAPI{}
		router := newAlertsRouter(true, alertSvc, auditSvc)
		form := url.Values{
			"_csrf":          {"csrf-ok"},
			"dialog_mode":    {"save"},
			"enabled":        {"true"},
			"agg_window_sec": {"999"},
		}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/alerts", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("HX-Request", "true")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		body := rec.Body.String()
		if !strings.Contains(body, "告警策略参数不合法") || !strings.Contains(body, "alert-error") {
			t.Fatalf("策略非法时应渲染友好错误提示: code=%d body=%s", rec.Code, body)
		}
		if auditSvc.recordCalls != 0 {
			t.Fatal("策略非法时不应写入审计日志")
		}
	})

	t.Run("发送测试告警", func(t *testing.T) {
		t.Parallel()
		alertSvc := &fakeAlertsPageAPI{}
		router := newAlertsRouter(true, alertSvc, &fakeAuditQueryAPI{})
		form := url.Values{"_csrf": {"csrf-ok"}, "dialog_mode": {"test"}}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/alerts", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("HX-Request", "true")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200", rec.Code)
		}
		if alertSvc.testCalls != 1 {
			t.Fatalf("SendTestAlert 调用次数 = %d，期望 1", alertSvc.testCalls)
		}
		if !strings.Contains(rec.Body.String(), "测试告警已发送") {
			t.Fatalf("测试发送响应缺少提示: %s", rec.Body.String())
		}
	})

	t.Run("无 system:manage 权限提交告警返回 403", func(t *testing.T) {
		t.Parallel()
		alertSvc := &fakeAlertsPageAPI{}
		router := newAlertsRouter(false, alertSvc, &fakeAuditQueryAPI{})
		form := url.Values{"_csrf": {"csrf-ok"}, "dialog_mode": {"save"}}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/alerts", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusForbidden {
			t.Fatalf("状态码 = %d，期望 403", rec.Code)
		}
	})

	t.Run("未注入告警存储时提交返回 503", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{
			session: testSession(),
			allowed: true,
			perms:   map[string]bool{perm.SystemManage: true},
		}
		router := newAuditTestRouter(t, authSvc, &fakeAuditQueryAPI{}, nil)
		form := url.Values{"_csrf": {"csrf-ok"}, "dialog_mode": {"save"}, "enabled": {"true"}}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/alerts", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("HX-Request", "true")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "告警配置服务暂不可用") {
			t.Fatalf("未注入存储时响应异常: code=%d body=%s", rec.Code, rec.Body.String())
		}
	})
}

func TestMenusTreeTableAndDialogs(t *testing.T) {
	t.Parallel()

	parentID := int64(10)
	menusPage := MenusPage{
		BasePage: BasePage{Title: "菜单权限", User: auth.SessionUser{ID: 1, Username: "admin"}, CSRFToken: "csrf-ok", Permissions: map[string]bool{perm.MenuRead: true, perm.MenuWrite: true}},
		Menus: []auth.Menu{
			{
				ID: 10, Name: "调度中心", Type: auth.MenuTypeMenu, PermCode: "scheduler:manage",
				Children: []auth.Menu{
					{ID: 11, ParentID: &parentID, Name: "接入点管理", Type: auth.MenuTypeMenu, PermCode: perm.EndpointRead, Path: "/endpoints",
						Children: []auth.Menu{{ID: 12, Name: "创建/编辑接入点", Type: auth.MenuTypeButton, PermCode: perm.EndpointWrite}}},
				},
			},
		},
	}
	renderer, err := NewRenderer()
	if err != nil {
		t.Fatalf("NewRenderer 返回错误: %v", err)
	}
	rec := httptest.NewRecorder()
	if err := renderer.Render(rec, "menus", "", http.StatusOK, menusPage); err != nil {
		t.Fatalf("渲染菜单树表格失败: %v", err)
	}
	body := rec.Body.String()
	for _, want := range []string{
		`<table class="table tree-table" data-tree-table>`,
		`<th>菜单 / 按钮层级</th>`,
		`<th>类型</th>`,
		`<th>权限码</th>`,
		`<th>路由路径</th>`,
		`<th class="col-actions">操作</th>`,
		`data-tree-id="10" data-tree-parent="" data-tree-depth="0" data-tree-has-children="true"`,
		`data-tree-id="11" data-tree-parent="10" data-tree-depth="1" data-tree-has-children="true"`,
		`data-tree-id="12" data-tree-parent="11" data-tree-depth="2"`,
		`data-tree-toggle="10"`,
		`data-tree-toggle="11"`,
		`class="tree-guide"`,
		`data-tree-toggle-all`,
		`全部折叠`,
		`data-open-dialog="menu-create-dialog"`,
		`data-parent-id="10"`,
		`<dialog class="modal-dialog" id="menu-create-dialog"`,
		`hx-post="/menus"`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("菜单权限页缺少 %q", want)
		}
	}
	if strings.Contains(body, "<ul class=\"tree\">") {
		t.Fatal("菜单权限应升级为标准树形表格，不应再渲染旧 ul 树")
	}
}

func TestRefreshAndNewDialogsAcrossPages(t *testing.T) {
	t.Parallel()

	schedulerSvc := &fakeSchedulerAPI{
		endpoints: []scheduler.ProjectEndpoint{{ID: 1, ProjectID: "order-center", Name: "订单中心", BaseURL: "https://gw.order.internal", ActiveKeyID: "k_order", HTTPTimeoutMS: 5000, Status: scheduler.EndpointStatusActive}},
		jobs:      []scheduler.JobDefinition{{ID: 1, ProjectID: "order-center", JobKey: "j1", Name: "任务一", TargetPath: "/jobs/j1", HTTPMethod: scheduler.HTTPMethodPost, ScheduleType: scheduler.ScheduleTypeCron, CronExpr: "*/5 * * * *", Status: scheduler.JobStatusEnabled}},
	}
	authSvc := &fakeAuthAPI{
		session: testSession(),
		allowed: true,
		perms: map[string]bool{
			perm.UserRead: true, perm.UserWrite: true,
			perm.RoleRead: true, perm.RoleWrite: true,
			perm.MenuRead: true, perm.MenuWrite: true,
			perm.EndpointRead: true, perm.EndpointWrite: true,
			perm.JobRead: true, perm.JobWrite: true, perm.JobTrigger: true,
		},
	}
	renderer, err := NewRenderer()
	if err != nil {
		t.Fatalf("NewRenderer 返回错误: %v", err)
	}
	userSvc := &fakeUserAPI{users: []auth.User{{ID: 1, Username: "admin", DisplayName: "超级管理员", Status: auth.StatusActive, Roles: []auth.Role{{ID: 1, Code: "super_admin", Name: "超级管理员"}}}}}
	roleSvc := &fakeRoleAPI{roles: []auth.Role{{ID: 1, Code: "super_admin", Name: "超级管理员", Status: auth.StatusActive, MenuIDs: []int64{1, 2}}}}
	menuSvc := &fakeMenuAPI{menus: []auth.Menu{{ID: 1, Name: "系统管理", Type: auth.MenuTypeMenu, PermCode: perm.SystemManage}}, trees: []auth.Menu{{ID: 1, Name: "系统管理", Type: auth.MenuTypeMenu, PermCode: perm.SystemManage}}}
	router := NewHandler(authSvc, userSvc, roleSvc, menuSvc, schedulerSvc, schedulerSvc, schedulerSvc, &fakeAuditAPI{}, renderer).Routes()

	cases := []struct {
		path  string
		wants []string
	}{
		{path: "/users", wants: []string{
			`<dialog class="modal-dialog" id="user-create-dialog"`,
			`hx-post="/users"`,
			`<th>用户名</th>`, `<th>姓名</th>`, `<th>角色</th>`, `<th>状态</th>`, `<th>最近登录</th>`, `<th class="col-actions">操作</th>`,
			`id="user-roles-1"`,
			`data-open-dialog="user-create-dialog"`,
			`class="role-option"`,
			`hx-post="/users/1/roles"`,
		}},
		{path: "/roles", wants: []string{
			`<dialog class="modal-dialog" id="role-create-dialog"`,
			`hx-post="/roles"`,
			`<th>角色编码</th>`, `<th>名称</th>`, `<th>权限数</th>`, `<th>状态</th>`, `<th class="col-actions">操作</th>`,
			`id="role-menus-1"`,
			`配置角色权限 · super_admin`,
			`hx-post="/roles/1/menus"`,
			`class="perm-tree"`,
			`保存权限`,
		}},
		{path: "/endpoints", wants: []string{
			`<dialog class="modal-dialog modal-wide" id="endpoint-create-dialog"`,
			`hx-post="/endpoints"`,
			`<th>接入点</th>`, `<th>网关地址</th>`, `<th>主 Key</th>`, `<th>任务数</th>`, `<th>状态</th>`, `<th class="col-actions">操作</th>`,
			`data-open-dialog="endpoint-create-dialog"`,
			`class="btn btn-secondary btn-small" href="/jobs?project_id=order-center">任务</a>`,
			`>密钥</button>`,
			`>停用</button>`,
			`告警通知`,
		}},
		{path: "/jobs?project_id=order-center", wants: []string{
			`<dialog class="modal-dialog modal-wide" id="job-create-dialog"`,
			`hx-post="/jobs"`,
			`<th>任务</th>`, `<th>调度周期</th>`, `<th>模式</th>`, `<th>启停</th>`, `<th class="col-actions">操作</th>`,
			`data-open-dialog="job-create-dialog"`,
			`endpoint-select-form`,
			`panel-info-compact`,
			`>编辑</button>`,
			`>触发</button>`,
		}},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.path, func(t *testing.T) {
			t.Parallel()
			req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, tc.path, http.NoBody)
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("路径 %s 状态码 = %d，期望 200，响应体=%s", tc.path, rec.Code, rec.Body.String())
			}
			body := rec.Body.String()
			for _, want := range tc.wants {
				if !strings.Contains(body, want) {
					t.Fatalf("路径 %s 页面缺少 %q", tc.path, want)
				}
			}
			if strings.Contains(body, `<details class="card"`) {
				t.Fatalf("路径 %s 不应再渲染旧的 details 折叠表单", tc.path)
			}
			if strings.Contains(body, `class="page-subtitle"`) && tc.path != "/" {
				t.Fatalf("路径 %s 不应再渲染标题下方批注 subtitle", tc.path)
			}
		})
	}
}

func TestDashboardAndTablesAlignedColumns(t *testing.T) {
	t.Parallel()

	schedulerSvc := &fakeSchedulerAPI{
		runs: []scheduler.JobRun{{ID: 1, RunID: "run-1", ProjectID: "order-center", JobKey: "daily-invoice", Status: scheduler.RunStatusSucceeded, Attempt: 1, MaxRetries: 3}},
	}
	authSvc := &fakeAuthAPI{session: testSession(), allowed: true, perms: map[string]bool{perm.RunRead: true}}
	router := newPrimerTestRouter(t, authSvc, schedulerSvc)

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", http.NoBody)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	body := rec.Body.String()
	for _, want := range []string{
		`<th>状态</th>`, `<th>任务</th>`, `<th>接入点</th>`, `<th>结果</th>`, `<th class="col-time">时间</th>`,
		`daily-invoice`,
		`<span class="chip">order-center</span>`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("概览页面缺少 %q", want)
		}
	}
	if strings.Contains(body, `class="kpi-sub"`) {
		t.Fatal("KPI 卡片不应再渲染底部冗余说明行 kpi-sub")
	}
	if strings.Contains(body, `class="page-subtitle"`) {
		t.Fatal("概览页不应再渲染标题下方批注 subtitle")
	}
}
