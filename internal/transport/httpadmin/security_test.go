package httpadmin

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lize-y/x1ayu_job/internal/domain/auth"
	"github.com/lize-y/x1ayu_job/internal/domain/perm"
	"github.com/lize-y/x1ayu_job/internal/platform/ipallow"
	"github.com/lize-y/x1ayu_job/internal/platform/observability"
)

// fakeIPAllowlistAPI 为安全配置处理器的最小测试替身，使用真实解析器规范化白名单。
type fakeIPAllowlistAPI struct {
	mu sync.Mutex

	view      ipallow.View
	clientIP  netip.Addr
	getErr    error
	updateErr error

	updateCalls    int
	updateInput    ipallow.Policy
	updateClientIP netip.Addr
	updatedAt      time.Time
}

func (f *fakeIPAllowlistAPI) ClientIP(_ *http.Request) netip.Addr {
	return f.clientIP
}

func (f *fakeIPAllowlistAPI) GetView(_ context.Context, currentClientIP string) (ipallow.View, error) {
	if f.getErr != nil {
		return ipallow.View{}, f.getErr
	}
	view := f.view
	view.CurrentClientIP = currentClientIP
	return view, nil
}

func (f *fakeIPAllowlistAPI) Update(_ context.Context, input ipallow.Policy, currentClientIP netip.Addr) (ipallow.Policy, time.Time, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updateCalls++
	f.updateInput = input
	f.updateClientIP = currentClientIP
	if f.updateErr != nil {
		return ipallow.Policy{}, time.Time{}, f.updateErr
	}
	_, adminNorm, err := ipallow.ParseEntries(input.AdminCIDRs)
	if err != nil {
		return ipallow.Policy{}, time.Time{}, fmt.Errorf("管理台白名单格式错误: %w", err)
	}
	_, metricsNorm, err := ipallow.ParseEntries(input.MetricsCIDRs)
	if err != nil {
		return ipallow.Policy{}, time.Time{}, fmt.Errorf("/metrics 白名单格式错误: %w", err)
	}
	updated := ipallow.Policy{
		AdminEnabled:   input.AdminEnabled,
		AdminCIDRs:     adminNorm,
		MetricsEnabled: input.MetricsEnabled,
		MetricsCIDRs:   metricsNorm,
	}
	updatedAt := f.updatedAt
	if updatedAt.IsZero() {
		updatedAt = time.Date(2026, 12, 29, 8, 0, 0, 0, time.UTC)
	}
	f.view.AdminEnabled = updated.AdminEnabled
	f.view.AdminCIDRs = append([]string(nil), updated.AdminCIDRs...)
	f.view.MetricsEnabled = updated.MetricsEnabled
	f.view.MetricsCIDRs = append([]string(nil), updated.MetricsCIDRs...)
	f.view.UpdatedAt = updatedAt
	return updated, updatedAt, nil
}

func newSecurityTestRouter(t *testing.T, authSvc *fakeAuthAPI, ipSvc IPAllowlistAPI) (http.Handler, *fakeAuditAPI) {
	t.Helper()
	renderer, err := NewRenderer()
	if err != nil {
		t.Fatalf("NewRenderer 返回错误: %v", err)
	}
	auditSvc := &fakeAuditAPI{}
	handler := NewHandler(authSvc, &fakeUserAPI{}, &fakeRoleAPI{}, &fakeMenuAPI{}, &fakeSchedulerAPI{}, &fakeSchedulerAPI{}, &fakeSchedulerAPI{}, auditSvc, renderer)
	if ipSvc != nil {
		handler.SetIPAllowlist(ipSvc)
	}
	router := observability.TraceWithLogger(slog.New(slog.NewJSONHandler(io.Discard, nil)), handler.Routes())
	return router, auditSvc
}

func securityTestView() ipallow.View {
	return ipallow.View{
		AdminEnabled:      true,
		AdminCIDRs:        []string{"203.0.113.9", "198.51.100.0/24"},
		MetricsEnabled:    false,
		MetricsCIDRs:      []string{"10.0.0.0/8"},
		BuiltinLocalCIDRs: []string{"127.0.0.0/8", "10.1.2.3"},
		TrustedProxies:    []string{"192.0.2.10"},
		BypassEnabled:     false,
		UpdatedAt:         time.Date(2026, 12, 29, 8, 0, 0, 0, time.UTC),
	}
}

func TestSecurityRoutesRBACAndUnauthorized(t *testing.T) {
	t.Parallel()

	t.Run("未登录访问 API 返回 401", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{authErr: auth.ErrUnauthorized}
		router, _ := newSecurityTestRouter(t, authSvc, &fakeIPAllowlistAPI{})
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v1/security/ip-allowlist", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("状态码 = %d，期望 401", rec.Code)
		}
	})

	t.Run("GET API 需要 SecurityRead 权限", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{session: testSession(), allowed: false}
		ipSvc := &fakeIPAllowlistAPI{view: securityTestView()}
		router, _ := newSecurityTestRouter(t, authSvc, ipSvc)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v1/security/ip-allowlist", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("状态码 = %d，期望 403", rec.Code)
		}
		if authSvc.gotPermCode != perm.SecurityRead {
			t.Fatalf("校验权限码 = %q，期望 %q", authSvc.gotPermCode, perm.SecurityRead)
		}
	})

	t.Run("POST API 需要 SecurityWrite 权限", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{session: testSession(), allowed: false}
		ipSvc := &fakeIPAllowlistAPI{view: securityTestView()}
		router, auditSvc := newSecurityTestRouter(t, authSvc, ipSvc)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/security/ip-allowlist",
			strings.NewReader(`{"admin_enabled":true}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("状态码 = %d，期望 403", rec.Code)
		}
		if authSvc.gotPermCode != perm.SecurityWrite {
			t.Fatalf("校验权限码 = %q，期望 %q", authSvc.gotPermCode, perm.SecurityWrite)
		}
		if ipSvc.updateCalls != 0 || len(auditSvc.snapshot()) != 0 {
			t.Fatal("无权限时不应更新配置或写入审计")
		}
	})

	t.Run("安全配置页面无权限返回 403", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{session: testSession(), allowed: false}
		router, _ := newSecurityTestRouter(t, authSvc, &fakeIPAllowlistAPI{view: securityTestView()})
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/security", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("状态码 = %d，期望 403", rec.Code)
		}
	})

	t.Run("安全配置提交无权限返回 403", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{session: testSession(), allowed: false}
		ipSvc := &fakeIPAllowlistAPI{view: securityTestView()}
		router, auditSvc := newSecurityTestRouter(t, authSvc, ipSvc)
		form := url.Values{"_csrf": {"csrf-ok"}, "admin_enabled": {"true"}}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/security", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("状态码 = %d，期望 403", rec.Code)
		}
		if ipSvc.updateCalls != 0 || len(auditSvc.snapshot()) != 0 {
			t.Fatal("无权限时不应更新配置或写入审计")
		}
	})

	t.Run("system:manage 可访问安全配置页面", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{
			session: testSession(),
			allowed: true,
			perms:   map[string]bool{perm.SystemManage: true},
		}
		router, _ := newSecurityTestRouter(t, authSvc, &fakeIPAllowlistAPI{view: securityTestView()})
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/security", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
	})
}

func TestGetIPAllowlistReturnsView(t *testing.T) {
	t.Parallel()

	authSvc := &fakeAuthAPI{
		session: testSession(),
		allowed: true,
		perms:   map[string]bool{perm.SecurityRead: true},
	}
	ipSvc := &fakeIPAllowlistAPI{
		view:     securityTestView(),
		clientIP: netip.MustParseAddr("203.0.113.9"),
	}
	router, _ := newSecurityTestRouter(t, authSvc, ipSvc)
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v1/security/ip-allowlist", http.NoBody)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, want := range []string{
		`"admin_enabled":true`,
		`"admin_cidrs":["203.0.113.9","198.51.100.0/24"]`,
		`"metrics_enabled":false`,
		`"metrics_cidrs":["10.0.0.0/8"]`,
		`"builtin_local_cidrs":["127.0.0.0/8","10.1.2.3"]`,
		`"trusted_proxies":["192.0.2.10"]`,
		`"bypass_enabled":false`,
		`"current_client_ip":"203.0.113.9"`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("响应体缺少 %q: %s", want, body)
		}
	}

	t.Run("未注入存储返回 500", func(t *testing.T) {
		t.Parallel()
		router, _ := newSecurityTestRouter(t, &fakeAuthAPI{session: testSession(), allowed: true}, nil)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v1/security/ip-allowlist", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("状态码 = %d，期望 500", rec.Code)
		}
	})
}

func TestUpdateIPAllowlistJSONFormAndAudit(t *testing.T) {
	t.Parallel()

	t.Run("JSON 更新多行与数组 CIDR 并写入审计", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{
			session: testSession(),
			allowed: true,
			perms:   map[string]bool{perm.SecurityWrite: true},
		}
		ipSvc := &fakeIPAllowlistAPI{
			view:     securityTestView(),
			clientIP: netip.MustParseAddr("203.0.113.9"),
		}
		router, auditSvc := newSecurityTestRouter(t, authSvc, ipSvc)
		body := `{
			"admin_enabled": true,
			"admin_cidrs": "203.0.113.9\n198.51.100.0/24",
			"metrics_enabled": true,
			"metrics_cidrs": ["10.0.0.0/8", "192.168.1.5"]
		}`
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/security/ip-allowlist", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		if ipSvc.updateCalls != 1 {
			t.Fatalf("Update 调用次数 = %d，期望 1", ipSvc.updateCalls)
		}
		if !ipSvc.updateInput.AdminEnabled || !ipSvc.updateInput.MetricsEnabled {
			t.Fatalf("更新入参开关异常: %+v", ipSvc.updateInput)
		}
		if ipSvc.updateClientIP != netip.MustParseAddr("203.0.113.9") {
			t.Fatalf("Update 客户端 IP = %v，期望 203.0.113.9", ipSvc.updateClientIP)
		}
		respBody := rec.Body.String()
		for _, want := range []string{
			`"admin_cidrs":["203.0.113.9","198.51.100.0/24"]`,
			`"metrics_cidrs":["10.0.0.0/8","192.168.1.5"]`,
			"安全配置已保存",
		} {
			if !strings.Contains(respBody, want) {
				t.Fatalf("响应体缺少 %q: %s", want, respBody)
			}
		}
		entries := auditSvc.snapshot()
		if len(entries) != 1 {
			t.Fatalf("审计记录数 = %d，期望 1", len(entries))
		}
		entry := entries[0]
		if entry.Action != "security.ip_allowlist.update" || entry.TargetType != "system_configs" || entry.TargetID != "security.ip_allowlist" {
			t.Fatalf("审计内容异常: %+v", entry)
		}
		detailRaw, _ := json.Marshal(entry.Detail)
		for _, want := range []string{`"admin_enabled":true`, `"metrics_enabled":true`, `"admin_cidrs":["203.0.113.9","198.51.100.0/24"]`} {
			if !strings.Contains(string(detailRaw), want) {
				t.Fatalf("审计详情缺少 %q: %s", want, string(detailRaw))
			}
		}
	})

	t.Run("form 提交逗号与换行多 IP 及 CIDR", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{
			session: testSession(),
			allowed: true,
			perms:   map[string]bool{perm.SecurityWrite: true},
		}
		ipSvc := &fakeIPAllowlistAPI{
			view:     securityTestView(),
			clientIP: netip.MustParseAddr("203.0.113.9"),
		}
		router, auditSvc := newSecurityTestRouter(t, authSvc, ipSvc)
		form := url.Values{
			"_csrf":           {"csrf-ok"},
			"admin_enabled":   {"on"},
			"admin_cidrs":     {"203.0.113.9, 198.51.100.0/24\n203.0.113.10"},
			"metrics_enabled": {"1"},
			"metrics_cidrs":   {"10.0.0.0/8\n192.168.1.5, 172.16.0.0/12"},
		}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/security/ip-allowlist", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		if ipSvc.updateCalls != 1 {
			t.Fatalf("Update 调用次数 = %d，期望 1", ipSvc.updateCalls)
		}
		input := ipSvc.updateInput
		if !input.AdminEnabled || !input.MetricsEnabled {
			t.Fatalf("表单开关解析异常: %+v", input)
		}
		respBody := rec.Body.String()
		for _, want := range []string{"203.0.113.9", "198.51.100.0/24", "203.0.113.10", "10.0.0.0/8", "192.168.1.5", "172.16.0.0/12"} {
			if !strings.Contains(respBody, want) {
				t.Fatalf("响应体缺少规范化条目 %q: %s", want, respBody)
			}
		}
		if len(auditSvc.snapshot()) != 1 {
			t.Fatal("表单保存成功后应写入一条审计记录")
		}
	})

	t.Run("非法 IP/CIDR 返回 400 且不写审计", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{
			session: testSession(),
			allowed: true,
			perms:   map[string]bool{perm.SecurityWrite: true},
		}
		ipSvc := &fakeIPAllowlistAPI{
			view:      securityTestView(),
			clientIP:  netip.MustParseAddr("203.0.113.9"),
			updateErr: fmt.Errorf("管理台白名单格式错误: %w: \"not-an-ip\"", ipallow.ErrInvalidEntry),
		}
		router, auditSvc := newSecurityTestRouter(t, authSvc, ipSvc)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/security/ip-allowlist",
			strings.NewReader(`{"admin_enabled":false,"admin_cidrs":["not-an-ip"]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("状态码 = %d，期望 400，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		if !strings.Contains(body, "格式不合法") || !strings.Contains(body, "SECURITY_INVALID_INPUT") {
			t.Fatalf("响应体缺少清晰中文提示或错误码: %s", body)
		}
		if len(auditSvc.snapshot()) != 0 {
			t.Fatal("白名单格式非法时不应写入审计日志")
		}
	})

	t.Run("防自锁拦截返回 400 且不写审计", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{
			session: testSession(),
			allowed: true,
			perms:   map[string]bool{perm.SecurityWrite: true},
		}
		ipSvc := &fakeIPAllowlistAPI{
			view:      securityTestView(),
			clientIP:  netip.MustParseAddr("203.0.113.9"),
			updateErr: fmt.Errorf("%w（当前 IP: 203.0.113.9）", ipallow.ErrSelfLockout),
		}
		router, auditSvc := newSecurityTestRouter(t, authSvc, ipSvc)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/security/ip-allowlist",
			strings.NewReader(`{"admin_enabled":true,"admin_cidrs":["10.0.0.1"]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("状态码 = %d，期望 400，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		if !strings.Contains(body, "自锁") || !strings.Contains(body, "SECURITY_INVALID_INPUT") {
			t.Fatalf("响应体缺少防自锁中文提示: %s", body)
		}
		if len(auditSvc.snapshot()) != 0 {
			t.Fatal("防自锁拦截时不应写入审计日志")
		}
	})

	t.Run("缺少 CSRF 被拦截", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{
			session: testSession(),
			allowed: true,
			perms:   map[string]bool{perm.SecurityWrite: true},
		}
		ipSvc := &fakeIPAllowlistAPI{
			view:     securityTestView(),
			clientIP: netip.MustParseAddr("203.0.113.9"),
		}
		router, auditSvc := newSecurityTestRouter(t, authSvc, ipSvc)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/security/ip-allowlist",
			strings.NewReader(`{"admin_enabled":true}`))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("状态码 = %d，期望 403", rec.Code)
		}
		if ipSvc.updateCalls != 0 || len(auditSvc.snapshot()) != 0 {
			t.Fatal("CSRF 失败时不应更新配置或写入审计")
		}
	})
}

func TestSecurityPageRenderAndSubmit(t *testing.T) {
	t.Parallel()

	t.Run("页面渲染当前访问、本机放行与白名单开关文本框", func(t *testing.T) {
		t.Parallel()
		view := securityTestView()
		view.BypassEnabled = true
		ipSvc := &fakeIPAllowlistAPI{
			view:     view,
			clientIP: netip.MustParseAddr("203.0.113.9"),
		}
		authSvc := &fakeAuthAPI{
			session: testSession(),
			allowed: true,
			perms:   map[string]bool{perm.SecurityRead: true},
		}
		router, _ := newSecurityTestRouter(t, authSvc, ipSvc)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/security", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		for _, want := range []string{
			"<!doctype html>",
			"安全配置",
			"当前访问与内置放行",
			"203.0.113.9",
			"127.0.0.0/8",
			"10.1.2.3",
			"始终放行，不可删除",
			"192.0.2.10",
			"应急总闸",
			"IP_ALLOWLIST_BYPASS",
			"管理台访问白名单",
			`name="admin_enabled"`,
			`name="admin_cidrs"`,
			"/metrics 指标采集白名单",
			`name="metrics_enabled"`,
			`name="metrics_cidrs"`,
			"203.0.113.9\n198.51.100.0/24",
			"10.0.0.0/8",
			"回调接口",
			`class="nav-link is-active" href="/security"`,
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("安全配置页缺少 %q", want)
			}
		}
		for _, notWant := range []string{`class="switch`, `data-submit-security=`} {
			if strings.Contains(body, notWant) {
				t.Fatalf("只读页面不应渲染可编辑控件 %q", notWant)
			}
		}
		if !strings.Contains(body, `name="admin_cidrs" rows="6"`) || !strings.Contains(body, "disabled") {
			t.Fatal("只读页面应渲染禁用态多行文本框")
		}
	})

	t.Run("有写权限渲染开关与保存按钮", func(t *testing.T) {
		t.Parallel()
		ipSvc := &fakeIPAllowlistAPI{
			view:     securityTestView(),
			clientIP: netip.MustParseAddr("203.0.113.9"),
		}
		authSvc := &fakeAuthAPI{
			session: testSession(),
			allowed: true,
			perms:   map[string]bool{perm.SecurityWrite: true},
		}
		router, _ := newSecurityTestRouter(t, authSvc, ipSvc)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/security", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		body := rec.Body.String()
		for _, want := range []string{
			`data-submit-security="save"`,
			`class="switch is-on" data-security-toggle="admin_enabled"`,
			`class="switch" data-security-toggle="metrics_enabled"`,
			"防自锁保护",
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("可编辑安全配置页缺少 %q", want)
			}
		}
	})

	t.Run("HX 提交成功返回局部反馈并写入审计", func(t *testing.T) {
		t.Parallel()
		ipSvc := &fakeIPAllowlistAPI{
			view:     securityTestView(),
			clientIP: netip.MustParseAddr("203.0.113.9"),
		}
		authSvc := &fakeAuthAPI{
			session: testSession(),
			allowed: true,
			perms:   map[string]bool{perm.SecurityWrite: true},
		}
		router, auditSvc := newSecurityTestRouter(t, authSvc, ipSvc)
		form := url.Values{
			"_csrf":           {"csrf-ok"},
			"admin_enabled":   {"true"},
			"admin_cidrs":     {"203.0.113.9\n198.51.100.0/24"},
			"metrics_enabled": {"true"},
			"metrics_cidrs":   {"10.0.0.0/8, 192.168.1.5"},
		}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/security", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("HX-Request", "true")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		if strings.Contains(body, "<!doctype html>") {
			t.Fatal("HX 提交应返回局部反馈片段")
		}
		for _, want := range []string{"alert-success", "安全配置已保存"} {
			if !strings.Contains(body, want) {
				t.Fatalf("HX 反馈片段缺少 %q: %s", want, body)
			}
		}
		if ipSvc.updateCalls != 1 {
			t.Fatalf("Update 调用次数 = %d，期望 1", ipSvc.updateCalls)
		}
		entries := auditSvc.snapshot()
		if len(entries) != 1 || entries[0].Action != "security.ip_allowlist.update" ||
			entries[0].TargetType != "system_configs" || entries[0].TargetID != "security.ip_allowlist" {
			t.Fatalf("审计记录异常: %+v", entries)
		}
	})

	t.Run("HX 提交防自锁返回 400 且不写审计", func(t *testing.T) {
		t.Parallel()
		ipSvc := &fakeIPAllowlistAPI{
			view:      securityTestView(),
			clientIP:  netip.MustParseAddr("203.0.113.9"),
			updateErr: fmt.Errorf("%w（当前 IP: 203.0.113.9）", ipallow.ErrSelfLockout),
		}
		authSvc := &fakeAuthAPI{
			session: testSession(),
			allowed: true,
			perms:   map[string]bool{perm.SecurityWrite: true},
		}
		router, auditSvc := newSecurityTestRouter(t, authSvc, ipSvc)
		form := url.Values{
			"_csrf":         {"csrf-ok"},
			"admin_enabled": {"true"},
			"admin_cidrs":   {"10.0.0.1"},
		}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/security", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("HX-Request", "true")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("状态码 = %d，期望 400，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		if !strings.Contains(body, "alert-error") || !strings.Contains(body, "自锁") {
			t.Fatalf("防自锁响应缺少错误提示: %s", body)
		}
		if len(auditSvc.snapshot()) != 0 {
			t.Fatal("防自锁拦截时不应写入审计日志")
		}
	})

	t.Run("非 HX 提交回退整页渲染", func(t *testing.T) {
		t.Parallel()
		ipSvc := &fakeIPAllowlistAPI{
			view:     securityTestView(),
			clientIP: netip.MustParseAddr("203.0.113.9"),
		}
		authSvc := &fakeAuthAPI{
			session: testSession(),
			allowed: true,
			perms:   map[string]bool{perm.SecurityWrite: true},
		}
		router, auditSvc := newSecurityTestRouter(t, authSvc, ipSvc)
		form := url.Values{
			"_csrf":         {"csrf-ok"},
			"admin_enabled": {"true"},
			"admin_cidrs":   {"203.0.113.9"},
		}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/security", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		for _, want := range []string{"<!doctype html>", "安全配置已保存", "安全配置"} {
			if !strings.Contains(body, want) {
				t.Fatalf("整页回退缺少 %q", want)
			}
		}
		if len(auditSvc.snapshot()) != 1 {
			t.Fatal("非 HX 保存成功后应写入一条审计记录")
		}
	})

	t.Run("非 HX 提交非法格式回退整页错误提示", func(t *testing.T) {
		t.Parallel()
		ipSvc := &fakeIPAllowlistAPI{
			view:      securityTestView(),
			clientIP:  netip.MustParseAddr("203.0.113.9"),
			updateErr: fmt.Errorf("%w", ipallow.ErrInvalidEntry),
		}
		authSvc := &fakeAuthAPI{
			session: testSession(),
			allowed: true,
			perms:   map[string]bool{perm.SecurityWrite: true},
		}
		router, auditSvc := newSecurityTestRouter(t, authSvc, ipSvc)
		form := url.Values{
			"_csrf":         {"csrf-ok"},
			"admin_enabled": {"false"},
			"admin_cidrs":   {"bad-entry"},
		}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/security", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("状态码 = %d，期望 400，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		if !strings.Contains(body, "<!doctype html>") || !strings.Contains(body, "alert-error") || !strings.Contains(body, "格式不合法") {
			t.Fatalf("整页回退缺少错误提示: %s", body)
		}
		if len(auditSvc.snapshot()) != 0 {
			t.Fatal("格式非法时不应写入审计日志")
		}
	})

	t.Run("页面提交缺少 CSRF 被拦截", func(t *testing.T) {
		t.Parallel()
		ipSvc := &fakeIPAllowlistAPI{
			view:     securityTestView(),
			clientIP: netip.MustParseAddr("203.0.113.9"),
		}
		authSvc := &fakeAuthAPI{
			session: testSession(),
			allowed: true,
			perms:   map[string]bool{perm.SecurityWrite: true},
		}
		router, auditSvc := newSecurityTestRouter(t, authSvc, ipSvc)
		form := url.Values{"admin_enabled": {"true"}}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/security", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusForbidden {
			t.Fatalf("状态码 = %d，期望 403", rec.Code)
		}
		if ipSvc.updateCalls != 0 || len(auditSvc.snapshot()) != 0 {
			t.Fatal("CSRF 失败时不应更新配置或写入审计")
		}
	})

	t.Run("未注入存储时页面展示空态且提交返回不可用", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{
			session: testSession(),
			allowed: true,
			perms:   map[string]bool{perm.SystemManage: true},
		}
		router, auditSvc := newSecurityTestRouter(t, authSvc, nil)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/security", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200", rec.Code)
		}
		body := rec.Body.String()
		if !strings.Contains(body, "安全配置服务暂不可用") {
			t.Fatalf("未注入存储时应展示不可用提示: %s", body)
		}
		if strings.Contains(body, `data-submit-security=`) || strings.Contains(body, `class="switch`) {
			t.Fatal("未注入存储时不应渲染可编辑控件")
		}

		form := url.Values{"_csrf": {"csrf-ok"}, "admin_enabled": {"true"}}
		postReq := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/security", strings.NewReader(form.Encode()))
		postReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		postReq.Header.Set("HX-Request", "true")
		postRec := httptest.NewRecorder()
		router.ServeHTTP(postRec, postReq)
		if postRec.Code != http.StatusServiceUnavailable || !strings.Contains(postRec.Body.String(), "安全配置服务暂不可用") {
			t.Fatalf("未注入存储提交响应异常: code=%d body=%s", postRec.Code, postRec.Body.String())
		}
		if len(auditSvc.snapshot()) != 0 {
			t.Fatal("未注入存储时不应写入审计日志")
		}
	})
}
