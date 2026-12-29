package httpadmin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lize-y/x1ayu_job/internal/domain/alert"
	"github.com/lize-y/x1ayu_job/internal/domain/auth"
	"github.com/lize-y/x1ayu_job/internal/domain/perm"
	"github.com/lize-y/x1ayu_job/internal/platform/observability"
)

type fakeAlertAPI struct {
	mu sync.Mutex

	settings alert.Settings
	getErr   error

	updateCalls int
	updateInput alert.UpdateAlertSettingsParams
	updateErr   error

	testCalls int
	testErr   error
}

func (f *fakeAlertAPI) Get(_ context.Context) (alert.Settings, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getErr != nil {
		return alert.Settings{}, f.getErr
	}
	return f.settings, nil
}

func (f *fakeAlertAPI) Update(_ context.Context, input alert.UpdateAlertSettingsParams) (alert.Settings, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updateCalls++
	f.updateInput = input
	if f.updateErr != nil {
		return alert.Settings{}, f.updateErr
	}
	settings := f.settings
	settings.ID = 1
	settings.Enabled = input.Enabled
	settings.NotifyOnDead = input.NotifyOnDead
	settings.NotifyOnLeaseExpired = input.NotifyOnLeaseExpired
	settings.NotifyOnConsecutiveFail = input.NotifyOnConsecutiveFail
	settings.NotifyOnDBError = input.NotifyOnDBError
	settings.AggEnabled = input.AggEnabled
	settings.AggWindowSec = input.AggWindowSec
	settings.BackoffBaseSec = input.BackoffBaseSec
	settings.BackoffMaxSec = input.BackoffMaxSec
	settings.BackoffResetSec = input.BackoffResetSec
	settings.UpdatedAt = time.Date(2026, 12, 27, 3, 4, 5, 0, time.UTC)
	f.settings = settings
	return settings, nil
}

func (f *fakeAlertAPI) SendTestAlert(_ context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.testCalls++
	return f.testErr
}

func newAlertsTestRouter(t *testing.T, authSvc *fakeAuthAPI, alertSvc *fakeAlertAPI) (http.Handler, *fakeAuditAPI) {
	t.Helper()
	renderer, err := NewRenderer()
	if err != nil {
		t.Fatalf("NewRenderer 返回错误: %v", err)
	}
	auditSvc := &fakeAuditAPI{}
	handler := NewHandler(authSvc, &fakeUserAPI{}, &fakeRoleAPI{}, &fakeMenuAPI{}, &fakeSchedulerAPI{}, &fakeSchedulerAPI{}, &fakeSchedulerAPI{}, auditSvc, renderer)
	handler.SetAlerts(alertSvc)
	return observability.TraceWithLogger(slog.New(slog.NewJSONHandler(io.Discard, nil)), handler.Routes()), auditSvc
}

func alertTestSettings() alert.Settings {
	return alert.Settings{
		ID:                      1,
		Enabled:                 true,
		WebhookURL:              "https://oapi.dingtalk.com/robot/send?access_token=RAW_TOKEN_SHOULD_NOT_LEAK",
		Secret:                  "SEC_RAW_SHOULD_NOT_LEAK",
		NotifyOnDead:            true,
		NotifyOnLeaseExpired:    true,
		NotifyOnConsecutiveFail: false,
		NotifyOnDBError:         true,
		AggEnabled:              true,
		AggWindowSec:            15,
		BackoffBaseSec:          60,
		BackoffMaxSec:           1800,
		BackoffResetSec:         1800,
		UpdatedAt:               time.Date(2026, 12, 27, 2, 0, 0, 0, time.UTC),
	}
}

func TestAlertsRoutesRBACAndUnauthorized(t *testing.T) {
	t.Parallel()

	t.Run("未登录返回 401", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{authErr: auth.ErrUnauthorized}
		router, _ := newAlertsTestRouter(t, authSvc, &fakeAlertAPI{})
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v1/alerts", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("状态码 = %d，期望 401", rec.Code)
		}
	})

	t.Run("GET 需要 AlertRead 权限", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{session: testSession(), allowed: false}
		alertSvc := &fakeAlertAPI{settings: alertTestSettings()}
		router, _ := newAlertsTestRouter(t, authSvc, alertSvc)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v1/alerts", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("状态码 = %d，期望 403", rec.Code)
		}
		if authSvc.gotPermCode != perm.AlertRead {
			t.Fatalf("校验权限码 = %q，期望 %q", authSvc.gotPermCode, perm.AlertRead)
		}
	})

	t.Run("POST 配置需要 AlertWrite 权限", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{session: testSession(), allowed: false}
		alertSvc := &fakeAlertAPI{}
		router, _ := newAlertsTestRouter(t, authSvc, alertSvc)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/alerts", strings.NewReader(`{"enabled":true}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("状态码 = %d，期望 403", rec.Code)
		}
		if authSvc.gotPermCode != perm.AlertWrite {
			t.Fatalf("校验权限码 = %q，期望 %q", authSvc.gotPermCode, perm.AlertWrite)
		}
		if alertSvc.updateCalls != 0 {
			t.Fatal("无权限时不应更新配置")
		}
	})

	t.Run("POST 测试告警需要 AlertWrite 权限", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{session: testSession(), allowed: false}
		alertSvc := &fakeAlertAPI{}
		router, _ := newAlertsTestRouter(t, authSvc, alertSvc)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/alerts/test", http.NoBody)
		req.Header.Set(HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("状态码 = %d，期望 403", rec.Code)
		}
		if authSvc.gotPermCode != perm.AlertWrite {
			t.Fatalf("校验权限码 = %q，期望 %q", authSvc.gotPermCode, perm.AlertWrite)
		}
		if alertSvc.testCalls != 0 {
			t.Fatal("无权限时不应发送测试告警")
		}
	})
}

func TestGetAlertsReturnsMaskedView(t *testing.T) {
	t.Parallel()

	authSvc := &fakeAuthAPI{session: testSession(), allowed: true, perms: map[string]bool{perm.AlertRead: true}}
	alertSvc := &fakeAlertAPI{settings: alertTestSettings()}
	router, _ := newAlertsTestRouter(t, authSvc, alertSvc)
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v1/alerts", http.NoBody)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, want := range []string{
		`"enabled":true`,
		`"webhook_configured":true`,
		`"secret_configured":true`,
		`"notify_on_dead":true`,
		`"notify_on_lease_expired":true`,
		`"notify_on_consecutive_fail":false`,
		`"notify_on_db_error":true`,
		`"agg_enabled":true`,
		`"agg_window_sec":15`,
		`"backoff_base_sec":60`,
		`"backoff_max_sec":1800`,
		`"backoff_reset_sec":1800`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("响应体缺少 %q: %s", want, body)
		}
	}
	for _, forbidden := range []string{"RAW_TOKEN_SHOULD_NOT_LEAK", "SEC_RAW_SHOULD_NOT_LEAK", "access_token"} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("响应体泄露敏感信息 %q: %s", forbidden, body)
		}
	}

	t.Run("未配置存储返回 500", func(t *testing.T) {
		t.Parallel()
		renderer, err := NewRenderer()
		if err != nil {
			t.Fatalf("NewRenderer 返回错误: %v", err)
		}
		passwordAuth := &fakeAuthAPI{session: testSession(), allowed: true}
		router := NewHandler(passwordAuth, &fakeUserAPI{}, &fakeRoleAPI{}, &fakeMenuAPI{}, &fakeSchedulerAPI{}, &fakeSchedulerAPI{}, &fakeSchedulerAPI{}, &fakeAuditAPI{}, renderer).Routes()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v1/alerts", http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("状态码 = %d，期望 500", rec.Code)
		}
	})
}

func TestUpdateAlertsCSRFAndJSONForm(t *testing.T) {
	t.Parallel()

	t.Run("缺少 CSRF 被拦截", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{session: testSession(), allowed: true}
		alertSvc := &fakeAlertAPI{settings: alertTestSettings()}
		router, auditSvc := newAlertsTestRouter(t, authSvc, alertSvc)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/alerts",
			strings.NewReader(`{"enabled":true}`))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("状态码 = %d，期望 403", rec.Code)
		}
		if alertSvc.updateCalls != 0 || len(auditSvc.snapshot()) != 0 {
			t.Fatal("CSRF 失败时不应更新配置或写入审计")
		}
	})

	t.Run("JSON 全量更新并写入脱敏审计", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{session: testSession(), allowed: true, perms: map[string]bool{perm.AlertWrite: true}}
		alertSvc := &fakeAlertAPI{settings: alertTestSettings()}
		router, auditSvc := newAlertsTestRouter(t, authSvc, alertSvc)
		body := `{
			"enabled": true,
			"webhook_url": "https://oapi.dingtalk.com/robot/send?access_token=NEW_TOKEN_SHOULD_NOT_LEAK",
			"secret": "SEC_NEW_SHOULD_NOT_LEAK",
			"notify_on_dead": false,
			"notify_on_lease_expired": true,
			"notify_on_consecutive_fail": true,
			"notify_on_db_error": false,
			"agg_enabled": false,
			"agg_window_sec": 30,
			"backoff_base_sec": 120,
			"backoff_max_sec": 3600,
			"backoff_reset_sec": 7200
		}`
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/alerts", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		if alertSvc.updateCalls != 1 {
			t.Fatalf("Update 调用次数 = %d，期望 1", alertSvc.updateCalls)
		}
		input := alertSvc.updateInput
		if !input.Enabled || input.NotifyOnDead || !input.NotifyOnLeaseExpired || !input.NotifyOnConsecutiveFail ||
			input.NotifyOnDBError || input.AggEnabled || input.AggWindowSec != 30 ||
			input.BackoffBaseSec != 120 || input.BackoffMaxSec != 3600 || input.BackoffResetSec != 7200 {
			t.Fatalf("更新入参异常: %+v", input)
		}
		resp := rec.Body.String()
		for _, forbidden := range []string{"NEW_TOKEN_SHOULD_NOT_LEAK", "SEC_NEW_SHOULD_NOT_LEAK", "RAW_TOKEN_SHOULD_NOT_LEAK", "SEC_RAW_SHOULD_NOT_LEAK"} {
			if strings.Contains(resp, forbidden) {
				t.Fatalf("响应体泄露敏感信息 %q: %s", forbidden, resp)
			}
		}
		entries := auditSvc.snapshot()
		if len(entries) != 1 {
			t.Fatalf("审计记录数 = %d，期望 1", len(entries))
		}
		entry := entries[0]
		if entry.Action != "alert.update" || entry.TargetType != "alert_settings" || entry.TargetID != "1" {
			t.Fatalf("审计内容异常: %+v", entry)
		}
		detailRaw, _ := json.Marshal(entry.Detail)
		for _, forbidden := range []string{
			"NEW_TOKEN_SHOULD_NOT_LEAK", "SEC_NEW_SHOULD_NOT_LEAK",
			`"webhook_url"`, `"secret"`,
		} {
			if strings.Contains(string(detailRaw), forbidden) {
				t.Fatalf("审计详情泄露敏感字段 %q: %s", forbidden, string(detailRaw))
			}
		}
		for _, want := range []string{
			`"notify_on_db_error":false`,
			`"agg_enabled":false`,
			`"agg_window_sec":30`,
			`"backoff_base_sec":120`,
			`"backoff_max_sec":3600`,
			`"backoff_reset_sec":7200`,
		} {
			if !strings.Contains(string(detailRaw), want) {
				t.Fatalf("审计详情缺少策略字段 %q: %s", want, string(detailRaw))
			}
		}
	})

	t.Run("JSON 部分字段更新保留原有策略与开关", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{session: testSession(), allowed: true}
		alertSvc := &fakeAlertAPI{settings: alertTestSettings()}
		router, _ := newAlertsTestRouter(t, authSvc, alertSvc)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/alerts",
			strings.NewReader(`{"agg_window_sec":45}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		input := alertSvc.updateInput
		if !input.Enabled || !input.NotifyOnDead || !input.NotifyOnLeaseExpired ||
			!input.NotifyOnDBError || !input.AggEnabled || input.AggWindowSec != 45 ||
			input.BackoffBaseSec != 60 || input.BackoffMaxSec != 1800 || input.BackoffResetSec != 1800 {
			t.Fatalf("省略字段应保留当前值: %+v", input)
		}
	})

	t.Run("表单提交支持聚合退避参数并返回脱敏响应", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{session: testSession(), allowed: true}
		alertSvc := &fakeAlertAPI{settings: alertTestSettings()}
		router, auditSvc := newAlertsTestRouter(t, authSvc, alertSvc)
		form := "enabled=1&notify_on_dead=on&notify_on_lease_expired=on&notify_on_consecutive_fail=off&notify_on_db_error=on&agg_enabled=1&agg_window_sec=20&backoff_base_sec=30&backoff_max_sec=600&backoff_reset_sec=900"
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/alerts", strings.NewReader(form))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set(HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		input := alertSvc.updateInput
		if !input.Enabled || !input.NotifyOnDead || !input.NotifyOnLeaseExpired || input.NotifyOnConsecutiveFail ||
			!input.NotifyOnDBError || !input.AggEnabled || input.AggWindowSec != 20 ||
			input.BackoffBaseSec != 30 || input.BackoffMaxSec != 600 || input.BackoffResetSec != 900 {
			t.Fatalf("表单入参异常: %+v", input)
		}
		if len(auditSvc.snapshot()) != 1 {
			t.Fatal("表单保存成功后应写入一条审计记录")
		}
	})

	t.Run("表单部分字段更新保留当前策略", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{session: testSession(), allowed: true}
		alertSvc := &fakeAlertAPI{settings: alertTestSettings()}
		router, _ := newAlertsTestRouter(t, authSvc, alertSvc)
		form := "enabled=false"
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/alerts", strings.NewReader(form))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set(HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		input := alertSvc.updateInput
		if input.Enabled || !input.NotifyOnDead || !input.NotifyOnLeaseExpired ||
			!input.NotifyOnDBError || !input.AggEnabled || input.AggWindowSec != 15 ||
			input.BackoffBaseSec != 60 || input.BackoffMaxSec != 1800 || input.BackoffResetSec != 1800 {
			t.Fatalf("表单省略字段应保留当前值: %+v", input)
		}
	})

	t.Run("非法聚合退避参数返回 400 且不写审计", func(t *testing.T) {
		t.Parallel()
		authSvc := &fakeAuthAPI{session: testSession(), allowed: true, perms: map[string]bool{perm.AlertWrite: true}}
		alertSvc := &fakeAlertAPI{
			settings:  alertTestSettings(),
			updateErr: fmt.Errorf("%w: agg_window_sec 必须在 0~300 秒之间", alert.ErrInvalidPolicy),
		}
		router, auditSvc := newAlertsTestRouter(t, authSvc, alertSvc)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/alerts",
			strings.NewReader(`{"agg_window_sec":999}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("状态码 = %d，期望 400，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		if !strings.Contains(body, "ALERT_INVALID_INPUT") || !strings.Contains(body, "告警策略参数不合法") {
			t.Fatalf("响应体缺少错误码或中文提示: %s", body)
		}
		if len(auditSvc.snapshot()) != 0 {
			t.Fatal("策略非法时不应写入审计日志")
		}
	})
}

func TestAlertsTestEndpoint(t *testing.T) {
	t.Run("发送成功写入审计", func(t *testing.T) {
		authSvc := &fakeAuthAPI{session: testSession(), allowed: true}
		alertSvc := &fakeAlertAPI{settings: alertTestSettings()}
		router, auditSvc := newAlertsTestRouter(t, authSvc, alertSvc)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/alerts/test", http.NoBody)
		req.Header.Set(HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		if alertSvc.testCalls != 1 {
			t.Fatalf("SendTestAlert 调用次数 = %d，期望 1", alertSvc.testCalls)
		}
		entries := auditSvc.snapshot()
		if len(entries) != 1 || entries[0].Action != "alert.test" {
			t.Fatalf("审计记录异常: %+v", entries)
		}
	})

	t.Run("未配置 Webhook 返回 400 且不写审计", func(t *testing.T) {
		authSvc := &fakeAuthAPI{session: testSession(), allowed: true}
		alertSvc := &fakeAlertAPI{testErr: alert.ErrWebhookNotConfigured}
		router, auditSvc := newAlertsTestRouter(t, authSvc, alertSvc)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/alerts/test", http.NoBody)
		req.Header.Set(HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("状态码 = %d，期望 400，响应体=%s", rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "ALERT_WEBHOOK_NOT_CONFIGURED") {
			t.Fatalf("响应体缺少错误码: %s", rec.Body.String())
		}
		if len(auditSvc.snapshot()) != 0 {
			t.Fatal("测试告警失败时不应写入成功审计")
		}
	})

	t.Run("发送失败不泄露底层细节", func(t *testing.T) {
		var logBuf bytes.Buffer
		original := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&logBuf, nil)))
		t.Cleanup(func() { slog.SetDefault(original) })

		authSvc := &fakeAuthAPI{session: testSession(), allowed: true}
		alertSvc := &fakeAlertAPI{testErr: errors.New("sensitive internal error")}
		router, _ := newAlertsTestRouter(t, authSvc, alertSvc)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/alerts/test", http.NoBody)
		req.Header.Set(HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("状态码 = %d，期望 500", rec.Code)
		}
		if strings.Contains(rec.Body.String(), "sensitive internal error") {
			t.Fatal("响应体不应泄露内部错误细节")
		}
	})
}
