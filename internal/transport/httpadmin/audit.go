package httpadmin

import (
	"encoding/json"
	"fmt"
	"html"
	"net/http"
	"strings"

	"github.com/lize-y/x1ayu_job/internal/domain/audit"
	"github.com/lize-y/x1ayu_job/internal/domain/perm"
	"github.com/lize-y/x1ayu_job/internal/domain/queue"
	"github.com/lize-y/x1ayu_job/internal/platform/i18n"
)

// AuditFilter 为审计日志页面的筛选条件。
type AuditFilter struct {
	Action  string
	Keyword string
}

// AuditPage 为审计日志页面视图数据。
type AuditPage struct {
	BasePage
	Logs          []audit.Log
	Filter        AuditFilter
	ActionOptions []string
}

// AlertsPage 为告警配置页面视图数据。
type AlertsPage struct {
	BasePage
	Config         AlertConfig
	StoreAvailable bool
	Editable       bool
}

func (h *Handler) handleListAudit(w http.ResponseWriter, r *http.Request) {
	action := strings.TrimSpace(r.URL.Query().Get("action"))
	keyword := strings.TrimSpace(r.URL.Query().Get("q"))
	if keyword == "" {
		keyword = strings.TrimSpace(r.URL.Query().Get("keyword"))
	}
	page, err := h.loadAuditPage(r, AuditFilter{Action: action, Keyword: keyword}, "")
	if err != nil {
		h.logError(r.Context(), "加载审计日志页面失败", err)
		writeGenericError(w, r, http.StatusInternalServerError)
		return
	}
	if isAPIRequest(r) {
		writeJSON(w, http.StatusOK, map[string]any{"data": page.Logs})
		return
	}
	fragment := ""
	if isHXRequest(r) {
		fragment = "audit_table"
	}
	if err := h.renderer.Render(w, "audit", fragment, http.StatusOK, page); err != nil {
		h.renderFailed(r.Context(), err)
		writeGenericError(w, r, http.StatusInternalServerError)
	}
}

func (h *Handler) loadAuditPage(r *http.Request, filter AuditFilter, errorMessage string) (AuditPage, error) {
	base, err := h.basePage(r, "审计日志")
	if err != nil {
		return AuditPage{}, err
	}
	base.Error = errorMessage

	logs := make([]audit.Log, 0)
	if h.auditQuery != nil {
		items, listErr := h.auditQuery.List(r.Context(), audit.Filter{
			Action:  filter.Action,
			Keyword: filter.Keyword,
		})
		if listErr != nil {
			return AuditPage{}, fmt.Errorf("admin: 查询审计日志失败: %w", listErr)
		}
		logs = items
	}
	return AuditPage{
		BasePage:      base,
		Logs:          logs,
		Filter:        filter,
		ActionOptions: auditActionOptions(),
	}, nil
}

func (h *Handler) handleAlertsPage(w http.ResponseWriter, r *http.Request) {
	page, err := h.loadAlertsPage(r, "", "")
	if err != nil {
		h.logError(r.Context(), "加载告警配置页面失败", err)
		writeGenericError(w, r, http.StatusInternalServerError)
		return
	}
	if isAPIRequest(r) {
		writeJSON(w, http.StatusOK, map[string]any{"data": page.Config, "store_available": page.StoreAvailable})
		return
	}
	if err := h.renderer.Render(w, "alerts", "", http.StatusOK, page); err != nil {
		h.renderFailed(r.Context(), err)
		writeGenericError(w, r, http.StatusInternalServerError)
	}
}

func (h *Handler) handleAlertsSubmit(w http.ResponseWriter, r *http.Request) {
	mode := "save"
	if isJSONContent(r) {
		var payload struct {
			Mode   string `json:"dialog_mode"`
			Config struct {
				Enabled       bool   `json:"enabled"`
				WebhookURL    string `json:"webhook_url"`
				Secret        string `json:"secret"`
				EventDead     bool   `json:"event_dead"`
				EventTimeout  bool   `json:"event_timeout"`
				EventEndpoint bool   `json:"event_endpoint"`
			} `json:"config"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			h.respondAlertsResult(w, r, http.StatusBadRequest, "告警配置参数不合法，请检查后重试")
			return
		}
		mode = strings.TrimSpace(payload.Mode)
		if mode == "" {
			mode = "save"
		}
		h.processAlertsAction(w, r, mode, AlertConfig{
			Enabled:       payload.Config.Enabled,
			WebhookURL:    payload.Config.WebhookURL,
			EventDead:     payload.Config.EventDead,
			EventTimeout:  payload.Config.EventTimeout,
			EventEndpoint: payload.Config.EventEndpoint,
		}, payload.Config.Secret)
		return
	}
	if err := r.ParseForm(); err != nil {
		h.respondAlertsResult(w, r, http.StatusBadRequest, "告警配置参数不合法，请检查后重试")
		return
	}
	if raw := strings.TrimSpace(r.PostFormValue("dialog_mode")); raw != "" {
		mode = raw
	}
	cfg := AlertConfig{
		Enabled:       parseLooseBool(r.PostFormValue("enabled")),
		WebhookURL:    strings.TrimSpace(r.PostFormValue("webhook_url")),
		EventDead:     parseLooseBool(r.PostFormValue("event_dead")),
		EventTimeout:  parseLooseBool(r.PostFormValue("event_timeout")),
		EventEndpoint: parseLooseBool(r.PostFormValue("event_endpoint")),
	}
	secret := r.PostFormValue("secret")
	h.processAlertsAction(w, r, mode, cfg, secret)
}

func (h *Handler) processAlertsAction(w http.ResponseWriter, r *http.Request, mode string, cfg AlertConfig, secret string) {
	if h.alerts == nil {
		h.respondAlertsResult(w, r, http.StatusServiceUnavailable, "告警配置服务暂不可用")
		return
	}
	locale := localeFromRequest(r)
	switch mode {
	case "test":
		if err := h.alerts.SendTestAlert(r.Context()); err != nil {
			h.logError(r.Context(), "发送测试告警失败", err)
			h.respondAlertsResult(w, r, http.StatusBadRequest, "告警操作失败，请稍后重试")
			return
		}
		h.respondAlertsResult(w, r, http.StatusOK, strOrFallback(i18n.T(locale, "alerts.test_success"), "测试告警已发送"))
	case "toggle":
		current, err := h.alerts.Get(r.Context())
		if err != nil {
			h.logError(r.Context(), "读取告警配置失败", err)
			h.respondAlertsResult(w, r, http.StatusInternalServerError, "告警操作失败，请稍后重试")
			return
		}
		saved, err := h.alerts.Update(r.Context(), queue.UpdateAlertSettingsParams{
			Enabled:                 !current.Enabled,
			NotifyOnDead:            current.NotifyOnDead,
			NotifyOnLeaseExpired:    current.NotifyOnLeaseExpired,
			NotifyOnConsecutiveFail: current.NotifyOnConsecutiveFail,
		})
		if err != nil {
			h.logError(r.Context(), "保存告警配置失败", err)
			h.respondAlertsResult(w, r, http.StatusBadRequest, "告警操作失败，请稍后重试")
			return
		}
		if auditErr := h.recordAudit(r.Context(), r, "alert.update", "alert", "global_dingtalk", map[string]any{
			"enabled":        saved.Enabled,
			"event_dead":     saved.NotifyOnDead,
			"event_timeout":  saved.NotifyOnLeaseExpired,
			"event_endpoint": saved.NotifyOnConsecutiveFail,
		}); auditErr != nil {
			h.logError(r.Context(), "记录告警配置审计日志失败", auditErr)
			h.respondAlertsResult(w, r, http.StatusInternalServerError, "操作已完成但审计记录失败，请稍后重试")
			return
		}
		h.respondAlertsResult(w, r, http.StatusOK, strOrFallback(i18n.T(locale, "alerts.save_success"), "告警配置已保存"))
	default:
		saved, err := h.alerts.Update(r.Context(), queue.UpdateAlertSettingsParams{
			Enabled:                 cfg.Enabled,
			WebhookURL:              cfg.WebhookURL,
			Secret:                  secret,
			NotifyOnDead:            cfg.EventDead,
			NotifyOnLeaseExpired:    cfg.EventTimeout,
			NotifyOnConsecutiveFail: cfg.EventEndpoint,
		})
		if err != nil {
			h.logError(r.Context(), "保存告警配置失败", err)
			h.respondAlertsResult(w, r, http.StatusBadRequest, "告警操作失败，请稍后重试")
			return
		}
		if auditErr := h.recordAudit(r.Context(), r, "alert.update", "alert", "global_dingtalk", map[string]any{
			"enabled":        saved.Enabled,
			"event_dead":     saved.NotifyOnDead,
			"event_timeout":  saved.NotifyOnLeaseExpired,
			"event_endpoint": saved.NotifyOnConsecutiveFail,
		}); auditErr != nil {
			h.logError(r.Context(), "记录告警配置审计日志失败", auditErr)
			h.respondAlertsResult(w, r, http.StatusInternalServerError, "操作已完成但审计记录失败，请稍后重试")
			return
		}
		h.respondAlertsResult(w, r, http.StatusOK, strOrFallback(i18n.T(locale, "alerts.save_success"), "告警配置已保存"))
	}
}

func (h *Handler) respondAlertsResult(w http.ResponseWriter, r *http.Request, status int, message string) {
	if isAPIRequest(r) {
		if status >= http.StatusOK && status < http.StatusMultipleChoices {
			writeJSON(w, status, map[string]string{"message": message})
			return
		}
		writeJSONError(w, status, "ALERT_OPERATION_FAILED", message)
		return
	}
	if isHXRequest(r) {
		class := "alert-success"
		role := "status"
		if status >= http.StatusBadRequest {
			class = "alert-error"
			role = "alert"
		}
		fragment := `<div class="alert ` + class + `" role="` + role + `">` + html.EscapeString(message) + `</div>`
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write([]byte(fragment)); err != nil {
			h.logError(r.Context(), "写入告警结果片段失败", err)
		}
		return
	}
	page, err := h.loadAlertsPage(r, "", "")
	if err != nil {
		h.logError(r.Context(), "加载告警错误页面失败", err)
		writeGenericError(w, r, http.StatusInternalServerError)
		return
	}
	if status >= http.StatusBadRequest {
		page.Error = message
	} else {
		page.Message = message
	}
	if err := h.renderer.Render(w, "alerts", "", status, page); err != nil {
		h.renderFailed(r.Context(), err)
		writeGenericError(w, r, status)
	}
}

func (h *Handler) loadAlertsPage(r *http.Request, message, errorMessage string) (AlertsPage, error) {
	base, err := h.basePage(r, "告警配置")
	if err != nil {
		return AlertsPage{}, err
	}
	base.Message = message
	base.Error = errorMessage

	page := AlertsPage{
		BasePage:       base,
		StoreAvailable: h.alerts != nil,
		Editable:       h.alerts != nil && hasAnyPerm(base.Permissions, perm.AlertWrite, perm.SystemManage),
		Config: AlertConfig{
			EventDead:    true,
			EventTimeout: true,
		},
	}
	if h.alerts != nil {
		settings, cfgErr := h.alerts.Get(r.Context())
		if cfgErr != nil {
			h.logError(r.Context(), "读取告警配置失败", cfgErr)
		} else {
			page.Config = toAlertConfigView(settings)
		}
	}
	return page, nil
}

func toAlertConfigView(settings queue.AlertSettings) AlertConfig {
	masked := queue.MaskAlertSettings(settings)
	webhookMasked := ""
	if masked.WebhookConfigured {
		webhookMasked = "https://oapi.dingtalk.com/robot/send?access_token=••••••••"
	}
	secretMasked := ""
	if masked.SecretConfigured {
		secretMasked = "SEC••••••••••••••••" //nolint:gosec // 仅页面脱敏占位符，不含真实密钥。
	}
	return AlertConfig{
		Enabled:           masked.Enabled,
		WebhookConfigured: masked.WebhookConfigured,
		WebhookMasked:     webhookMasked,
		SecretConfigured:  masked.SecretConfigured,
		SecretMasked:      secretMasked,
		EventDead:         masked.NotifyOnDead,
		EventTimeout:      masked.NotifyOnLeaseExpired,
		EventEndpoint:     masked.NotifyOnConsecutiveFail,
	}
}

func localeFromRequest(r *http.Request) string {
	return i18n.LocaleFromContext(r.Context())
}

func strOrFallback(value, fallback string) string {
	if strings.TrimSpace(value) == "" {
		return fallback
	}
	return value
}
