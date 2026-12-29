package httpadmin

import (
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"net/http"
	"strconv"
	"strings"

	"github.com/lize-y/x1ayu_job/internal/domain/alert"
	"github.com/lize-y/x1ayu_job/internal/domain/audit"
	"github.com/lize-y/x1ayu_job/internal/domain/perm"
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
	defaults := alert.DefaultPolicy()
	if isJSONContent(r) {
		var payload struct {
			Mode   string `json:"dialog_mode"`
			Config struct {
				Enabled        bool `json:"enabled"`
				EventDead      bool `json:"event_dead"`
				EventTimeout   bool `json:"event_timeout"`
				EventEndpoint  bool `json:"event_endpoint"`
				EventDBError   bool `json:"event_db_error"`
				AggEnabled     bool `json:"agg_enabled"`
				AggWindowSec   *int `json:"agg_window_sec"`
				BackoffBaseSec *int `json:"backoff_base_sec"`
				BackoffMaxSec  *int `json:"backoff_max_sec"`
				BackoffReset   *int `json:"backoff_reset_sec"`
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
		cfg := AlertConfig{
			Enabled:         payload.Config.Enabled,
			EventDead:       payload.Config.EventDead,
			EventTimeout:    payload.Config.EventTimeout,
			EventEndpoint:   payload.Config.EventEndpoint,
			EventDBError:    payload.Config.EventDBError,
			AggEnabled:      payload.Config.AggEnabled,
			AggWindowSec:    defaults.AggWindowSec,
			BackoffBaseSec:  defaults.BackoffBaseSec,
			BackoffMaxSec:   defaults.BackoffMaxSec,
			BackoffResetSec: defaults.BackoffResetSec,
		}
		if payload.Config.AggWindowSec != nil {
			cfg.AggWindowSec = *payload.Config.AggWindowSec
		}
		if payload.Config.BackoffBaseSec != nil {
			cfg.BackoffBaseSec = *payload.Config.BackoffBaseSec
		}
		if payload.Config.BackoffMaxSec != nil {
			cfg.BackoffMaxSec = *payload.Config.BackoffMaxSec
		}
		if payload.Config.BackoffReset != nil {
			cfg.BackoffResetSec = *payload.Config.BackoffReset
		}
		h.processAlertsAction(w, r, mode, cfg)
		return
	}
	if err := r.ParseForm(); err != nil {
		h.respondAlertsResult(w, r, http.StatusBadRequest, "告警配置参数不合法，请检查后重试")
		return
	}
	if raw := strings.TrimSpace(r.PostFormValue("dialog_mode")); raw != "" {
		mode = raw
	}
	aggWindowSec, err := parseAlertIntOrDefault(r.PostFormValue("agg_window_sec"), defaults.AggWindowSec)
	if err != nil {
		h.respondAlertsResult(w, r, http.StatusBadRequest, "告警配置参数不合法，请检查后重试")
		return
	}
	backoffBaseSec, err := parseAlertIntOrDefault(r.PostFormValue("backoff_base_sec"), defaults.BackoffBaseSec)
	if err != nil {
		h.respondAlertsResult(w, r, http.StatusBadRequest, "告警配置参数不合法，请检查后重试")
		return
	}
	backoffMaxSec, err := parseAlertIntOrDefault(r.PostFormValue("backoff_max_sec"), defaults.BackoffMaxSec)
	if err != nil {
		h.respondAlertsResult(w, r, http.StatusBadRequest, "告警配置参数不合法，请检查后重试")
		return
	}
	backoffResetSec, err := parseAlertIntOrDefault(r.PostFormValue("backoff_reset_sec"), defaults.BackoffResetSec)
	if err != nil {
		h.respondAlertsResult(w, r, http.StatusBadRequest, "告警配置参数不合法，请检查后重试")
		return
	}
	cfg := AlertConfig{
		Enabled:         parseLooseBool(r.PostFormValue("enabled")),
		EventDead:       parseLooseBool(r.PostFormValue("event_dead")),
		EventTimeout:    parseLooseBool(r.PostFormValue("event_timeout")),
		EventEndpoint:   parseLooseBool(r.PostFormValue("event_endpoint")),
		EventDBError:    parseLooseBool(r.PostFormValue("event_db_error")),
		AggEnabled:      parseLooseBool(r.PostFormValue("agg_enabled")),
		AggWindowSec:    aggWindowSec,
		BackoffBaseSec:  backoffBaseSec,
		BackoffMaxSec:   backoffMaxSec,
		BackoffResetSec: backoffResetSec,
	}
	h.processAlertsAction(w, r, mode, cfg)
}

func (h *Handler) processAlertsAction(w http.ResponseWriter, r *http.Request, mode string, cfg AlertConfig) {
	if h.alerts == nil {
		h.respondAlertsResult(w, r, http.StatusServiceUnavailable, "告警配置服务暂不可用")
		return
	}
	locale := localeFromRequest(r)
	invalidPolicyMessage := strOrFallback(i18n.T(locale, "alerts.invalid_policy"), invalidAlertPolicyMessage)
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
		saved, err := h.alerts.Update(r.Context(), alert.UpdateAlertSettingsParams{
			Enabled:                 !current.Enabled,
			NotifyOnDead:            current.NotifyOnDead,
			NotifyOnLeaseExpired:    current.NotifyOnLeaseExpired,
			NotifyOnConsecutiveFail: current.NotifyOnConsecutiveFail,
			NotifyOnDBError:         current.NotifyOnDBError,
			AggEnabled:              current.AggEnabled,
			AggWindowSec:            current.AggWindowSec,
			BackoffBaseSec:          current.BackoffBaseSec,
			BackoffMaxSec:           current.BackoffMaxSec,
			BackoffResetSec:         current.BackoffResetSec,
		})
		if err != nil {
			if errors.Is(err, alert.ErrInvalidPolicy) {
				h.respondAlertsResult(w, r, http.StatusBadRequest, invalidPolicyMessage)
				return
			}
			h.logError(r.Context(), "保存告警配置失败", err)
			h.respondAlertsResult(w, r, http.StatusBadRequest, "告警操作失败，请稍后重试")
			return
		}
		if auditErr := h.recordAudit(r.Context(), r, "alert.update", "alert", "global_dingtalk", alertPageAuditDetail(saved)); auditErr != nil {
			h.logError(r.Context(), "记录告警配置审计日志失败", auditErr)
			h.respondAlertsResult(w, r, http.StatusInternalServerError, "操作已完成但审计记录失败，请稍后重试")
			return
		}
		h.respondAlertsResult(w, r, http.StatusOK, strOrFallback(i18n.T(locale, "alerts.save_success"), "告警配置已保存"))
	default:
		saved, err := h.alerts.Update(r.Context(), alert.UpdateAlertSettingsParams{
			Enabled:                 cfg.Enabled,
			NotifyOnDead:            cfg.EventDead,
			NotifyOnLeaseExpired:    cfg.EventTimeout,
			NotifyOnConsecutiveFail: cfg.EventEndpoint,
			NotifyOnDBError:         cfg.EventDBError,
			AggEnabled:              cfg.AggEnabled,
			AggWindowSec:            cfg.AggWindowSec,
			BackoffBaseSec:          cfg.BackoffBaseSec,
			BackoffMaxSec:           cfg.BackoffMaxSec,
			BackoffResetSec:         cfg.BackoffResetSec,
		})
		if err != nil {
			if errors.Is(err, alert.ErrInvalidPolicy) {
				h.respondAlertsResult(w, r, http.StatusBadRequest, invalidPolicyMessage)
				return
			}
			h.logError(r.Context(), "保存告警配置失败", err)
			h.respondAlertsResult(w, r, http.StatusBadRequest, "告警操作失败，请稍后重试")
			return
		}
		if auditErr := h.recordAudit(r.Context(), r, "alert.update", "alert", "global_dingtalk", alertPageAuditDetail(saved)); auditErr != nil {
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
		Config:         defaultAlertConfigView(),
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

// defaultAlertConfigView 返回未注入存储时页面展示的默认告警策略视图。
func defaultAlertConfigView() AlertConfig {
	policy := alert.DefaultPolicy()
	return AlertConfig{
		Enabled:         policy.Enabled,
		EventDead:       policy.NotifyOnDead,
		EventTimeout:    policy.NotifyOnLeaseExpired,
		EventEndpoint:   policy.NotifyOnConsecutiveFail,
		EventDBError:    policy.NotifyOnDBError,
		AggEnabled:      policy.AggEnabled,
		AggWindowSec:    policy.AggWindowSec,
		BackoffBaseSec:  policy.BackoffBaseSec,
		BackoffMaxSec:   policy.BackoffMaxSec,
		BackoffResetSec: policy.BackoffResetSec,
	}
}

func toAlertConfigView(settings alert.Settings) AlertConfig {
	masked := alert.MaskAlertSettings(settings)
	return AlertConfig{
		Enabled:           masked.Enabled,
		WebhookConfigured: masked.WebhookConfigured,
		WebhookMasked:     masked.WebhookURLMasked,
		SecretConfigured:  masked.SecretConfigured,
		EventDead:         masked.NotifyOnDead,
		EventTimeout:      masked.NotifyOnLeaseExpired,
		EventEndpoint:     masked.NotifyOnConsecutiveFail,
		EventDBError:      masked.NotifyOnDBError,
		AggEnabled:        masked.AggEnabled,
		AggWindowSec:      masked.AggWindowSec,
		BackoffBaseSec:    masked.BackoffBaseSec,
		BackoffMaxSec:     masked.BackoffMaxSec,
		BackoffResetSec:   masked.BackoffResetSec,
	}
}

// alertPageAuditDetail 组装告警配置页提交的审计详情，仅包含脱敏策略字段。
func alertPageAuditDetail(settings alert.Settings) map[string]any {
	view := alert.MaskAlertSettings(settings)
	return map[string]any{
		"enabled":           view.Enabled,
		"event_dead":        view.NotifyOnDead,
		"event_timeout":     view.NotifyOnLeaseExpired,
		"event_endpoint":    view.NotifyOnConsecutiveFail,
		"event_db_error":    view.NotifyOnDBError,
		"agg_enabled":       view.AggEnabled,
		"agg_window_sec":    view.AggWindowSec,
		"backoff_base_sec":  view.BackoffBaseSec,
		"backoff_max_sec":   view.BackoffMaxSec,
		"backoff_reset_sec": view.BackoffResetSec,
	}
}

// parseAlertIntOrDefault 解析告警策略整数字段，空值回退到给定默认值。
func parseAlertIntOrDefault(raw string, fallback int) (int, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fallback, nil
	}
	value, err := strconv.Atoi(trimmed)
	if err != nil {
		return 0, err
	}
	return value, nil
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
