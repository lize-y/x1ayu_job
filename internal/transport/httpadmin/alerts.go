package httpadmin

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/lize-y/x1ayu_job/internal/domain/alert"
)

// AlertAPI 为管理台告警配置处理器依赖的最小领域接口。
type AlertAPI interface {
	Get(ctx context.Context) (alert.Settings, error)
	Update(ctx context.Context, input alert.UpdateAlertSettingsParams) (alert.Settings, error)
	SendTestAlert(ctx context.Context) error
}

// SetAlerts 注入全局告警配置服务；未注入时告警接口返回内部错误。
func (h *Handler) SetAlerts(alerts AlertAPI) {
	if h == nil {
		return
	}
	h.alerts = alerts
}

// SetAlertAPI 与 SetAlerts 等价，提供语义化别名。
func (h *Handler) SetAlertAPI(alerts AlertAPI) {
	h.SetAlerts(alerts)
}

const maxAlertBodyBytes = 64 * 1024

// invalidAlertPolicyMessage 为告警聚合与退避策略非法时的友好中文提示，不暴露底层错误细节。
const invalidAlertPolicyMessage = "告警策略参数不合法：聚合窗口需在 0~300 秒，基础退避需在 10~3600 秒，最大退避与重置窗口需在 60~86400 秒，且最大退避不能小于基础退避"

type alertSettingsInput struct {
	params                alert.UpdateAlertSettingsParams
	enabledSet            bool
	notifyDeadSet         bool
	notifyLeaseExpiredSet bool
	notifyConsecutiveSet  bool
	notifyDBErrorSet      bool
	aggEnabledSet         bool
	aggWindowSecSet       bool
	backoffBaseSecSet     bool
	backoffMaxSecSet      bool
	backoffResetSecSet    bool
}

// alertPolicyAuditDetail 组装告警策略更新审计详情，仅记录脱敏策略字段，不记录任何密钥。
func alertPolicyAuditDetail(settings alert.Settings) map[string]any {
	view := alert.MaskAlertSettings(settings)
	return map[string]any{
		"enabled":                    view.Enabled,
		"webhook_configured":         view.WebhookConfigured,
		"secret_configured":          view.SecretConfigured,
		"notify_on_dead":             view.NotifyOnDead,
		"notify_on_lease_expired":    view.NotifyOnLeaseExpired,
		"notify_on_consecutive_fail": view.NotifyOnConsecutiveFail,
		"notify_on_db_error":         view.NotifyOnDBError,
		"agg_enabled":                view.AggEnabled,
		"agg_window_sec":             view.AggWindowSec,
		"backoff_base_sec":           view.BackoffBaseSec,
		"backoff_max_sec":            view.BackoffMaxSec,
		"backoff_reset_sec":          view.BackoffResetSec,
	}
}

func (h *Handler) handleGetAlerts(w http.ResponseWriter, r *http.Request) {
	if h.alerts == nil {
		h.logError(r.Context(), "读取告警配置失败", errors.New("未配置告警存储"))
		writeJSONError(w, http.StatusInternalServerError, "ALERT_OPERATION_FAILED", "服务内部错误，请稍后重试")
		return
	}
	settings, err := h.alerts.Get(r.Context())
	if err != nil {
		h.logError(r.Context(), "读取全局告警配置失败", err)
		if errors.Is(err, alert.ErrAlertSettingsNotFound) {
			writeJSONError(w, http.StatusNotFound, "ALERT_SETTINGS_NOT_FOUND", "全局告警配置不存在")
			return
		}
		writeJSONError(w, http.StatusInternalServerError, "ALERT_OPERATION_FAILED", "服务内部错误，请稍后重试")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": alert.MaskAlertSettings(settings)})
}

func (h *Handler) handleUpdateAlerts(w http.ResponseWriter, r *http.Request) {
	if h.alerts == nil {
		h.logError(r.Context(), "保存告警配置失败", errors.New("未配置告警存储"))
		writeJSONError(w, http.StatusInternalServerError, "ALERT_OPERATION_FAILED", "服务内部错误，请稍后重试")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxAlertBodyBytes)
	input, err := decodeAlertSettingsInput(r)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "ALERT_INVALID_INPUT", "告警配置参数不合法，请检查后重试")
		return
	}
	params := input.params
	if !input.enabledSet || !input.notifyDeadSet || !input.notifyLeaseExpiredSet ||
		!input.notifyConsecutiveSet || !input.notifyDBErrorSet || !input.aggEnabledSet ||
		!input.aggWindowSecSet || !input.backoffBaseSecSet || !input.backoffMaxSecSet ||
		!input.backoffResetSecSet {
		current, getErr := h.alerts.Get(r.Context())
		if getErr != nil {
			h.logError(r.Context(), "读取当前告警配置失败", getErr)
			writeJSONError(w, http.StatusInternalServerError, "ALERT_OPERATION_FAILED", "服务内部错误，请稍后重试")
			return
		}
		if !input.enabledSet {
			params.Enabled = current.Enabled
		}
		if !input.notifyDeadSet {
			params.NotifyOnDead = current.NotifyOnDead
		}
		if !input.notifyLeaseExpiredSet {
			params.NotifyOnLeaseExpired = current.NotifyOnLeaseExpired
		}
		if !input.notifyConsecutiveSet {
			params.NotifyOnConsecutiveFail = current.NotifyOnConsecutiveFail
		}
		if !input.notifyDBErrorSet {
			params.NotifyOnDBError = current.NotifyOnDBError
		}
		if !input.aggEnabledSet {
			params.AggEnabled = current.AggEnabled
		}
		if !input.aggWindowSecSet {
			params.AggWindowSec = current.AggWindowSec
		}
		if !input.backoffBaseSecSet {
			params.BackoffBaseSec = current.BackoffBaseSec
		}
		if !input.backoffMaxSecSet {
			params.BackoffMaxSec = current.BackoffMaxSec
		}
		if !input.backoffResetSecSet {
			params.BackoffResetSec = current.BackoffResetSec
		}
	}

	settings, err := h.alerts.Update(r.Context(), params)
	if err != nil {
		if errors.Is(err, alert.ErrInvalidPolicy) {
			writeJSONError(w, http.StatusBadRequest, "ALERT_INVALID_INPUT", invalidAlertPolicyMessage)
			return
		}
		h.logError(r.Context(), "更新全局告警配置失败", err)
		writeJSONError(w, http.StatusInternalServerError, "ALERT_OPERATION_FAILED", "告警配置保存失败，请稍后重试")
		return
	}
	view := alert.MaskAlertSettings(settings)
	if auditErr := h.recordAudit(r.Context(), r, "alert.update", "alert_settings", "1", alertPolicyAuditDetail(settings)); auditErr != nil {
		h.logError(r.Context(), "记录告警配置更新审计日志失败", auditErr)
		writeJSONError(w, http.StatusInternalServerError, "ALERT_OPERATION_FAILED", "操作已完成但审计记录失败，请稍后重试")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"data":    view,
		"message": "告警配置已保存",
	})
}

func (h *Handler) handleTestAlert(w http.ResponseWriter, r *http.Request) {
	if h.alerts == nil {
		h.logError(r.Context(), "发送测试告警失败", errors.New("未配置告警存储"))
		writeJSONError(w, http.StatusInternalServerError, "ALERT_OPERATION_FAILED", "服务内部错误，请稍后重试")
		return
	}
	if err := h.alerts.SendTestAlert(r.Context()); err != nil {
		h.logError(r.Context(), "发送测试告警失败", err)
		switch {
		case errors.Is(err, alert.ErrWebhookNotConfigured):
			writeJSONError(w, http.StatusBadRequest, "ALERT_WEBHOOK_NOT_CONFIGURED", "请先通过环境变量 DINGTALK_WEBHOOK_URL 配置钉钉 Webhook 后再发送测试告警")
		case errors.Is(err, alert.ErrAlertSettingsNotFound):
			writeJSONError(w, http.StatusNotFound, "ALERT_SETTINGS_NOT_FOUND", "全局告警配置不存在")
		default:
			writeJSONError(w, http.StatusInternalServerError, "ALERT_TEST_FAILED", "发送测试告警失败，请检查环境变量注入的钉钉 Webhook 配置")
		}
		return
	}
	if auditErr := h.recordAudit(r.Context(), r, "alert.test", "alert_settings", "1", map[string]any{
		"result": "sent",
	}); auditErr != nil {
		h.logError(r.Context(), "记录测试告警审计日志失败", auditErr)
		writeJSONError(w, http.StatusInternalServerError, "ALERT_OPERATION_FAILED", "操作已完成但审计记录失败，请稍后重试")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"message": "测试告警已发送"})
}

type alertSettingsJSONInput struct {
	Enabled                 *bool `json:"enabled"`
	NotifyOnDead            *bool `json:"notify_on_dead"`
	NotifyOnLeaseExpired    *bool `json:"notify_on_lease_expired"`
	NotifyOnConsecutiveFail *bool `json:"notify_on_consecutive_fail"`
	NotifyOnDBError         *bool `json:"notify_on_db_error"`
	AggEnabled              *bool `json:"agg_enabled"`
	AggWindowSec            *int  `json:"agg_window_sec"`
	BackoffBaseSec          *int  `json:"backoff_base_sec"`
	BackoffMaxSec           *int  `json:"backoff_max_sec"`
	BackoffResetSec         *int  `json:"backoff_reset_sec"`
}

func decodeAlertSettingsInput(r *http.Request) (alertSettingsInput, error) {
	if isJSONContent(r) {
		var payload alertSettingsJSONInput
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			return alertSettingsInput{}, err
		}
		var input alertSettingsInput
		if payload.Enabled != nil {
			input.enabledSet = true
			input.params.Enabled = *payload.Enabled
		}
		if payload.NotifyOnDead != nil {
			input.notifyDeadSet = true
			input.params.NotifyOnDead = *payload.NotifyOnDead
		}
		if payload.NotifyOnLeaseExpired != nil {
			input.notifyLeaseExpiredSet = true
			input.params.NotifyOnLeaseExpired = *payload.NotifyOnLeaseExpired
		}
		if payload.NotifyOnConsecutiveFail != nil {
			input.notifyConsecutiveSet = true
			input.params.NotifyOnConsecutiveFail = *payload.NotifyOnConsecutiveFail
		}
		if payload.NotifyOnDBError != nil {
			input.notifyDBErrorSet = true
			input.params.NotifyOnDBError = *payload.NotifyOnDBError
		}
		if payload.AggEnabled != nil {
			input.aggEnabledSet = true
			input.params.AggEnabled = *payload.AggEnabled
		}
		if payload.AggWindowSec != nil {
			input.aggWindowSecSet = true
			input.params.AggWindowSec = *payload.AggWindowSec
		}
		if payload.BackoffBaseSec != nil {
			input.backoffBaseSecSet = true
			input.params.BackoffBaseSec = *payload.BackoffBaseSec
		}
		if payload.BackoffMaxSec != nil {
			input.backoffMaxSecSet = true
			input.params.BackoffMaxSec = *payload.BackoffMaxSec
		}
		if payload.BackoffResetSec != nil {
			input.backoffResetSecSet = true
			input.params.BackoffResetSec = *payload.BackoffResetSec
		}
		return input, nil
	}

	if err := r.ParseForm(); err != nil {
		return alertSettingsInput{}, err
	}
	var input alertSettingsInput
	if err := parseAlertFormBool(r, "enabled", &input.params.Enabled, &input.enabledSet); err != nil {
		return alertSettingsInput{}, err
	}
	if err := parseAlertFormBool(r, "notify_on_dead", &input.params.NotifyOnDead, &input.notifyDeadSet); err != nil {
		return alertSettingsInput{}, err
	}
	if err := parseAlertFormBool(r, "notify_on_lease_expired", &input.params.NotifyOnLeaseExpired, &input.notifyLeaseExpiredSet); err != nil {
		return alertSettingsInput{}, err
	}
	if err := parseAlertFormBool(r, "notify_on_consecutive_fail", &input.params.NotifyOnConsecutiveFail, &input.notifyConsecutiveSet); err != nil {
		return alertSettingsInput{}, err
	}
	if err := parseAlertFormBool(r, "notify_on_db_error", &input.params.NotifyOnDBError, &input.notifyDBErrorSet); err != nil {
		return alertSettingsInput{}, err
	}
	if err := parseAlertFormBool(r, "agg_enabled", &input.params.AggEnabled, &input.aggEnabledSet); err != nil {
		return alertSettingsInput{}, err
	}
	if err := parseAlertFormInt(r, "agg_window_sec", &input.params.AggWindowSec, &input.aggWindowSecSet); err != nil {
		return alertSettingsInput{}, err
	}
	if err := parseAlertFormInt(r, "backoff_base_sec", &input.params.BackoffBaseSec, &input.backoffBaseSecSet); err != nil {
		return alertSettingsInput{}, err
	}
	if err := parseAlertFormInt(r, "backoff_max_sec", &input.params.BackoffMaxSec, &input.backoffMaxSecSet); err != nil {
		return alertSettingsInput{}, err
	}
	if err := parseAlertFormInt(r, "backoff_reset_sec", &input.params.BackoffResetSec, &input.backoffResetSecSet); err != nil {
		return alertSettingsInput{}, err
	}
	return input, nil
}

func parseAlertFormBool(r *http.Request, key string, target, setFlag *bool) error {
	values, ok := r.PostForm[key]
	if !ok || len(values) == 0 {
		return nil
	}
	value, err := parseAlertBool(values[0])
	if err != nil {
		return err
	}
	*setFlag = true
	*target = value
	return nil
}

func parseAlertFormInt(r *http.Request, key string, target *int, setFlag *bool) error {
	values, ok := r.PostForm[key]
	if !ok || len(values) == 0 {
		return nil
	}
	raw := strings.TrimSpace(values[0])
	if raw == "" {
		return nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return err
	}
	*setFlag = true
	*target = value
	return nil
}

func parseAlertBool(raw string) (bool, error) {
	value := strings.ToLower(strings.TrimSpace(raw))
	switch value {
	case "", "0", "false", "off", "no":
		return false, nil
	case "1", "true", "on", "yes":
		return true, nil
	default:
		return false, strconv.ErrSyntax
	}
}
