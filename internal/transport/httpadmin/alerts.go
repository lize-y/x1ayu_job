package httpadmin

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/lize-y/x1ayu_job/internal/domain/queue"
)

// AlertAPI 为管理台告警配置处理器依赖的最小领域接口。
type AlertAPI interface {
	Get(ctx context.Context) (queue.AlertSettings, error)
	Update(ctx context.Context, input queue.UpdateAlertSettingsParams) (queue.AlertSettings, error)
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

type alertSettingsInput struct {
	params                queue.UpdateAlertSettingsParams
	enabledSet            bool
	notifyDeadSet         bool
	notifyLeaseExpiredSet bool
	notifyConsecutiveSet  bool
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
		if errors.Is(err, queue.ErrAlertSettingsNotFound) {
			writeJSONError(w, http.StatusNotFound, "ALERT_SETTINGS_NOT_FOUND", "全局告警配置不存在")
			return
		}
		writeJSONError(w, http.StatusInternalServerError, "ALERT_OPERATION_FAILED", "服务内部错误，请稍后重试")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": queue.MaskAlertSettings(settings)})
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
	if !input.enabledSet || !input.notifyDeadSet || !input.notifyLeaseExpiredSet || !input.notifyConsecutiveSet {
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
	}

	settings, err := h.alerts.Update(r.Context(), params)
	if err != nil {
		h.logError(r.Context(), "更新全局告警配置失败", err)
		writeJSONError(w, http.StatusInternalServerError, "ALERT_OPERATION_FAILED", "告警配置保存失败，请稍后重试")
		return
	}
	view := queue.MaskAlertSettings(settings)
	if auditErr := h.recordAudit(r.Context(), r, "alert.update", "alert_settings", "1", map[string]any{
		"enabled":                    view.Enabled,
		"webhook_configured":         view.WebhookConfigured,
		"secret_configured":          view.SecretConfigured,
		"notify_on_dead":             view.NotifyOnDead,
		"notify_on_lease_expired":    view.NotifyOnLeaseExpired,
		"notify_on_consecutive_fail": view.NotifyOnConsecutiveFail,
	}); auditErr != nil {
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
		case errors.Is(err, queue.ErrWebhookNotConfigured):
			writeJSONError(w, http.StatusBadRequest, "ALERT_WEBHOOK_NOT_CONFIGURED", "请先配置钉钉 Webhook 后再发送测试告警")
		case errors.Is(err, queue.ErrAlertSettingsNotFound):
			writeJSONError(w, http.StatusNotFound, "ALERT_SETTINGS_NOT_FOUND", "全局告警配置不存在")
		default:
			writeJSONError(w, http.StatusInternalServerError, "ALERT_TEST_FAILED", "发送测试告警失败，请检查钉钉 Webhook 配置")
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
	Enabled                 *bool   `json:"enabled"`
	WebhookURL              *string `json:"webhook_url"`
	Secret                  *string `json:"secret"`
	NotifyOnDead            *bool   `json:"notify_on_dead"`
	NotifyOnLeaseExpired    *bool   `json:"notify_on_lease_expired"`
	NotifyOnConsecutiveFail *bool   `json:"notify_on_consecutive_fail"`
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
		if payload.WebhookURL != nil {
			input.params.WebhookURL = *payload.WebhookURL
		}
		if payload.Secret != nil {
			input.params.Secret = *payload.Secret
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
		return input, nil
	}

	if err := r.ParseForm(); err != nil {
		return alertSettingsInput{}, err
	}
	enabled, err := parseAlertBool(r.PostFormValue("enabled"))
	if err != nil {
		return alertSettingsInput{}, err
	}
	notifyDead, err := parseAlertBool(r.PostFormValue("notify_on_dead"))
	if err != nil {
		return alertSettingsInput{}, err
	}
	notifyLease, err := parseAlertBool(r.PostFormValue("notify_on_lease_expired"))
	if err != nil {
		return alertSettingsInput{}, err
	}
	notifyConsecutive, err := parseAlertBool(r.PostFormValue("notify_on_consecutive_fail"))
	if err != nil {
		return alertSettingsInput{}, err
	}
	return alertSettingsInput{
		params: queue.UpdateAlertSettingsParams{
			Enabled:                 enabled,
			WebhookURL:              strings.TrimSpace(r.PostFormValue("webhook_url")),
			Secret:                  r.PostFormValue("secret"),
			NotifyOnDead:            notifyDead,
			NotifyOnLeaseExpired:    notifyLease,
			NotifyOnConsecutiveFail: notifyConsecutive,
		},
		enabledSet:            true,
		notifyDeadSet:         true,
		notifyLeaseExpiredSet: true,
		notifyConsecutiveSet:  true,
	}, nil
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
