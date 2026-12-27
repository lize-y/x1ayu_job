package httpadmin

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lize-y/x1ayu_job/internal/domain/scheduler"
)

// EndpointView 为接入点脱敏后的页面与 API 视图，不包含任何密钥明文。
type EndpointView struct {
	ID                        int64     `json:"id"`
	ProjectID                 string    `json:"project_id"`
	Name                      string    `json:"name"`
	BaseURL                   string    `json:"base_url"`
	ActiveKeyID               string    `json:"active_key_id"`
	ActiveSecretConfigured    bool      `json:"active_credential_configured"`
	SecondaryKeyID            string    `json:"secondary_key_id"`
	SecondarySecretConfigured bool      `json:"secondary_credential_configured"`
	HTTPTimeoutMS             int       `json:"http_timeout_ms"`
	Status                    string    `json:"status"`
	AlertMode                 string    `json:"alert_mode"`
	AlertWebhookConfigured    bool      `json:"alert_webhook_configured"`
	AlertSecretConfigured     bool      `json:"alert_secret_configured"`
	JobCount                  int       `json:"job_count"`
	CreatedAt                 time.Time `json:"created_at"`
	UpdatedAt                 time.Time `json:"updated_at"`
}

// EndpointsPage 为接入点管理页面视图数据。
type EndpointsPage struct {
	BasePage
	Endpoints []EndpointView
}

func toEndpointView(ep scheduler.ProjectEndpoint) EndpointView {
	alertMode := ep.AlertMode
	if alertMode == "" {
		alertMode = scheduler.AlertModeGlobal
	}
	return EndpointView{
		ID:                        ep.ID,
		ProjectID:                 ep.ProjectID,
		Name:                      ep.Name,
		BaseURL:                   ep.BaseURL,
		ActiveKeyID:               ep.ActiveKeyID,
		ActiveSecretConfigured:    ep.ActiveSecret != "",
		SecondaryKeyID:            ep.SecondaryKeyID,
		SecondarySecretConfigured: ep.SecondarySecret != "",
		HTTPTimeoutMS:             ep.HTTPTimeoutMS,
		Status:                    ep.Status,
		AlertMode:                 alertMode,
		AlertWebhookConfigured:    ep.AlertWebhookURL != "",
		AlertSecretConfigured:     ep.AlertSecret != "",
		CreatedAt:                 ep.CreatedAt,
		UpdatedAt:                 ep.UpdatedAt,
	}
}

func (h *Handler) handleListEndpoints(w http.ResponseWriter, r *http.Request) {
	page, err := h.loadEndpointsPage(r, "", "")
	if err != nil {
		h.logError(r.Context(), "加载接入点管理页面失败", err)
		writeGenericError(w, r, http.StatusInternalServerError)
		return
	}
	if isAPIRequest(r) {
		writeJSON(w, http.StatusOK, map[string]any{"data": page.Endpoints})
		return
	}
	fragment := ""
	if isHXRequest(r) {
		fragment = "endpoints_table"
	}
	h.renderEndpointsPage(w, r, fragment, http.StatusOK, page)
}

func (h *Handler) handleCreateEndpoint(w http.ResponseWriter, r *http.Request) {
	input, err := decodeEndpointInput(r)
	if err != nil {
		h.respondEndpointsError(w, r, http.StatusBadRequest, "接入点参数不合法，请检查后重试")
		return
	}
	if h.endpoints == nil {
		h.logError(r.Context(), "创建接入点失败", fmt.Errorf("未配置调度存储"))
		h.respondEndpointsError(w, r, http.StatusInternalServerError, "服务内部错误，请稍后重试")
		return
	}

	endpoint, err := h.endpoints.CreateEndpoint(r.Context(), input)
	if err != nil {
		h.logError(r.Context(), "创建接入点失败", err)
		status, message := errorMessageFor(err)
		h.respondEndpointsError(w, r, status, message)
		return
	}

	if auditErr := h.recordAudit(r.Context(), r, "endpoint.create", "endpoint", endpoint.ProjectID, map[string]any{
		"project_id":       endpoint.ProjectID,
		"name":             endpoint.Name,
		"base_url":         endpoint.BaseURL,
		"active_key_id":    endpoint.ActiveKeyID,
		"secondary_key_id": endpoint.SecondaryKeyID,
		"http_timeout_ms":  endpoint.HTTPTimeoutMS,
		"status":           endpoint.Status,
		"alert_mode":       toEndpointView(endpoint).AlertMode,
	}); auditErr != nil {
		h.logError(r.Context(), "记录接入点创建审计日志失败", auditErr)
		h.respondEndpointsError(w, r, http.StatusInternalServerError, "操作已完成但审计记录失败，请稍后重试")
		return
	}

	if isAPIRequest(r) {
		writeJSON(w, http.StatusCreated, map[string]any{"data": toEndpointView(endpoint)})
		return
	}
	if isHXRequest(r) {
		page, loadErr := h.loadEndpointsPage(r, "接入点创建成功，密钥已保存且不再明文展示", "")
		if loadErr != nil {
			h.logError(r.Context(), "创建接入点后加载页面失败", loadErr)
			writeGenericError(w, r, http.StatusInternalServerError)
			return
		}
		h.renderEndpointsPage(w, r, "endpoints_table", http.StatusOK, page)
		return
	}
	http.Redirect(w, r, "/endpoints", http.StatusSeeOther)
}

func (h *Handler) handleToggleEndpoint(w http.ResponseWriter, r *http.Request) {
	projectID := strings.TrimSpace(r.PathValue("project_id"))
	if projectID == "" {
		h.respondEndpointsError(w, r, http.StatusBadRequest, "项目标识不合法")
		return
	}
	if h.endpoints == nil {
		h.logError(r.Context(), "切换接入点状态失败", fmt.Errorf("未配置调度存储"))
		h.respondEndpointsError(w, r, http.StatusInternalServerError, "服务内部错误，请稍后重试")
		return
	}

	endpoint, err := h.endpoints.ToggleEndpointStatus(r.Context(), projectID)
	if err != nil {
		h.logError(r.Context(), "切换接入点状态失败", err)
		status, message := errorMessageFor(err)
		h.respondEndpointsError(w, r, status, message)
		return
	}
	if auditErr := h.recordAudit(r.Context(), r, "endpoint.toggle", "endpoint", endpoint.ProjectID, map[string]any{
		"project_id": endpoint.ProjectID,
		"status":     endpoint.Status,
	}); auditErr != nil {
		h.logError(r.Context(), "记录接入点状态切换审计日志失败", auditErr)
		h.respondEndpointsError(w, r, http.StatusInternalServerError, "操作已完成但审计记录失败，请稍后重试")
		return
	}

	if isAPIRequest(r) {
		writeJSON(w, http.StatusOK, map[string]any{"data": toEndpointView(endpoint)})
		return
	}
	if isHXRequest(r) {
		page, loadErr := h.loadEndpointsPage(r, fmt.Sprintf("接入点状态已切换为 %s", endpoint.Status), "")
		if loadErr != nil {
			h.logError(r.Context(), "切换接入点状态后加载页面失败", loadErr)
			writeGenericError(w, r, http.StatusInternalServerError)
			return
		}
		h.renderEndpointsPage(w, r, "endpoints_table", http.StatusOK, page)
		return
	}
	http.Redirect(w, r, "/endpoints", http.StatusSeeOther)
}

func (h *Handler) handleRotateEndpointKey(w http.ResponseWriter, r *http.Request) {
	projectID := strings.TrimSpace(r.PathValue("project_id"))
	if projectID == "" {
		h.respondEndpointsError(w, r, http.StatusBadRequest, "项目标识不合法")
		return
	}
	newKeyID, newSecret, err := decodeRotateEndpointKeyInput(r)
	if err != nil || newKeyID == "" || strings.TrimSpace(newSecret) == "" {
		h.respondEndpointsError(w, r, http.StatusBadRequest, "轮换密钥参数不合法，请检查后重试")
		return
	}
	if h.endpoints == nil {
		h.logError(r.Context(), "轮换接入点密钥失败", fmt.Errorf("未配置调度存储"))
		h.respondEndpointsError(w, r, http.StatusInternalServerError, "服务内部错误，请稍后重试")
		return
	}

	endpoint, err := h.endpoints.RotateEndpointKey(r.Context(), projectID, newKeyID, newSecret)
	if err != nil {
		h.logError(r.Context(), "轮换接入点密钥失败", err)
		status, message := errorMessageFor(err)
		h.respondEndpointsError(w, r, status, message)
		return
	}
	if auditErr := h.recordAudit(r.Context(), r, "endpoint.rotate_key", "endpoint", endpoint.ProjectID, map[string]any{
		"old_key_id": endpoint.SecondaryKeyID,
		"new_key_id": endpoint.ActiveKeyID,
	}); auditErr != nil {
		h.logError(r.Context(), "记录接入点密钥轮换审计日志失败", auditErr)
		h.respondEndpointsError(w, r, http.StatusInternalServerError, "操作已完成但审计记录失败，请稍后重试")
		return
	}

	if isAPIRequest(r) {
		writeJSON(w, http.StatusOK, map[string]any{"data": toEndpointView(endpoint)})
		return
	}
	if isHXRequest(r) {
		page, loadErr := h.loadEndpointsPage(r, "密钥轮换成功，旧密钥已进入过渡期，下游切换完成后可清理备 Key", "")
		if loadErr != nil {
			h.logError(r.Context(), "轮换接入点密钥后加载页面失败", loadErr)
			writeGenericError(w, r, http.StatusInternalServerError)
			return
		}
		w.Header().Set("HX-Trigger", "close-dialog")
		h.renderEndpointsPage(w, r, "endpoints_table", http.StatusOK, page)
		return
	}
	http.Redirect(w, r, "/endpoints", http.StatusSeeOther)
}

func (h *Handler) handleClearEndpointSecondaryKey(w http.ResponseWriter, r *http.Request) {
	projectID := strings.TrimSpace(r.PathValue("project_id"))
	if projectID == "" {
		h.respondEndpointsError(w, r, http.StatusBadRequest, "项目标识不合法")
		return
	}
	if h.endpoints == nil {
		h.logError(r.Context(), "清理接入点备密钥失败", fmt.Errorf("未配置调度存储"))
		h.respondEndpointsError(w, r, http.StatusInternalServerError, "服务内部错误，请稍后重试")
		return
	}

	endpoint, err := h.endpoints.ClearEndpointSecondaryKey(r.Context(), projectID)
	if err != nil {
		h.logError(r.Context(), "清理接入点备密钥失败", err)
		status, message := errorMessageFor(err)
		h.respondEndpointsError(w, r, status, message)
		return
	}
	if auditErr := h.recordAudit(r.Context(), r, "endpoint.clear_secondary_key", "endpoint", endpoint.ProjectID, map[string]any{
		"project_id":            endpoint.ProjectID,
		"active_key_id":         endpoint.ActiveKeyID,
		"secondary_key_cleared": true,
	}); auditErr != nil {
		h.logError(r.Context(), "记录清理接入点备密钥审计日志失败", auditErr)
		h.respondEndpointsError(w, r, http.StatusInternalServerError, "操作已完成但审计记录失败，请稍后重试")
		return
	}

	if isAPIRequest(r) {
		writeJSON(w, http.StatusOK, map[string]any{"data": toEndpointView(endpoint)})
		return
	}
	if isHXRequest(r) {
		page, loadErr := h.loadEndpointsPage(r, "备 Key 已清理，后续仅使用当前主 Key 校验", "")
		if loadErr != nil {
			h.logError(r.Context(), "清理接入点备密钥后加载页面失败", loadErr)
			writeGenericError(w, r, http.StatusInternalServerError)
			return
		}
		w.Header().Set("HX-Trigger", "close-dialog")
		h.renderEndpointsPage(w, r, "endpoints_table", http.StatusOK, page)
		return
	}
	http.Redirect(w, r, "/endpoints", http.StatusSeeOther)
}

func (h *Handler) respondEndpointsError(w http.ResponseWriter, r *http.Request, status int, message string) {
	if isAPIRequest(r) {
		writeJSONError(w, status, "ENDPOINT_OPERATION_FAILED", message)
		return
	}
	page, err := h.loadEndpointsPage(r, "", message)
	if err != nil {
		h.logError(r.Context(), "加载接入点错误页面失败", err)
		writeGenericError(w, r, http.StatusInternalServerError)
		return
	}
	fragment := ""
	renderStatus := status
	if isHXRequest(r) {
		fragment = "endpoints_table"
		renderStatus = http.StatusOK
	}
	h.renderEndpointsPage(w, r, fragment, renderStatus, page)
}

func (h *Handler) loadEndpointsPage(r *http.Request, message, errorMessage string) (EndpointsPage, error) {
	base, err := h.basePage(r, "接入点管理")
	if err != nil {
		return EndpointsPage{}, err
	}
	base.Message = message
	base.Error = errorMessage

	if h.endpoints == nil || h.jobs == nil {
		return EndpointsPage{}, fmt.Errorf("admin: 未配置调度存储")
	}
	endpoints, err := h.endpoints.ListEndpoints(r.Context())
	if err != nil {
		return EndpointsPage{}, fmt.Errorf("admin: 查询接入点列表失败: %w", err)
	}
	defs, err := h.jobs.ListJobDefinitions(r.Context())
	if err != nil {
		return EndpointsPage{}, fmt.Errorf("admin: 查询任务定义统计失败: %w", err)
	}
	jobCounts := make(map[string]int, len(endpoints))
	for i := range defs {
		jobCounts[defs[i].ProjectID]++
	}
	views := make([]EndpointView, 0, len(endpoints))
	for i := range endpoints {
		view := toEndpointView(endpoints[i])
		view.JobCount = jobCounts[endpoints[i].ProjectID]
		views = append(views, view)
	}
	return EndpointsPage{BasePage: base, Endpoints: views}, nil
}

func (h *Handler) renderEndpointsPage(w http.ResponseWriter, r *http.Request, fragment string, status int, page EndpointsPage) {
	if err := h.renderer.Render(w, "endpoints", fragment, status, page); err != nil {
		h.renderFailed(r.Context(), err)
		writeGenericError(w, r, http.StatusInternalServerError)
	}
}

func decodeRotateEndpointKeyInput(r *http.Request) (newKeyID, newSecret string, err error) {
	if isJSONContent(r) {
		var payload struct {
			NewKeyID     string `json:"new_key_id"`
			NewSecret    string `json:"new_secret"`
			KeyID        string `json:"key_id"`
			Secret       string `json:"secret"`
			ActiveKeyID  string `json:"active_key_id"`
			ActiveSecret string `json:"active_secret"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			return "", "", err
		}
		return strings.TrimSpace(firstNonEmpty(payload.NewKeyID, payload.KeyID, payload.ActiveKeyID)),
			firstNonEmptyRaw(payload.NewSecret, payload.Secret, payload.ActiveSecret), nil
	}
	if err := r.ParseForm(); err != nil {
		return "", "", err
	}
	return strings.TrimSpace(firstNonEmpty(
			r.PostFormValue("new_key_id"),
			r.PostFormValue("key_id"),
			r.PostFormValue("active_key_id"),
		)), firstNonEmptyRaw(
			r.PostFormValue("new_secret"),
			r.PostFormValue("secret"),
			r.PostFormValue("active_secret"),
		), nil
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func firstNonEmptyRaw(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func decodeEndpointInput(r *http.Request) (scheduler.CreateEndpointParams, error) {
	if isJSONContent(r) {
		var payload struct {
			ProjectID       string `json:"project_id"`
			Name            string `json:"name"`
			BaseURL         string `json:"base_url"`
			ActiveKeyID     string `json:"active_key_id"`
			ActiveSecret    string `json:"active_secret"`
			SecondaryKeyID  string `json:"secondary_key_id"`
			SecondarySecret string `json:"secondary_secret"`
			HTTPTimeoutMS   int    `json:"http_timeout_ms"`
			Status          string `json:"status"`
			AlertMode       string `json:"alert_mode"`
			AlertWebhookURL string `json:"alert_webhook_url"`
			AlertSecret     string `json:"alert_secret"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			return scheduler.CreateEndpointParams{}, err
		}
		return scheduler.CreateEndpointParams{
			ProjectID:       payload.ProjectID,
			Name:            payload.Name,
			BaseURL:         payload.BaseURL,
			ActiveKeyID:     payload.ActiveKeyID,
			ActiveSecret:    payload.ActiveSecret,
			SecondaryKeyID:  payload.SecondaryKeyID,
			SecondarySecret: payload.SecondarySecret,
			HTTPTimeoutMS:   payload.HTTPTimeoutMS,
			Status:          payload.Status,
			AlertMode:       payload.AlertMode,
			AlertWebhookURL: payload.AlertWebhookURL,
			AlertSecret:     payload.AlertSecret,
		}, nil
	}

	if err := r.ParseForm(); err != nil {
		return scheduler.CreateEndpointParams{}, err
	}
	timeoutMS := 0
	if raw := strings.TrimSpace(r.PostFormValue("http_timeout_ms")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 {
			return scheduler.CreateEndpointParams{}, fmt.Errorf("无效的接入点超时时间")
		}
		timeoutMS = parsed
	}
	return scheduler.CreateEndpointParams{
		ProjectID:       strings.TrimSpace(r.PostFormValue("project_id")),
		Name:            strings.TrimSpace(r.PostFormValue("name")),
		BaseURL:         strings.TrimSpace(r.PostFormValue("base_url")),
		ActiveKeyID:     strings.TrimSpace(r.PostFormValue("active_key_id")),
		ActiveSecret:    r.PostFormValue("active_secret"),
		SecondaryKeyID:  strings.TrimSpace(r.PostFormValue("secondary_key_id")),
		SecondarySecret: r.PostFormValue("secondary_secret"),
		HTTPTimeoutMS:   timeoutMS,
		Status:          strings.TrimSpace(r.PostFormValue("status")),
		AlertMode:       strings.TrimSpace(r.PostFormValue("alert_mode")),
		AlertWebhookURL: strings.TrimSpace(r.PostFormValue("alert_webhook_url")),
		AlertSecret:     r.PostFormValue("alert_secret"),
	}, nil
}
