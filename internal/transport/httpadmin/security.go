package httpadmin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"html"
	"net/http"
	"net/netip"
	"strings"
	"time"

	"github.com/lize-y/x1ayu_job/internal/domain/perm"
	"github.com/lize-y/x1ayu_job/internal/platform/i18n"
	"github.com/lize-y/x1ayu_job/internal/platform/ipallow"
)

// IPAllowlistAPI 为管理台安全配置处理器依赖的最小白名单存储接口。
type IPAllowlistAPI interface {
	ClientIP(r *http.Request) netip.Addr
	GetView(ctx context.Context, currentClientIP string) (ipallow.View, error)
	Update(ctx context.Context, input ipallow.Policy, currentClientIP netip.Addr) (ipallow.Policy, time.Time, error)
}

const (
	maxSecurityBodyBytes = 64 * 1024

	defaultSecurityTitle                   = "安全配置"
	defaultSecurityInvalidInputMessage     = "安全配置参数不合法，请检查后重试"
	defaultSecurityInvalidEntryMessage     = "白名单格式不合法：请填写合法的单 IP 或 CIDR 网段（每行或逗号分隔）"
	defaultSecuritySelfLockoutMessage      = "当前访问 IP 不在管理台白名单内，为防止自锁已拒绝保存"
	defaultSecuritySaveFailedMessage       = "安全配置保存失败，请稍后重试"
	defaultSecuritySaveSuccessMessage      = "安全配置已保存"
	defaultSecurityStoreUnavailableMessage = "安全配置服务暂不可用"
)

// cidrListInput 兼容 JSON 中以字符串（多行/逗号分隔）或字符串数组提交的 IP/CIDR 列表。
type cidrListInput struct {
	items []string
}

// UnmarshalJSON 支持 "a,b\nc" 字符串与 ["a","b"] 数组两种 JSON 形态。
func (c *cidrListInput) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		c.items = nil
		return nil
	}
	if trimmed[0] == '[' {
		var items []string
		if err := json.Unmarshal(trimmed, &items); err != nil {
			return err
		}
		c.items = items
		return nil
	}
	var raw string
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return err
	}
	c.items = []string{raw}
	return nil
}

type securityJSONInput struct {
	AdminEnabled   bool          `json:"admin_enabled"`
	AdminCIDRs     cidrListInput `json:"admin_cidrs"`
	MetricsEnabled bool          `json:"metrics_enabled"`
	MetricsCIDRs   cidrListInput `json:"metrics_cidrs"`
}

// decodeSecurityPolicy 解析 JSON 或 form 提交的安全配置，统一转换为 ipallow.Policy。
func decodeSecurityPolicy(r *http.Request) (ipallow.Policy, error) {
	if isJSONContent(r) {
		var payload securityJSONInput
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			return ipallow.Policy{}, err
		}
		return ipallow.Policy{
			AdminEnabled:   payload.AdminEnabled,
			AdminCIDRs:     append([]string(nil), payload.AdminCIDRs.items...),
			MetricsEnabled: payload.MetricsEnabled,
			MetricsCIDRs:   append([]string(nil), payload.MetricsCIDRs.items...),
		}, nil
	}

	if err := r.ParseForm(); err != nil {
		return ipallow.Policy{}, err
	}
	adminEnabled, err := parseSecurityFormBool(r, "admin_enabled")
	if err != nil {
		return ipallow.Policy{}, err
	}
	metricsEnabled, err := parseSecurityFormBool(r, "metrics_enabled")
	if err != nil {
		return ipallow.Policy{}, err
	}
	return ipallow.Policy{
		AdminEnabled:   adminEnabled,
		AdminCIDRs:     append([]string(nil), r.PostForm["admin_cidrs"]...),
		MetricsEnabled: metricsEnabled,
		MetricsCIDRs:   append([]string(nil), r.PostForm["metrics_cidrs"]...),
	}, nil
}

func parseSecurityFormBool(r *http.Request, key string) (bool, error) {
	values, ok := r.PostForm[key]
	if !ok || len(values) == 0 {
		return false, nil
	}
	// 表单中可能同时提交隐藏字段与勾选值，取最后一个值作为最终状态。
	return parseAlertBool(values[len(values)-1])
}

// securityClientIP 解析当前请求的真实客户端 IP 文本，无法解析时返回空字符串。
func securityClientIP(api IPAllowlistAPI, r *http.Request) (addr netip.Addr, text string) {
	if api == nil {
		return netip.Addr{}, ""
	}
	addr = api.ClientIP(r)
	if !addr.IsValid() {
		return addr, ""
	}
	return addr, addr.String()
}

// securityUpdateErrorMessage 将白名单校验错误映射为状态码与清晰中文提示。
func securityUpdateErrorMessage(r *http.Request, err error) (status int, message string) {
	locale := localeFromRequest(r)
	switch {
	case errors.Is(err, ipallow.ErrInvalidEntry):
		return http.StatusBadRequest, strOrFallback(i18n.T(locale, "security.invalid_entry"), defaultSecurityInvalidEntryMessage)
	case errors.Is(err, ipallow.ErrSelfLockout):
		return http.StatusBadRequest, strOrFallback(i18n.T(locale, "security.self_lockout"), defaultSecuritySelfLockoutMessage)
	default:
		return http.StatusInternalServerError, strOrFallback(i18n.T(locale, "security.action_failed"), defaultSecuritySaveFailedMessage)
	}
}

// securityPolicyAuditDetail 组装安全白名单更新审计详情，仅记录策略字段。
func securityPolicyAuditDetail(policy ipallow.Policy, updatedAt time.Time) map[string]any {
	detail := map[string]any{
		"admin_enabled":   policy.AdminEnabled,
		"admin_cidrs":     append([]string(nil), policy.AdminCIDRs...),
		"metrics_enabled": policy.MetricsEnabled,
		"metrics_cidrs":   append([]string(nil), policy.MetricsCIDRs...),
	}
	if !updatedAt.IsZero() {
		detail["updated_at"] = updatedAt.UTC().Format(time.RFC3339)
	}
	return detail
}

func (h *Handler) handleGetIPAllowlist(w http.ResponseWriter, r *http.Request) {
	if h.ipAllow == nil {
		h.logError(r.Context(), "读取 IP 白名单失败", errors.New("未配置 IP 白名单存储"))
		writeJSONError(w, http.StatusInternalServerError, "SECURITY_OPERATION_FAILED", defaultSecuritySaveFailedMessage)
		return
	}
	_, clientIPText := securityClientIP(h.ipAllow, r)
	view, err := h.ipAllow.GetView(r.Context(), clientIPText)
	if err != nil {
		h.logError(r.Context(), "读取 IP 白名单配置失败", err)
		writeJSONError(w, http.StatusInternalServerError, "SECURITY_OPERATION_FAILED", defaultSecuritySaveFailedMessage)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": view})
}

func (h *Handler) handleUpdateIPAllowlist(w http.ResponseWriter, r *http.Request) {
	if h.ipAllow == nil {
		h.logError(r.Context(), "保存 IP 白名单失败", errors.New("未配置 IP 白名单存储"))
		writeJSONError(w, http.StatusInternalServerError, "SECURITY_OPERATION_FAILED", defaultSecuritySaveFailedMessage)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxSecurityBodyBytes)
	policy, err := decodeSecurityPolicy(r)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "SECURITY_INVALID_INPUT", defaultSecurityInvalidInputMessage)
		return
	}
	clientIP, _ := securityClientIP(h.ipAllow, r)
	updated, updatedAt, updateErr := h.ipAllow.Update(r.Context(), policy, clientIP)
	if updateErr != nil {
		status, message := securityUpdateErrorMessage(r, updateErr)
		if status >= http.StatusInternalServerError {
			h.logError(r.Context(), "保存 IP 白名单配置失败", updateErr)
			message = defaultSecuritySaveFailedMessage
		}
		writeJSONError(w, status, "SECURITY_INVALID_INPUT", message)
		return
	}
	if auditErr := h.recordAudit(r.Context(), r, "security.ip_allowlist.update", "system_configs", "security.ip_allowlist", securityPolicyAuditDetail(updated, updatedAt)); auditErr != nil {
		h.logError(r.Context(), "记录 IP 白名单更新审计日志失败", auditErr)
		writeJSONError(w, http.StatusInternalServerError, "SECURITY_OPERATION_FAILED", "操作已完成但审计记录失败，请稍后重试")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"data":       updated,
		"updated_at": updatedAt,
		"message":    defaultSecuritySaveSuccessMessage,
	})
}

func (h *Handler) handleSecurityPage(w http.ResponseWriter, r *http.Request) {
	page, err := h.loadSecurityPage(r, "", "")
	if err != nil {
		h.logError(r.Context(), "加载安全配置页面失败", err)
		writeGenericError(w, r, http.StatusInternalServerError)
		return
	}
	if isAPIRequest(r) {
		writeJSON(w, http.StatusOK, map[string]any{"data": page.View, "store_available": page.StoreAvailable})
		return
	}
	if err := h.renderer.Render(w, "security", "", http.StatusOK, page); err != nil {
		h.renderFailed(r.Context(), err)
		writeGenericError(w, r, http.StatusInternalServerError)
	}
}

func (h *Handler) handleSecuritySubmit(w http.ResponseWriter, r *http.Request) {
	if h.ipAllow == nil {
		h.respondSecurityResult(w, r, http.StatusServiceUnavailable, strOrFallback(i18n.T(localeFromRequest(r), "security.store_unavailable"), defaultSecurityStoreUnavailableMessage))
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxSecurityBodyBytes)
	policy, err := decodeSecurityPolicy(r)
	if err != nil {
		h.respondSecurityResult(w, r, http.StatusBadRequest, strOrFallback(i18n.T(localeFromRequest(r), "security.invalid_input"), defaultSecurityInvalidInputMessage))
		return
	}
	clientIP, _ := securityClientIP(h.ipAllow, r)
	updated, updatedAt, updateErr := h.ipAllow.Update(r.Context(), policy, clientIP)
	if updateErr != nil {
		status, message := securityUpdateErrorMessage(r, updateErr)
		if status >= http.StatusInternalServerError {
			h.logError(r.Context(), "保存 IP 白名单配置失败", updateErr)
			message = strOrFallback(i18n.T(localeFromRequest(r), "security.action_failed"), defaultSecuritySaveFailedMessage)
		}
		h.respondSecurityResult(w, r, status, message)
		return
	}
	if auditErr := h.recordAudit(r.Context(), r, "security.ip_allowlist.update", "system_configs", "security.ip_allowlist", securityPolicyAuditDetail(updated, updatedAt)); auditErr != nil {
		h.logError(r.Context(), "记录 IP 白名单更新审计日志失败", auditErr)
		h.respondSecurityResult(w, r, http.StatusInternalServerError, "操作已完成但审计记录失败，请稍后重试")
		return
	}
	h.respondSecurityResult(w, r, http.StatusOK, strOrFallback(i18n.T(localeFromRequest(r), "security.save_success"), defaultSecuritySaveSuccessMessage))
}

func (h *Handler) respondSecurityResult(w http.ResponseWriter, r *http.Request, status int, message string) {
	if isAPIRequest(r) {
		if status >= http.StatusOK && status < http.StatusMultipleChoices {
			writeJSON(w, status, map[string]string{"message": message})
			return
		}
		writeJSONError(w, status, "SECURITY_OPERATION_FAILED", message)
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
		w.WriteHeader(status)
		if _, err := w.Write([]byte(fragment)); err != nil {
			h.logError(r.Context(), "写入安全配置结果片段失败", err)
		}
		return
	}
	page, err := h.loadSecurityPage(r, "", "")
	if err != nil {
		h.logError(r.Context(), "加载安全配置错误页面失败", err)
		writeGenericError(w, r, http.StatusInternalServerError)
		return
	}
	if status >= http.StatusBadRequest {
		page.Error = message
		page.BasePage.Error = message
	} else {
		page.Message = message
		page.BasePage.Message = message
	}
	if err := h.renderer.Render(w, "security", "", status, page); err != nil {
		h.renderFailed(r.Context(), err)
		writeGenericError(w, r, status)
	}
}

func (h *Handler) loadSecurityPage(r *http.Request, message, errorMessage string) (SecurityPage, error) {
	locale := localeFromRequest(r)
	base, err := h.basePage(r, strOrFallback(i18n.T(locale, "security.title"), defaultSecurityTitle))
	if err != nil {
		return SecurityPage{}, err
	}
	base.Message = message
	base.Error = errorMessage

	policy := ipallow.DefaultPolicy()
	view := ipallow.View{
		AdminEnabled:      policy.AdminEnabled,
		AdminCIDRs:        append([]string{}, policy.AdminCIDRs...),
		MetricsEnabled:    policy.MetricsEnabled,
		MetricsCIDRs:      append([]string{}, policy.MetricsCIDRs...),
		BuiltinLocalCIDRs: []string{},
		TrustedProxies:    []string{},
	}
	page := SecurityPage{
		BasePage:       base,
		StoreAvailable: h.ipAllow != nil,
		Editable:       h.ipAllow != nil && hasAnyPerm(base.Permissions, perm.SecurityWrite, perm.SystemManage),
		View:           view,
		Message:        message,
		Error:          errorMessage,
	}
	if h.ipAllow != nil {
		_, clientIPText := securityClientIP(h.ipAllow, r)
		loaded, viewErr := h.ipAllow.GetView(r.Context(), clientIPText)
		if viewErr != nil {
			h.logError(r.Context(), "读取 IP 白名单视图失败", viewErr)
			if page.Error == "" {
				page.Error = strOrFallback(i18n.T(locale, "security.action_failed"), defaultSecuritySaveFailedMessage)
				page.BasePage.Error = page.Error
			}
		} else {
			page.View = loaded
		}
	}
	page.AdminCIDRsText = strings.Join(page.View.AdminCIDRs, "\n")
	page.MetricsCIDRsText = strings.Join(page.View.MetricsCIDRs, "\n")
	return page, nil
}
