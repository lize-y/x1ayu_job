package httpadmin

import (
	"strconv"
	"strings"

	"github.com/lize-y/x1ayu_job/internal/domain/audit"
	"github.com/lize-y/x1ayu_job/internal/platform/i18n"
)

// actionPillClass 将审计动作映射为状态胶囊样式，区分写操作、重放与普通动作。
func actionPillClass(action string) string {
	lower := strings.ToLower(strings.TrimSpace(action))
	switch {
	case strings.Contains(lower, "replay"), strings.Contains(lower, "delete"):
		return "pill pill-danger"
	case strings.Contains(lower, "create"), strings.Contains(lower, "toggle"), strings.Contains(lower, "trigger"),
		strings.Contains(lower, "rotate"), strings.Contains(lower, "clear"), strings.Contains(lower, "update"), strings.Contains(lower, "assign"),
		strings.Contains(lower, "ensure"):
		return "pill pill-warn"
	case strings.Contains(lower, "login"), strings.Contains(lower, "logout"):
		return "pill pill-neutral"
	default:
		return "pill pill-info"
	}
}

// auditActionLabel 返回审计动作的展示文案：优先使用多语言映射，未配置时保留原始动作码以便检索。
func auditActionLabel(locale, action string) string {
	trimmed := strings.TrimSpace(action)
	if trimmed == "" {
		return ""
	}
	key := "audit.action." + trimmed
	translated := i18n.T(locale, key)
	if translated == key {
		return trimmed
	}
	return translated
}

// auditSummaryText 将审计详情 JSONB 压缩为面向用户的单行摘要，避免暴露敏感字段。
func auditSummaryText(_ string, entry audit.Log) string {
	if len(entry.Detail) == 0 {
		return "-"
	}
	keys := make([]string, 0, len(entry.Detail))
	for key := range entry.Detail {
		keys = append(keys, key)
	}
	sortStrings(keys)
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		if isSensitiveDetailKey(key) {
			continue
		}
		value := detailValueText(entry.Detail[key])
		if value == "" {
			continue
		}
		parts = append(parts, key+"="+value)
	}
	if len(parts) == 0 {
		return "-"
	}
	return strings.Join(parts, " · ")
}

func sortStrings(items []string) {
	for i := 1; i < len(items); i++ {
		for j := i; j > 0 && items[j] < items[j-1]; j-- {
			items[j], items[j-1] = items[j-1], items[j]
		}
	}
}

func isSensitiveDetailKey(key string) bool {
	lower := strings.ToLower(key)
	for _, token := range []string{"secret", "password", "token", "authorization", "signature", "payload"} {
		if strings.Contains(lower, token) {
			return true
		}
	}
	return false
}

func detailValueText(raw any) string {
	switch v := raw.(type) {
	case nil:
		return ""
	case string:
		return v
	case bool:
		if v {
			return "true"
		}
		return "false"
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	case []any:
		items := make([]string, 0, len(v))
		for _, item := range v {
			items = append(items, detailValueText(item))
		}
		return strings.Join(items, ",")
	default:
		return ""
	}
}

// auditActionOptions 返回审计日志筛选下拉可选的预置动作列表。
func auditActionOptions() []string {
	return []string{
		"endpoint.create",
		"endpoint.toggle",
		"endpoint.rotate_key",
		"endpoint.clear_secondary_key",
		"job.create",
		"job.toggle",
		"job.trigger",
		"run.replay",
		"run.replay_batch",
		"user.create",
		"user.assign_roles",
		"role.create",
		"role.assign_permissions",
		"alert.update",
	}
}
