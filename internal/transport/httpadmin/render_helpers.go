package httpadmin

import (
	"strconv"
	"strings"

	"github.com/lize-y/x1ayu_job/internal/domain/audit"
	"github.com/lize-y/x1ayu_job/internal/domain/auth"
)

// MenuRowView 为菜单权限树形表格的单行视图，携带层级缩进与父子关系信息。
type MenuRowView struct {
	ID          int64
	IDText      string
	Parent      string
	Depth       int
	Name        string
	Type        string
	PermCode    string
	Path        string
	Status      string
	HasChildren bool
	Children    []MenuRowView
	Permissions map[string]bool
	Locale      string
}

// menuRowView 将树形节点递归转换为树形表格行视图。
func menuRowView(node auth.Menu, depth int, parentID string, perms map[string]bool, locale string) MenuRowView {
	row := MenuRowView{
		ID:          node.ID,
		IDText:      strconv.FormatInt(node.ID, 10),
		Parent:      parentID,
		Depth:       depth,
		Name:        node.Name,
		Type:        node.Type,
		PermCode:    node.PermCode,
		Path:        node.Path,
		Status:      node.Status,
		HasChildren: len(node.Children) > 0,
		Permissions: perms,
		Locale:      locale,
	}
	if len(node.Children) > 0 {
		row.Children = make([]MenuRowView, 0, len(node.Children))
		for i := range node.Children {
			child := node.Children[i]
			row.Children = append(row.Children, menuRowView(child, depth+1, strconv.FormatInt(node.ID, 10), perms, locale))
		}
	}
	return row
}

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

// auditActionLabel 返回审计动作的简短展示文案，保留原始动作码以保证可检索性。
func auditActionLabel(action string) string {
	return strings.TrimSpace(action)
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
		"role.assign_menus",
		"menu.create",
		"alert.update",
	}
}
