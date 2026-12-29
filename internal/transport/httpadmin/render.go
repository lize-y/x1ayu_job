package httpadmin

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"html/template"
	"io/fs"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/lize-y/x1ayu_job/internal/domain/auth"
	"github.com/lize-y/x1ayu_job/internal/domain/scheduler"
	"github.com/lize-y/x1ayu_job/internal/platform/i18n"
	"github.com/lize-y/x1ayu_job/internal/platform/ipallow"
	"github.com/lize-y/x1ayu_job/web"
)

// SecurityPage 为安全配置（IP 白名单）页面视图数据。
type SecurityPage struct {
	BasePage
	StoreAvailable   bool
	Editable         bool
	View             ipallow.View
	AdminCIDRsText   string
	MetricsCIDRsText string
	Message          string
	Error            string
}

// Renderer 负责加载并渲染管理台完整页面与 htmx 局部片段模板。
type Renderer struct {
	pages map[string]*template.Template
	asset http.Handler
}

// NewRenderer 从内嵌模板文件系统解析所有管理台页面模板。
func NewRenderer() (*Renderer, error) {
	funcs := template.FuncMap{
		"hasRoleID":        hasRoleID,
		"hasString":        hasString,
		"roleHasPerm":      roleHasPerm,
		"pathEscape":       url.PathEscape,
		"formatTime":       formatTime,
		"formatTimePtr":    formatTimePtr,
		"formatIntPtr":     formatIntPtr,
		"formatStringPtr":  formatStringPtr,
		"t":                translate,
		"statusPill":       statusPillClass,
		"outcomePill":      outcomePillClass,
		"assetURL":         assetURL,
		"hasPerm":          hasPerm,
		"hasAnyPerm":       hasAnyPerm,
		"userInitial":      userInitial,
		"langURL":          langURL,
		"queryURL":         queryURL,
		"urlQuery":         url.QueryEscape,
		"runsURL":          runsURL,
		"statusLabel":      statusLabel,
		"formatClock":      formatClock,
		"actionPill":       actionPillClass,
		"auditSummary":     auditSummaryText,
		"auditActionLabel": auditActionLabel,
	}

	base, err := template.New("layout").Funcs(funcs).ParseFS(web.Templates, "templates/layout.html")
	if err != nil {
		return nil, fmt.Errorf("admin: 解析布局模板失败: %w", err)
	}

	files := map[string]string{
		"login":      "login.html",
		"dashboard":  "dashboard.html",
		"users":      "users.html",
		"roles":      "roles.html",
		"endpoints":  "endpoints.html",
		"jobs":       "jobs.html",
		"runs":       "runs.html",
		"run_detail": "run_detail.html",
		"audit":      "audit.html",
		"alerts":     "alerts.html",
		"security":   "security.html",
	}

	pages := make(map[string]*template.Template, len(files))
	for page, file := range files {
		cloned, cloneErr := base.Clone()
		if cloneErr != nil {
			return nil, fmt.Errorf("admin: 克隆模板集合失败: %w", cloneErr)
		}
		if _, parseErr := cloned.ParseFS(web.Templates, "templates/"+file); parseErr != nil {
			return nil, fmt.Errorf("admin: 解析页面模板 %s 失败: %w", file, parseErr)
		}
		pages[page] = cloned
	}

	staticFS, err := fs.Sub(web.Static, "static")
	if err != nil {
		return nil, fmt.Errorf("admin: 加载静态资源失败: %w", err)
	}

	return &Renderer{
		pages: pages,
		asset: http.FileServer(http.FS(staticFS)),
	}, nil
}

// AssetHandler 返回管理台静态资源处理器，挂载在 /static/ 前缀下。
func (r *Renderer) AssetHandler() http.Handler {
	return r.asset
}

// Render 渲染完整页面（fragment 为空）或指定 htmx 局部片段。
func (r *Renderer) Render(w http.ResponseWriter, page, fragment string, status int, data any) error {
	tmpl, ok := r.pages[page]
	if !ok {
		return fmt.Errorf("admin: 未找到页面模板 %q", page)
	}
	name := "layout"
	if fragment != "" {
		name = fragment
	}

	var buf bytes.Buffer
	if err := tmpl.ExecuteTemplate(&buf, name, data); err != nil {
		return fmt.Errorf("admin: 执行模板 %q 失败: %w", name, err)
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	if _, err := buf.WriteTo(w); err != nil {
		return fmt.Errorf("admin: 写入模板响应失败: %w", err)
	}
	return nil
}

func hasRoleID(roles []auth.Role, id int64) bool {
	for i := range roles {
		if roles[i].ID == id {
			return true
		}
	}
	return false
}

// hasString 判断字符串切片中是否包含目标值，供模板渲染权限码勾选态。
func hasString(items []string, target string) bool {
	for _, item := range items {
		if item == target {
			return true
		}
	}
	return false
}

// roleHasPerm 判断角色已分配的静态权限码集合是否包含指定权限码。
func roleHasPerm(role auth.Role, code string) bool {
	return hasString(role.Permissions, code)
}

func formatTime(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	return t.UTC().Format("2006-01-02 15:04:05 UTC")
}

func formatTimePtr(t *time.Time) string {
	if t == nil || t.IsZero() {
		return "-"
	}
	return formatTime(*t)
}

func formatIntPtr(v *int) string {
	if v == nil {
		return "-"
	}
	return strconv.Itoa(*v)
}

func formatStringPtr(v *string) string {
	if v == nil || *v == "" {
		return "-"
	}
	return *v
}

// formatClock 将时间格式化为 UTC 下的 HH:MM:SS 时钟展示，零值返回短横线。
func formatClock(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	return t.UTC().Format("15:04:05")
}

// translate 按当前请求语言解析文案键，供模板中的通用文案使用。
func translate(locale, key string, args ...any) string {
	return i18n.T(locale, key, args...)
}

// assetURL 为内嵌静态资源生成带内容哈希的版本化 URL，避免浏览器缓存旧样式。
func assetURL(name string) string {
	content, err := web.Static.ReadFile("static/" + name)
	if err != nil {
		return "/static/" + name
	}
	sum := sha256.Sum256(content)
	return "/static/" + name + "?v=" + hex.EncodeToString(sum[:4])
}

// statusPillClass 将业务状态枚举映射为 GitHub Primer 状态胶囊样式类。
func statusPillClass(status string) string {
	switch strings.ToUpper(strings.TrimSpace(status)) {
	case scheduler.RunStatusSucceeded, scheduler.RunStatusAccepted,
		scheduler.EndpointStatusActive, scheduler.JobStatusEnabled:
		return "pill pill-success"
	case scheduler.RunStatusRetryWait, scheduler.RunStatusDispatching, scheduler.RunStatusPending:
		return "pill pill-warn"
	case scheduler.RunStatusDead, scheduler.RunStatusCanceled:
		return "pill pill-danger"
	default:
		return "pill pill-neutral"
	}
}

// outcomePillClass 将投递结果枚举映射为状态胶囊样式类。
func outcomePillClass(outcome string) string {
	switch strings.ToUpper(strings.TrimSpace(outcome)) {
	case scheduler.AttemptOutcomeSucceeded, scheduler.AttemptOutcomeAccepted202:
		return "pill pill-success"
	case scheduler.AttemptOutcomeSent:
		return "pill pill-info"
	case scheduler.AttemptOutcomeRetryableErr, scheduler.AttemptOutcomeLeaseExpired:
		return "pill pill-warn"
	case scheduler.AttemptOutcomePermanentErr:
		return "pill pill-danger"
	default:
		return "pill pill-neutral"
	}
}

// statusLabel 将运行状态映射为当前语言下的简短展示文案。
func statusLabel(locale, status string) string {
	return i18n.T(locale, "run.status."+strings.ToUpper(strings.TrimSpace(status)))
}

func hasPerm(perms map[string]bool, code string) bool {
	return perms[code]
}

func hasAnyPerm(perms map[string]bool, codes ...string) bool {
	for _, code := range codes {
		if perms[code] {
			return true
		}
	}
	return false
}

// userInitial 生成顶栏用户头像徽标的首字符。
func userInitial(displayName, username string) string {
	source := strings.TrimSpace(displayName)
	if source == "" {
		source = strings.TrimSpace(username)
	}
	if source == "" {
		return "?"
	}
	for _, r := range source {
		return strings.ToUpper(string(r))
	}
	return "?"
}

// langURL 保留当前路径与查询参数，仅替换语言参数。
func langURL(path string, query url.Values, locale string) string {
	next := url.Values{}
	for k, values := range query {
		if k == i18n.QueryLangParam {
			continue
		}
		next[k] = append([]string(nil), values...)
	}
	next.Set(i18n.QueryLangParam, locale)
	if path == "" {
		path = "/"
	}
	return path + "?" + next.Encode()
}

// queryURL 在现有查询参数基础上覆盖指定键值并生成相对 URL。
func queryURL(path string, query url.Values, key, value string) string {
	next := url.Values{}
	for k, values := range query {
		if k == key {
			continue
		}
		next[k] = append([]string(nil), values...)
	}
	if value != "" {
		next.Set(key, value)
	}
	encoded := next.Encode()
	if encoded == "" {
		return path
	}
	return path + "?" + encoded
}

// runsURL 生成保留 project_id/job_key 筛选并切换 status Tab 的执行记录链接。
func runsURL(path string, query url.Values, status string) string {
	if path == "" {
		path = "/runs"
	}
	next := url.Values{}
	for _, key := range []string{"project_id", "job_key", "lang"} {
		if value := strings.TrimSpace(query.Get(key)); value != "" {
			next.Set(key, value)
		}
	}
	if status != "" {
		next.Set("status", status)
	}
	encoded := next.Encode()
	if encoded == "" {
		return path
	}
	return path + "?" + encoded
}
