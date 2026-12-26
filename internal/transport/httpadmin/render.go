package httpadmin

import (
	"bytes"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/lize-y/x1ayu_job/internal/domain/auth"
	"github.com/lize-y/x1ayu_job/web"
)

// Renderer 负责加载并渲染管理台完整页面与 htmx 局部片段模板。
type Renderer struct {
	pages map[string]*template.Template
}

// NewRenderer 从内嵌模板文件系统解析所有管理台页面模板。
func NewRenderer() (*Renderer, error) {
	funcs := template.FuncMap{
		"hasID":           hasID,
		"hasRoleID":       hasRoleID,
		"pathEscape":      url.PathEscape,
		"formatTime":      formatTime,
		"formatTimePtr":   formatTimePtr,
		"formatIntPtr":    formatIntPtr,
		"formatStringPtr": formatStringPtr,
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
		"menus":      "menus.html",
		"endpoints":  "endpoints.html",
		"jobs":       "jobs.html",
		"runs":       "runs.html",
		"run_detail": "run_detail.html",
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

	return &Renderer{pages: pages}, nil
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
	if _, err := w.Write(buf.Bytes()); err != nil {
		return fmt.Errorf("admin: 写入模板响应失败: %w", err)
	}
	return nil
}

func hasID(ids []int64, id int64) bool {
	for _, item := range ids {
		if item == id {
			return true
		}
	}
	return false
}

func hasRoleID(roles []auth.Role, id int64) bool {
	for i := range roles {
		if roles[i].ID == id {
			return true
		}
	}
	return false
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
