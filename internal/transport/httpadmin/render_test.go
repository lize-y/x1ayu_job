package httpadmin

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lize-y/x1ayu_job/internal/domain/auth"
	"github.com/lize-y/x1ayu_job/internal/domain/perm"
)

func testBasePage() BasePage {
	return BasePage{
		Title:       "用户管理",
		User:        auth.SessionUser{ID: 1, Username: "admin", DisplayName: "系统管理员"},
		CSRFToken:   "csrf-test-token",
		Permissions: map[string]bool{perm.UserRead: true, perm.UserWrite: true},
	}
}

func TestRendererFullPageAndHXFragment(t *testing.T) {
	t.Parallel()

	renderer, err := NewRenderer()
	if err != nil {
		t.Fatalf("NewRenderer 返回错误: %v", err)
	}

	base := testBasePage()
	page := UsersPage{
		BasePage: base,
		Users: []auth.User{
			{ID: 1, Username: "admin", DisplayName: "系统管理员", Status: auth.StatusActive},
		},
		Roles: []auth.Role{{ID: 1, Code: "super_admin", Name: "超级管理员"}},
	}

	t.Run("完整页面包含布局、侧边栏、CSRF 与操作按钮", func(t *testing.T) {
		t.Parallel()

		rec := httptest.NewRecorder()
		if err := renderer.Render(rec, "users", "", http.StatusOK, page); err != nil {
			t.Fatalf("渲染完整页面失败: %v", err)
		}
		body := rec.Body.String()
		if !strings.Contains(rec.Header().Get("Content-Type"), "text/html") {
			t.Fatalf("Content-Type = %q", rec.Header().Get("Content-Type"))
		}
		for _, want := range []string{
			"<!doctype html>",
			`<meta name="csrf-token" content="csrf-test-token">`,
			`href="/users"`,
			"新建用户",
			`hx-post="/users"`,
			`X-CSRF-Token`,
			"htmx:configRequest",
			"admin",
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("完整页面缺少 %q", want)
			}
		}
	})

	t.Run("无写权限时隐藏创建按钮", func(t *testing.T) {
		t.Parallel()

		noWrite := page
		noWrite.Permissions = map[string]bool{perm.UserRead: true}
		rec := httptest.NewRecorder()
		if err := renderer.Render(rec, "users", "", http.StatusOK, noWrite); err != nil {
			t.Fatalf("渲染无权限页面失败: %v", err)
		}
		body := rec.Body.String()
		if strings.Contains(body, "新建用户") {
			t.Fatal("无 user:write 权限时不应渲染创建用户表单")
		}
		if !strings.Contains(body, `href="/users"`) {
			t.Fatal("侧边栏仍应渲染用户菜单")
		}
	})

	t.Run("HX 请求渲染局部片段", func(t *testing.T) {
		t.Parallel()

		rec := httptest.NewRecorder()
		if err := renderer.Render(rec, "users", "users_table", http.StatusOK, page); err != nil {
			t.Fatalf("渲染局部片段失败: %v", err)
		}
		body := rec.Body.String()
		if strings.Contains(body, "<!doctype html>") {
			t.Fatal("局部片段不应包含完整 HTML 文档结构")
		}
		for _, want := range []string{`id="users-table"`, "admin", "系统管理员", "保存"} {
			if !strings.Contains(body, want) {
				t.Fatalf("局部片段缺少 %q", want)
			}
		}
	})

	t.Run("登录页面渲染", func(t *testing.T) {
		t.Parallel()

		loginPage := LoginPage{
			BasePage: BasePage{Title: "登录", Error: "用户名或密码错误"},
			Username: "alice",
		}
		rec := httptest.NewRecorder()
		if err := renderer.Render(rec, "login", "", http.StatusOK, loginPage); err != nil {
			t.Fatalf("渲染登录页面失败: %v", err)
		}
		body := rec.Body.String()
		for _, want := range []string{`action="/login"`, "用户名或密码错误", `value="alice"`} {
			if !strings.Contains(body, want) {
				t.Fatalf("登录页面缺少 %q", want)
			}
		}
		if strings.Contains(body, "退出登录") {
			t.Fatal("未登录页面不应渲染退出登录按钮")
		}
	})

	t.Run("角色静态权限目录片段渲染", func(t *testing.T) {
		t.Parallel()

		rolesPage := RolesPage{
			BasePage: BasePage{
				Title:       "角色管理",
				User:        base.User,
				CSRFToken:   base.CSRFToken,
				Permissions: map[string]bool{perm.RoleRead: true, perm.RoleWrite: true},
			},
			Roles: []auth.Role{
				{ID: 10, Code: "scheduler_operator", Name: "调度运维", Status: auth.StatusActive, Permissions: []string{perm.UserRead}},
				{ID: 11, Code: "super_admin", Name: "超级管理员", Status: auth.StatusActive, Permissions: perm.AllCodes()},
			},
			PermGroups: perm.Catalog(),
		}
		rec := httptest.NewRecorder()
		if err := renderer.Render(rec, "roles", "roles_table", http.StatusOK, rolesPage); err != nil {
			t.Fatalf("渲染角色权限片段失败: %v", err)
		}
		body := rec.Body.String()
		if strings.Contains(body, "<!doctype html>") {
			t.Fatal("角色权限片段不应包含完整文档")
		}
		for _, want := range []string{
			`id="roles-table"`,
			`调度中心`,
			`系统管理`,
			`name="perm_codes" value="user:read" checked>`,
			`name="perm_codes" value="user:read" checked disabled>`,
			`查看用户`,
			`查看接入点`,
			`内置超级管理员自动拥有全部权限`,
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("角色权限片段缺少 %q", want)
			}
		}
		if strings.Contains(body, `menu_ids`) || strings.Contains(body, `/menus`) {
			t.Fatal("角色权限片段不应再引用旧菜单权限")
		}
	})
}
