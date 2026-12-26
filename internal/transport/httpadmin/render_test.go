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
		Nav: []auth.Menu{
			{
				ID: 1, Name: "系统管理", Type: auth.MenuTypeMenu, PermCode: perm.SystemManage, Path: "/",
				Children: []auth.Menu{
					{ID: 2, Name: "用户管理", Type: auth.MenuTypeMenu, PermCode: perm.UserRead, Path: "/users"},
				},
			},
		},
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

	t.Run("菜单树局部片段递归渲染", func(t *testing.T) {
		t.Parallel()

		parentID := int64(10)
		menusPage := MenusPage{
			BasePage: BasePage{Title: "菜单权限", User: base.User, CSRFToken: base.CSRFToken, Permissions: base.Permissions},
			Menus: []auth.Menu{
				{
					ID: 10, Name: "系统管理", Type: auth.MenuTypeMenu, PermCode: perm.SystemManage, Path: "/",
					Children: []auth.Menu{
						{ID: 11, ParentID: &parentID, Name: "用户管理", Type: auth.MenuTypeMenu, PermCode: perm.UserRead, Path: "/users"},
						{ID: 12, ParentID: &parentID, Name: "创建用户按钮", Type: auth.MenuTypeButton, PermCode: perm.UserWrite},
					},
				},
			},
		}
		rec := httptest.NewRecorder()
		if err := renderer.Render(rec, "menus", "menus_tree", http.StatusOK, menusPage); err != nil {
			t.Fatalf("渲染菜单树片段失败: %v", err)
		}
		body := rec.Body.String()
		if strings.Contains(body, "<!doctype html>") {
			t.Fatal("菜单树片段不应包含完整文档")
		}
		for _, want := range []string{`id="menus-tree"`, "系统管理", "用户管理", perm.UserWrite, "badge-button"} {
			if !strings.Contains(body, want) {
				t.Fatalf("菜单树片段缺少 %q", want)
			}
		}
	})
}
