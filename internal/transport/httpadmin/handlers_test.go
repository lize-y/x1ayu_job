package httpadmin

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lize-y/x1ayu_job/internal/domain/audit"
	"github.com/lize-y/x1ayu_job/internal/domain/auth"
	"github.com/lize-y/x1ayu_job/internal/domain/perm"
	"github.com/lize-y/x1ayu_job/internal/platform/observability"
)

type fakeAuthAPI struct {
	mu          sync.Mutex
	session     auth.Session
	authErr     error
	allowed     bool
	hasPermErr  error
	perms       map[string]bool
	permErr     error
	nav         []auth.Menu
	navErr      error
	gotPermCode string
	gotUserID   int64

	loginSession  auth.Session
	loginErr      error
	loginCalls    int
	loginUsername string
	loginPassword string

	logoutErr   error
	logoutCalls int
}

func (f *fakeAuthAPI) Login(_ context.Context, _ http.ResponseWriter, username, password string) (auth.Session, error) {
	f.loginCalls++
	f.loginUsername = username
	f.loginPassword = password
	if f.loginErr != nil {
		return auth.Session{}, f.loginErr
	}
	return f.loginSession, nil
}

func (f *fakeAuthAPI) Logout(_ context.Context, _ http.ResponseWriter, _ *http.Request) error {
	f.logoutCalls++
	return f.logoutErr
}

func (f *fakeAuthAPI) Authenticate(_ context.Context, _ *http.Request) (auth.Session, error) {
	if f.authErr != nil {
		return auth.Session{}, f.authErr
	}
	return f.session, nil
}

func (f *fakeAuthAPI) HasPermission(_ context.Context, userID int64, permCode string) (bool, error) {
	f.mu.Lock()
	f.gotUserID = userID
	f.gotPermCode = permCode
	f.mu.Unlock()
	if f.hasPermErr != nil {
		return false, f.hasPermErr
	}
	return f.allowed, nil
}

func (f *fakeAuthAPI) PermissionSet(_ context.Context, _ int64) (map[string]bool, error) {
	if f.permErr != nil {
		return nil, f.permErr
	}
	if f.perms == nil {
		return map[string]bool{}, nil
	}
	return f.perms, nil
}

func (f *fakeAuthAPI) NavMenus(_ context.Context, _ int64) ([]auth.Menu, error) {
	if f.navErr != nil {
		return nil, f.navErr
	}
	return f.nav, nil
}

type fakeUserAPI struct {
	mu          sync.Mutex
	users       []auth.User
	listErr     error
	listCalls   int
	createErr   error
	createCalls int
	createInput auth.CreateUserInput
	createActor auth.Actor
	createRes   auth.User

	assignCalls int
	assignErr   error
	assignUser  int64
	assignIDs   []int64
	assignActor auth.Actor
}

func (f *fakeUserAPI) CreateUser(_ context.Context, actor auth.Actor, input auth.CreateUserInput) (auth.User, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createCalls++
	f.createActor = actor
	f.createInput = input
	if f.createErr != nil {
		return auth.User{}, f.createErr
	}
	if f.createRes.ID == 0 {
		return auth.User{ID: 42, Username: input.Username, DisplayName: input.DisplayName, Status: auth.StatusActive}, nil
	}
	return f.createRes, nil
}

func (f *fakeUserAPI) ListUsers(_ context.Context) ([]auth.User, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listCalls++
	if f.listErr != nil {
		return nil, f.listErr
	}
	result := make([]auth.User, len(f.users))
	for i := range f.users {
		result[i] = f.users[i]
		result[i].Roles = append([]auth.Role(nil), f.users[i].Roles...)
	}
	return result, nil
}

func (f *fakeUserAPI) AssignRoles(_ context.Context, actor auth.Actor, userID int64, roleIDs []int64) error {
	f.assignCalls++
	f.assignActor = actor
	f.assignUser = userID
	f.assignIDs = roleIDs
	return f.assignErr
}

type fakeRoleAPI struct {
	mu          sync.Mutex
	roles       []auth.Role
	listErr     error
	listCalls   int
	createErr   error
	createCalls int
	createInput auth.RoleInput
	createRes   auth.Role

	assignCalls int
	assignErr   error
	assignRole  int64
	assignIDs   []int64
}

func (f *fakeRoleAPI) CreateRole(_ context.Context, _ auth.Actor, input auth.RoleInput) (auth.Role, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createCalls++
	f.createInput = input
	if f.createErr != nil {
		return auth.Role{}, f.createErr
	}
	return f.createRes, nil
}

func (f *fakeRoleAPI) ListRoles(_ context.Context) ([]auth.Role, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listCalls++
	if f.listErr != nil {
		return nil, f.listErr
	}
	result := make([]auth.Role, len(f.roles))
	copy(result, f.roles)
	return result, nil
}

func (f *fakeRoleAPI) AssignMenus(_ context.Context, _ auth.Actor, roleID int64, menuIDs []int64) error {
	f.assignCalls++
	f.assignRole = roleID
	f.assignIDs = menuIDs
	return f.assignErr
}

type fakeMenuAPI struct {
	mu          sync.Mutex
	menus       []auth.Menu
	listErr     error
	listCalls   int
	trees       []auth.Menu
	treeErr     error
	treeCalls   int
	createErr   error
	createCalls int
	createInput auth.MenuInput
	createActor auth.Actor
	createRes   auth.Menu
}

func (f *fakeMenuAPI) CreateMenu(_ context.Context, actor auth.Actor, input auth.MenuInput) (auth.Menu, error) {
	f.createCalls++
	f.createActor = actor
	f.createInput = input
	if f.createErr != nil {
		return auth.Menu{}, f.createErr
	}
	return f.createRes, nil
}

func (f *fakeMenuAPI) List(_ context.Context) ([]auth.Menu, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listCalls++
	if f.listErr != nil {
		return nil, f.listErr
	}
	result := make([]auth.Menu, len(f.menus))
	copy(result, f.menus)
	return result, nil
}

func (f *fakeMenuAPI) ListTree(_ context.Context) ([]auth.Menu, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.treeCalls++
	if f.treeErr != nil {
		return nil, f.treeErr
	}
	result := make([]auth.Menu, len(f.trees))
	for i := range f.trees {
		result[i] = cloneMenu(f.trees[i])
	}
	return result, nil
}

// cloneMenu 深拷贝菜单节点及其子节点，避免模板渲染期间与测试并发写入共享切片。
func cloneMenu(node auth.Menu) auth.Menu {
	cloned := node
	if node.ParentID != nil {
		parent := *node.ParentID
		cloned.ParentID = &parent
	}
	if len(node.Children) > 0 {
		cloned.Children = make([]auth.Menu, len(node.Children))
		for i := range node.Children {
			cloned.Children[i] = cloneMenu(node.Children[i])
		}
	}
	return cloned
}

func testSession() auth.Session {
	return auth.Session{
		User:      auth.SessionUser{ID: 1, Username: "admin", DisplayName: "系统管理员", Status: auth.StatusActive},
		CSRFToken: "csrf-ok",
		ExpiresAt: time.Now().Add(time.Hour),
	}
}

func newTestRouter(t *testing.T, authSvc *fakeAuthAPI, userSvc *fakeUserAPI, roleSvc *fakeRoleAPI, menuSvc *fakeMenuAPI) http.Handler {
	t.Helper()
	renderer, err := NewRenderer()
	if err != nil {
		t.Fatalf("NewRenderer 返回错误: %v", err)
	}
	return NewHandler(authSvc, userSvc, roleSvc, menuSvc, &fakeSchedulerAPI{}, &fakeSchedulerAPI{}, &fakeSchedulerAPI{}, &fakeAuditAPI{}, renderer).Routes()
}

func TestAdminRBACRoutes(t *testing.T) {
	user := auth.User{ID: 1, Username: "admin", DisplayName: "系统管理员", Status: auth.StatusActive}
	role := auth.Role{ID: 1, Code: "super_admin", Name: "超级管理员"}

	tests := []struct {
		name            string
		authSvc         *fakeAuthAPI
		method          string
		path            string
		headers         map[string]string
		wantStatus      int
		wantLocation    string
		wantContentType string
		wantBody        []string
		wantNotBody     []string
		wantListCalls   int
	}{
		{
			name:            "未登录访问 API 返回 401 JSON",
			authSvc:         &fakeAuthAPI{authErr: auth.ErrUnauthorized},
			method:          http.MethodGet,
			path:            "/api/v1/users",
			wantStatus:      http.StatusUnauthorized,
			wantContentType: "application/json",
			wantBody:        []string{"UNAUTHORIZED"},
		},
		{
			name:         "未登录访问页面重定向登录页",
			authSvc:      &fakeAuthAPI{authErr: auth.ErrUnauthorized},
			method:       http.MethodGet,
			path:         "/users",
			wantStatus:   http.StatusFound,
			wantLocation: "/login",
		},
		{
			name:         "未登录访问概览重定向登录页",
			authSvc:      &fakeAuthAPI{authErr: auth.ErrUnauthorized},
			method:       http.MethodGet,
			path:         "/",
			wantStatus:   http.StatusFound,
			wantLocation: "/login",
		},
		{
			name:            "无权限访问 API 返回 403 JSON",
			authSvc:         &fakeAuthAPI{session: testSession(), allowed: false},
			method:          http.MethodGet,
			path:            "/api/v1/users",
			wantStatus:      http.StatusForbidden,
			wantContentType: "application/json",
			wantBody:        []string{"FORBIDDEN", perm.UserRead},
		},
		{
			name:            "无权限 htmx 请求返回 HTML 片段",
			authSvc:         &fakeAuthAPI{session: testSession(), allowed: false},
			method:          http.MethodGet,
			path:            "/users",
			headers:         map[string]string{"HX-Request": "true"},
			wantStatus:      http.StatusForbidden,
			wantContentType: "text/html",
			wantBody:        []string{"无权限执行该操作"},
			wantNotBody:     []string{"<!doctype html>"},
		},
		{
			name: "有权限返回完整用户页面",
			authSvc: &fakeAuthAPI{
				session: testSession(),
				allowed: true,
				perms:   map[string]bool{perm.UserRead: true},
				nav:     []auth.Menu{{ID: 1, Name: "用户管理", Type: auth.MenuTypeMenu, PermCode: perm.UserRead, Path: "/users"}},
			},
			method:          http.MethodGet,
			path:            "/users",
			wantStatus:      http.StatusOK,
			wantContentType: "text/html",
			wantBody:        []string{"<!doctype html>", `id="users-table"`, "admin", `href="/users"`},
			wantListCalls:   1,
		},
		{
			name: "有权限且 HX-Request 返回局部片段",
			authSvc: &fakeAuthAPI{
				session: testSession(),
				allowed: true,
				perms:   map[string]bool{perm.UserRead: true},
				nav:     []auth.Menu{{ID: 1, Name: "用户管理", Type: auth.MenuTypeMenu, PermCode: perm.UserRead, Path: "/users"}},
			},
			method:          http.MethodGet,
			path:            "/users",
			headers:         map[string]string{"HX-Request": "true"},
			wantStatus:      http.StatusOK,
			wantContentType: "text/html",
			wantBody:        []string{`id="users-table"`, "admin"},
			wantNotBody:     []string{"<!doctype html>"},
			wantListCalls:   1,
		},
		{
			name:            "健康检查无需登录",
			authSvc:         &fakeAuthAPI{authErr: auth.ErrUnauthorized},
			method:          http.MethodGet,
			path:            "/healthz",
			wantStatus:      http.StatusOK,
			wantContentType: "application/json",
			wantBody:        []string{"ok"},
		},
		{
			name: "已登录概览页面",
			authSvc: &fakeAuthAPI{
				session: testSession(),
				perms:   map[string]bool{perm.UserRead: true, perm.RoleRead: true},
			},
			method:          http.MethodGet,
			path:            "/",
			wantStatus:      http.StatusOK,
			wantContentType: "text/html",
			wantBody:        []string{"<!doctype html>", "概览", `class="kpi-grid"`, "最近执行记录", `data-semantic="light"`},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			userSvc := &fakeUserAPI{users: []auth.User{user}}
			roleSvc := &fakeRoleAPI{roles: []auth.Role{role}}
			menuSvc := &fakeMenuAPI{}
			router := newTestRouter(t, tc.authSvc, userSvc, roleSvc, menuSvc)

			req := httptest.NewRequestWithContext(context.Background(), tc.method, tc.path, http.NoBody)
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("状态码 = %d，期望 %d，响应体=%s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if tc.wantLocation != "" && rec.Header().Get("Location") != tc.wantLocation {
				t.Fatalf("Location = %q，期望 %q", rec.Header().Get("Location"), tc.wantLocation)
			}
			if tc.wantContentType != "" && !strings.Contains(rec.Header().Get("Content-Type"), tc.wantContentType) {
				t.Fatalf("Content-Type = %q，期望包含 %q", rec.Header().Get("Content-Type"), tc.wantContentType)
			}
			for _, want := range tc.wantBody {
				if !strings.Contains(rec.Body.String(), want) {
					t.Fatalf("响应体缺少 %q，实际=%s", want, rec.Body.String())
				}
			}
			for _, notWant := range tc.wantNotBody {
				if strings.Contains(rec.Body.String(), notWant) {
					t.Fatalf("响应体不应包含 %q，实际=%s", notWant, rec.Body.String())
				}
			}
			if tc.wantListCalls > 0 && userSvc.listCalls != tc.wantListCalls {
				t.Fatalf("ListUsers 调用次数 = %d，期望 %d", userSvc.listCalls, tc.wantListCalls)
			}
		})
	}
}

func TestAdminWriteRoutesCSRFAndPermissions(t *testing.T) {
	newRouter := func(allowed bool) (http.Handler, *fakeAuthAPI, *fakeUserAPI, *fakeRoleAPI) {
		authSvc := &fakeAuthAPI{
			session: testSession(),
			allowed: allowed,
			perms:   map[string]bool{perm.UserRead: true, perm.UserWrite: true},
		}
		userSvc := &fakeUserAPI{
			users: []auth.User{{ID: 42, Username: "newuser", DisplayName: "新用户", Status: auth.StatusActive}},
		}
		roleSvc := &fakeRoleAPI{roles: []auth.Role{{ID: 1, Code: "super_admin", Name: "超级管理员"}}}
		return newTestRouter(t, authSvc, userSvc, roleSvc, &fakeMenuAPI{}), authSvc, userSvc, roleSvc
	}

	t.Run("缺少 CSRF Token 写请求被拦截", func(t *testing.T) {
		router, _, userSvc, _ := newRouter(true)
		form := url.Values{
			"username": {"newuser"},
			"password": {"valid-pass-123"},
			"role_ids": {"1", "2"},
		}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/users", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusForbidden {
			t.Fatalf("状态码 = %d，期望 403", rec.Code)
		}
		if !strings.Contains(rec.Body.String(), "CSRF 校验失败") {
			t.Fatalf("响应体缺少 CSRF 提示: %s", rec.Body.String())
		}
		if userSvc.createCalls != 0 {
			t.Fatal("CSRF 校验失败时不应调用创建用户服务")
		}
	})

	t.Run("无写权限时 CSRF 合法仍被 RBAC 拦截", func(t *testing.T) {
		router, _, userSvc, _ := newRouter(false)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/users", strings.NewReader("username=newuser&password=valid-pass-123"))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set(HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusForbidden {
			t.Fatalf("状态码 = %d，期望 403", rec.Code)
		}
		if userSvc.createCalls != 0 {
			t.Fatal("无权限时不应调用创建用户服务")
		}
	})

	t.Run("HX 写请求通过 Header CSRF 并返回局部片段", func(t *testing.T) {
		router, _, userSvc, _ := newRouter(true)
		form := url.Values{
			"username":     {"newuser"},
			"display_name": {"新用户"},
			"password":     {"valid-pass-123"},
			"role_ids":     {"1", "2"},
		}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/users", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("HX-Request", "true")
		req.Header.Set(HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		if strings.Contains(body, "<!doctype html>") {
			t.Fatal("HX 写请求应返回局部片段而非完整页面")
		}
		for _, want := range []string{`id="users-table"`, "用户创建成功", "newuser"} {
			if !strings.Contains(body, want) {
				t.Fatalf("局部片段缺少 %q，实际=%s", want, body)
			}
		}
		if userSvc.createCalls != 1 {
			t.Fatalf("CreateUser 调用次数 = %d，期望 1", userSvc.createCalls)
		}
		if userSvc.createInput.Username != "newuser" || userSvc.createInput.Password != "valid-pass-123" {
			t.Fatalf("创建用户入参异常: %+v", userSvc.createInput)
		}
		if len(userSvc.createInput.RoleIDs) != 2 || userSvc.createInput.RoleIDs[0] != 1 || userSvc.createInput.RoleIDs[1] != 2 {
			t.Fatalf("角色 ID 解析异常: %v", userSvc.createInput.RoleIDs)
		}
		if userSvc.createActor.Username != "admin" {
			t.Fatalf("操作者信息异常: %+v", userSvc.createActor)
		}
	})

	t.Run("普通表单使用 _csrf 字段并通过后重定向", func(t *testing.T) {
		router, _, userSvc, _ := newRouter(true)
		form := url.Values{
			"_csrf":    {"csrf-ok"},
			"username": {"newuser"},
			"password": {"valid-pass-123"},
		}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/users", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusSeeOther || rec.Header().Get("Location") != "/users" {
			t.Fatalf("状态码 = %d，Location = %q，期望 303 /users", rec.Code, rec.Header().Get("Location"))
		}
		if userSvc.createCalls != 1 {
			t.Fatalf("CreateUser 调用次数 = %d，期望 1", userSvc.createCalls)
		}
	})

	t.Run("API JSON 写请求返回 201 并校验 CSRF", func(t *testing.T) {
		router, _, userSvc, _ := newRouter(true)
		body := `{"username":"apiuser","display_name":"API 用户","password":"valid-pass-123","role_ids":[3]}`
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/users", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusCreated {
			t.Fatalf("状态码 = %d，期望 201，响应体=%s", rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "apiuser") {
			t.Fatalf("响应体缺少用户名: %s", rec.Body.String())
		}
		if userSvc.createCalls != 1 || userSvc.createInput.Username != "apiuser" {
			t.Fatalf("创建用户调用异常: calls=%d input=%+v", userSvc.createCalls, userSvc.createInput)
		}

		noCSRF := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/users", strings.NewReader(body))
		noCSRF.Header.Set("Content-Type", "application/json")
		rec = httptest.NewRecorder()
		router.ServeHTTP(rec, noCSRF)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("缺少 CSRF 的状态码 = %d，期望 403", rec.Code)
		}
		if userSvc.createCalls != 1 {
			t.Fatal("缺少 CSRF 时不应再次调用创建用户服务")
		}
	})

	t.Run("冲突错误返回 409 JSON", func(t *testing.T) {
		router, _, userSvc, _ := newRouter(true)
		userSvc.createErr = auth.ErrConflict
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/users", strings.NewReader("username=dup&password=valid-pass-123"))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set(HeaderCSRF, "csrf-ok")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusConflict {
			t.Fatalf("状态码 = %d，期望 409", rec.Code)
		}
		if !strings.Contains(rec.Body.String(), "USER_OPERATION_FAILED") {
			t.Fatalf("响应体异常: %s", rec.Body.String())
		}
	})
}

type testAuditUserStore struct {
	created      bool
	passwordHash string
}

func (s *testAuditUserStore) CreateUser(_ context.Context, username, displayName, passwordHash string, _ []int64) (auth.User, error) {
	s.created = true
	s.passwordHash = passwordHash
	return auth.User{ID: 42, Username: username, DisplayName: displayName, Status: auth.StatusActive}, nil
}

func (s *testAuditUserStore) ListUsers(_ context.Context) ([]auth.User, error) {
	return []auth.User{{ID: 42, Username: "audited", DisplayName: "审计用户", Status: auth.StatusActive}}, nil
}

func (s *testAuditUserStore) AssignRoles(_ context.Context, _ int64, _ []int64) error {
	return nil
}

type testAuditRecorder struct {
	entries []audit.Entry
	err     error
}

func (r *testAuditRecorder) Record(_ context.Context, entry audit.Entry) error {
	if r.err != nil {
		return r.err
	}
	r.entries = append(r.entries, entry)
	return nil
}

func TestAdminCreateUserWritesAuditLog(t *testing.T) {
	t.Parallel()

	store := &testAuditUserStore{}
	recorder := &testAuditRecorder{}
	userSvc := auth.NewUserService(store, recorder)

	authSvc := &fakeAuthAPI{
		session: testSession(),
		allowed: true,
		perms:   map[string]bool{perm.UserRead: true, perm.UserWrite: true},
		nav:     []auth.Menu{{ID: 1, Name: "用户管理", Type: auth.MenuTypeMenu, PermCode: perm.UserRead, Path: "/users"}},
	}
	renderer, err := NewRenderer()
	if err != nil {
		t.Fatalf("NewRenderer 返回错误: %v", err)
	}
	router := observability.TraceWithLogger(
		slog.New(slog.NewJSONHandler(io.Discard, nil)),
		NewHandler(authSvc, userSvc, &fakeRoleAPI{}, &fakeMenuAPI{}, &fakeSchedulerAPI{}, &fakeSchedulerAPI{}, &fakeSchedulerAPI{}, &fakeAuditAPI{}, renderer).Routes(),
	)

	form := url.Values{
		"_csrf":    {"csrf-ok"},
		"username": {"audited"},
		"password": {"valid-pass-123"},
		"role_ids": {"1"},
	}
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/users", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("HX-Request", "true")
	req.Header.Set(observability.HeaderTraceID, "trace-write-1")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
	}
	if !store.created || store.passwordHash == "valid-pass-123" {
		t.Fatal("用户应已创建且密码必须经过 bcrypt 哈希")
	}
	if !auth.VerifyPassword(store.passwordHash, "valid-pass-123") {
		t.Fatal("存储的密码哈希应能校验原始密码")
	}
	if len(recorder.entries) != 1 {
		t.Fatalf("审计记录数量 = %d，期望 1", len(recorder.entries))
	}
	entry := recorder.entries[0]
	if entry.Action != "user.create" || entry.TargetType != "user" || entry.TargetID != "42" {
		t.Fatalf("审计内容异常: %+v", entry)
	}
	if entry.ActorUsername != "admin" || entry.ActorUserID != 1 {
		t.Fatalf("审计操作者异常: %+v", entry)
	}
	if entry.TraceID != "trace-write-1" {
		t.Fatalf("TraceID = %q，期望 trace-write-1", entry.TraceID)
	}
	if _, exists := entry.Detail["password"]; exists {
		t.Fatal("审计详情不得包含密码")
	}
}

func TestAdminMenuCreateHXFragment(t *testing.T) {
	t.Parallel()

	authSvc := &fakeAuthAPI{
		session: testSession(),
		allowed: true,
		perms:   map[string]bool{perm.MenuRead: true, perm.MenuWrite: true},
		nav:     []auth.Menu{{ID: 1, Name: "菜单权限", Type: auth.MenuTypeMenu, PermCode: perm.MenuRead, Path: "/menus"}},
	}
	created := auth.Menu{ID: 9, Name: "审计按钮", Type: auth.MenuTypeButton, PermCode: perm.AuditRead, SortOrder: 40}
	menuSvc := &fakeMenuAPI{
		menus:     []auth.Menu{{ID: 1, Name: "系统管理", Type: auth.MenuTypeMenu, PermCode: perm.SystemManage, Path: "/", SortOrder: 0}},
		trees:     []auth.Menu{{ID: 1, Name: "系统管理", Type: auth.MenuTypeMenu, PermCode: perm.SystemManage, Path: "/", Children: []auth.Menu{created}}},
		createRes: created,
	}
	renderer, err := NewRenderer()
	if err != nil {
		t.Fatalf("NewRenderer 返回错误: %v", err)
	}
	router := NewHandler(authSvc, &fakeUserAPI{}, &fakeRoleAPI{}, menuSvc, &fakeSchedulerAPI{}, &fakeSchedulerAPI{}, &fakeSchedulerAPI{}, &fakeAuditAPI{}, renderer).Routes()

	form := url.Values{
		"_csrf":      {"csrf-ok"},
		"name":       {"审计按钮"},
		"type":       {auth.MenuTypeButton},
		"perm_code":  {perm.AuditRead},
		"sort_order": {"40"},
	}
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/menus", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("HX-Request", "true")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if strings.Contains(body, "<!doctype html>") {
		t.Fatal("HX 菜单创建应返回局部片段")
	}
	for _, want := range []string{`id="menus-tree"`, "审计按钮", perm.AuditRead} {
		if !strings.Contains(body, want) {
			t.Fatalf("菜单片段缺少 %q，实际=%s", want, body)
		}
	}
	if menuSvc.createCalls != 1 || menuSvc.createInput.Name != "审计按钮" || menuSvc.createInput.PermCode != perm.AuditRead || menuSvc.createInput.Type != auth.MenuTypeButton {
		t.Fatalf("创建菜单入参异常: calls=%d input=%+v", menuSvc.createCalls, menuSvc.createInput)
	}
	if menuSvc.createInput.SortOrder != 40 || menuSvc.createInput.ParentID != nil {
		t.Fatalf("排序号或父节点解析异常: %+v", menuSvc.createInput)
	}
}

func TestAdminLoginHandler(t *testing.T) {
	t.Parallel()

	t.Run("凭证错误返回 401 登录页", func(t *testing.T) {
		t.Parallel()

		authSvc := &fakeAuthAPI{loginErr: auth.ErrInvalidCredentials}
		router := newTestRouter(t, authSvc, &fakeUserAPI{}, &fakeRoleAPI{}, &fakeMenuAPI{})
		form := url.Values{"username": {"admin"}, "password": {"wrong"}}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/login", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("状态码 = %d，期望 401", rec.Code)
		}
		if !strings.Contains(rec.Body.String(), "用户名或密码错误") {
			t.Fatalf("登录失败页面缺少提示: %s", rec.Body.String())
		}
		if authSvc.loginCalls != 1 || authSvc.loginUsername != "admin" {
			t.Fatalf("登录调用异常: calls=%d username=%q", authSvc.loginCalls, authSvc.loginUsername)
		}
	})

	t.Run("登录成功重定向概览页", func(t *testing.T) {
		t.Parallel()

		authSvc := &fakeAuthAPI{loginSession: testSession()}
		router := newTestRouter(t, authSvc, &fakeUserAPI{}, &fakeRoleAPI{}, &fakeMenuAPI{})
		form := url.Values{"username": {"admin"}, "password": {"valid-pass-123"}}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/login", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusSeeOther || rec.Header().Get("Location") != "/" {
			t.Fatalf("状态码 = %d，Location = %q，期望 303 /", rec.Code, rec.Header().Get("Location"))
		}
	})

	t.Run("登录服务内部错误不泄露细节", func(t *testing.T) {
		t.Parallel()

		authSvc := &fakeAuthAPI{loginErr: errors.New("数据库连接失败")}
		router := newTestRouter(t, authSvc, &fakeUserAPI{}, &fakeRoleAPI{}, &fakeMenuAPI{})
		form := url.Values{"username": {"admin"}, "password": {"valid-pass-123"}}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/login", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("状态码 = %d，期望 500", rec.Code)
		}
		if strings.Contains(rec.Body.String(), "数据库连接失败") {
			t.Fatal("响应体不得泄露内部错误细节")
		}
	})
}
