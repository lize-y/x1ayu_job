// Package admin 提供管理台 HTTP/htmx 路由处理器与模板渲染。
package admin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/lize-y/x1ayu_job/internal/auth"
	"github.com/lize-y/x1ayu_job/internal/observability"
)

// AuthAPI 为管理台处理器依赖的最小认证与权限服务接口。
type AuthAPI interface {
	Login(ctx context.Context, w http.ResponseWriter, username, password string) (auth.Session, error)
	Logout(ctx context.Context, w http.ResponseWriter, r *http.Request) error
	Authenticate(ctx context.Context, r *http.Request) (auth.Session, error)
	HasPermission(ctx context.Context, userID int64, permCode string) (bool, error)
	PermissionSet(ctx context.Context, userID int64) (map[string]bool, error)
	NavMenus(ctx context.Context, userID int64) ([]auth.Menu, error)
}

// UserAPI 为管理台处理器依赖的最小用户管理服务接口。
type UserAPI interface {
	CreateUser(ctx context.Context, actor auth.Actor, input auth.CreateUserInput) (auth.User, error)
	ListUsers(ctx context.Context) ([]auth.User, error)
	AssignRoles(ctx context.Context, actor auth.Actor, userID int64, roleIDs []int64) error
}

// RoleAPI 为管理台处理器依赖的最小角色管理服务接口。
type RoleAPI interface {
	CreateRole(ctx context.Context, actor auth.Actor, input auth.RoleInput) (auth.Role, error)
	ListRoles(ctx context.Context) ([]auth.Role, error)
	AssignMenus(ctx context.Context, actor auth.Actor, roleID int64, menuIDs []int64) error
}

// MenuAPI 为管理台处理器依赖的最小菜单权限管理服务接口。
type MenuAPI interface {
	CreateMenu(ctx context.Context, actor auth.Actor, input auth.MenuInput) (auth.Menu, error)
	List(ctx context.Context) ([]auth.Menu, error)
	ListTree(ctx context.Context) ([]auth.Menu, error)
}

// BasePage 为所有管理台页面共享的视图数据。
type BasePage struct {
	Title       string
	User        auth.SessionUser
	CSRFToken   string
	Permissions map[string]bool
	Nav         []auth.Menu
	Message     string
	Error       string
}

// LoginPage 为登录页面视图数据。
type LoginPage struct {
	BasePage
	Username string
}

// DashboardPage 为概览页面视图数据。
type DashboardPage struct {
	BasePage
	PermissionCount int
	PermissionList  []string
}

// Handler 聚合管理台路由处理器依赖。
type Handler struct {
	auth     AuthAPI
	users    UserAPI
	roles    RoleAPI
	menus    MenuAPI
	renderer *Renderer
}

// NewHandler 创建管理台处理器。
func NewHandler(authSvc AuthAPI, userSvc UserAPI, roleSvc RoleAPI, menuSvc MenuAPI, renderer *Renderer) *Handler {
	return &Handler{
		auth:     authSvc,
		users:    userSvc,
		roles:    roleSvc,
		menus:    menuSvc,
		renderer: renderer,
	}
}

// Routes 注册管理台全部 HTTP/htmx 路由，并按需挂载会话、RBAC 与 CSRF 中间件。
func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", h.handleHealthz)
	mux.HandleFunc("GET /login", h.handleLoginPage)
	mux.HandleFunc("POST /login", h.handleLoginSubmit)
	mux.Handle("POST /logout", auth.RequireSession(h.auth)(auth.CSRF(http.HandlerFunc(h.handleLogout))))
	mux.Handle("GET /{$}", auth.RequireSession(h.auth)(http.HandlerFunc(h.handleDashboard)))

	readGuard := func(permCode string, next http.HandlerFunc) http.Handler {
		return auth.RequirePermission(h.auth, h.auth, permCode)(next)
	}
	writeGuard := func(permCode string, next http.HandlerFunc) http.Handler {
		return auth.RequirePermission(h.auth, h.auth, permCode)(auth.CSRF(next))
	}

	mux.Handle("GET /users", readGuard("user:read", h.handleListUsers))
	mux.Handle("POST /users", writeGuard("user:write", h.handleCreateUser))
	mux.Handle("POST /users/{id}/roles", writeGuard("user:write", h.handleAssignUserRoles))

	mux.Handle("GET /roles", readGuard("role:read", h.handleListRoles))
	mux.Handle("POST /roles", writeGuard("role:write", h.handleCreateRole))
	mux.Handle("POST /roles/{id}/menus", writeGuard("role:write", h.handleAssignRoleMenus))

	mux.Handle("GET /menus", readGuard("menu:read", h.handleListMenus))
	mux.Handle("POST /menus", writeGuard("menu:write", h.handleCreateMenu))

	mux.Handle("GET /api/v1/users", readGuard("user:read", h.handleListUsers))
	mux.Handle("POST /api/v1/users", writeGuard("user:write", h.handleCreateUser))
	mux.Handle("POST /api/v1/users/{id}/roles", writeGuard("user:write", h.handleAssignUserRoles))
	mux.Handle("GET /api/v1/roles", readGuard("role:read", h.handleListRoles))
	mux.Handle("POST /api/v1/roles", writeGuard("role:write", h.handleCreateRole))
	mux.Handle("POST /api/v1/roles/{id}/menus", writeGuard("role:write", h.handleAssignRoleMenus))
	mux.Handle("GET /api/v1/menus", readGuard("menu:read", h.handleListMenus))
	mux.Handle("POST /api/v1/menus", writeGuard("menu:write", h.handleCreateMenu))

	return mux
}

func (h *Handler) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handler) handleLoginPage(w http.ResponseWriter, r *http.Request) {
	if _, err := h.auth.Authenticate(r.Context(), r); err == nil {
		http.Redirect(w, r, "/", http.StatusFound)
		return
	}
	page := LoginPage{BasePage: BasePage{Title: "登录"}}
	if err := h.renderer.Render(w, "login", "", http.StatusOK, page); err != nil {
		h.renderFailed(r.Context(), err)
		writeGenericError(w, r, http.StatusInternalServerError)
	}
}

func (h *Handler) handleLoginSubmit(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		h.renderLoginError(w, r, "", http.StatusBadRequest)
		return
	}
	username := strings.TrimSpace(r.PostFormValue("username"))
	password := r.PostFormValue("password")

	session, err := h.auth.Login(r.Context(), w, username, password)
	if err != nil {
		if errors.Is(err, auth.ErrInvalidCredentials) {
			h.renderLoginError(w, r, username, http.StatusUnauthorized)
			return
		}
		h.logError(r.Context(), "登录处理失败", err)
		h.renderLoginError(w, r, username, http.StatusInternalServerError)
		return
	}

	if isAPIRequest(r) {
		writeJSON(w, http.StatusOK, map[string]any{
			"user":       session.User,
			"csrf_token": session.CSRFToken,
		})
		return
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func (h *Handler) renderLoginError(w http.ResponseWriter, r *http.Request, username string, status int) {
	message := "用户名或密码错误"
	if status == http.StatusInternalServerError {
		message = "登录失败，请稍后重试"
	}
	if isAPIRequest(r) {
		writeJSONError(w, status, "LOGIN_FAILED", message)
		return
	}
	page := LoginPage{
		BasePage: BasePage{Title: "登录", Error: message},
		Username: username,
	}
	if err := h.renderer.Render(w, "login", "", status, page); err != nil {
		h.renderFailed(r.Context(), err)
		writeGenericError(w, r, status)
	}
}

func (h *Handler) handleLogout(w http.ResponseWriter, r *http.Request) {
	if err := h.auth.Logout(r.Context(), w, r); err != nil {
		h.logError(r.Context(), "登出处理失败", err)
		if isAPIRequest(r) {
			writeJSONError(w, http.StatusInternalServerError, "LOGOUT_FAILED", "登出失败，请稍后重试")
			return
		}
		writeGenericError(w, r, http.StatusInternalServerError)
		return
	}
	if isAPIRequest(r) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		return
	}
	http.Redirect(w, r, "/login", http.StatusSeeOther)
}

func (h *Handler) handleDashboard(w http.ResponseWriter, r *http.Request) {
	base, err := h.basePage(r, "概览")
	if err != nil {
		h.logError(r.Context(), "加载概览页面数据失败", err)
		writeGenericError(w, r, http.StatusInternalServerError)
		return
	}

	perms := make([]string, 0, len(base.Permissions))
	for code := range base.Permissions {
		perms = append(perms, code)
	}
	sort.Strings(perms)

	if isAPIRequest(r) {
		writeJSON(w, http.StatusOK, map[string]any{
			"user":        base.User,
			"permissions": perms,
		})
		return
	}

	page := DashboardPage{
		BasePage:        base,
		PermissionCount: len(perms),
		PermissionList:  perms,
	}
	if err := h.renderer.Render(w, "dashboard", "", http.StatusOK, page); err != nil {
		h.renderFailed(r.Context(), err)
		writeGenericError(w, r, http.StatusInternalServerError)
	}
}

func (h *Handler) basePage(r *http.Request, title string) (BasePage, error) {
	session, ok := auth.SessionFromContext(r.Context())
	if !ok {
		return BasePage{}, errors.New("admin: 请求上下文缺少登录会话")
	}
	perms, err := h.auth.PermissionSet(r.Context(), session.User.ID)
	if err != nil {
		return BasePage{}, fmt.Errorf("admin: 查询当前用户权限失败: %w", err)
	}
	nav, err := h.auth.NavMenus(r.Context(), session.User.ID)
	if err != nil {
		return BasePage{}, fmt.Errorf("admin: 查询当前用户导航菜单失败: %w", err)
	}
	return BasePage{
		Title:       title,
		User:        session.User,
		CSRFToken:   session.CSRFToken,
		Permissions: perms,
		Nav:         nav,
	}, nil
}

func (h *Handler) actor(r *http.Request) auth.Actor {
	session, _ := auth.SessionFromContext(r.Context())
	return auth.Actor{
		UserID:   session.User.ID,
		Username: session.User.Username,
		TraceID:  observability.TraceIDFromContext(r.Context()),
	}
}

func (h *Handler) logError(ctx context.Context, message string, err error) {
	slog.Default().WarnContext(ctx, message,
		slog.String("trace_id", observability.TraceIDFromContext(ctx)),
		slog.String("error", err.Error()),
	)
}

func (h *Handler) renderFailed(ctx context.Context, err error) {
	slog.Default().ErrorContext(ctx, "渲染管理台模板失败",
		slog.String("trace_id", observability.TraceIDFromContext(ctx)),
		slog.String("error", err.Error()),
	)
}

func isAPIRequest(r *http.Request) bool {
	if strings.HasPrefix(r.URL.Path, "/api/") {
		return true
	}
	return strings.Contains(r.Header.Get("Accept"), "application/json")
}

func isHXRequest(r *http.Request) bool {
	return r.Header.Get("HX-Request") == "true"
}

func isJSONContent(r *http.Request) bool {
	return strings.Contains(r.Header.Get("Content-Type"), "application/json")
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		slog.Default().Warn("写入 JSON 响应失败", slog.String("error", err.Error()))
	}
}

func writeJSONError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]string{
		"code":    code,
		"message": message,
	})
}

func writeGenericError(w http.ResponseWriter, r *http.Request, status int) {
	message := "服务内部错误，请稍后重试"
	if isAPIRequest(r) {
		writeJSONError(w, status, "INTERNAL_ERROR", message)
		return
	}
	if isHXRequest(r) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(status)
		if _, err := w.Write([]byte(`<div class="alert alert-error" role="alert">` + message + `</div>`)); err != nil {
			slog.Default().Warn("写入错误片段失败", slog.String("error", err.Error()))
		}
		return
	}
	http.Error(w, message, status)
}

func errorMessageFor(err error) (status int, message string) {
	switch {
	case errors.Is(err, auth.ErrConflict):
		return http.StatusConflict, "记录已存在，请检查唯一字段"
	case errors.Is(err, auth.ErrNotFound):
		return http.StatusNotFound, "目标记录不存在"
	default:
		return http.StatusBadRequest, "操作失败，请检查输入后重试"
	}
}

func parseIDs(values []string) ([]int64, error) {
	ids := make([]int64, 0, len(values))
	seen := make(map[int64]bool, len(values))
	for _, raw := range values {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		id, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || id <= 0 {
			return nil, fmt.Errorf("无效的 ID %q", raw)
		}
		if seen[id] {
			continue
		}
		seen[id] = true
		ids = append(ids, id)
	}
	return ids, nil
}
