package httpadmin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"

	"github.com/lize-y/x1ayu_job/internal/domain/audit"
	"github.com/lize-y/x1ayu_job/internal/domain/auth"
	"github.com/lize-y/x1ayu_job/internal/domain/perm"
	"github.com/lize-y/x1ayu_job/internal/domain/scheduler"
	"github.com/lize-y/x1ayu_job/internal/platform/i18n"
	"github.com/lize-y/x1ayu_job/internal/platform/observability"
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

// EndpointAPI 为管理台处理器依赖的最小接入点管理接口。
type EndpointAPI interface {
	CreateEndpoint(ctx context.Context, p scheduler.CreateEndpointParams) (scheduler.ProjectEndpoint, error)
	ListEndpoints(ctx context.Context) ([]scheduler.ProjectEndpoint, error)
	ToggleEndpointStatus(ctx context.Context, projectID string) (scheduler.ProjectEndpoint, error)
	RotateEndpointKey(ctx context.Context, projectID, newKeyID, newSecret string) (scheduler.ProjectEndpoint, error)
	ClearEndpointSecondaryKey(ctx context.Context, projectID string) (scheduler.ProjectEndpoint, error)
}

// JobAPI 为管理台处理器依赖的最小任务定义管理接口。
type JobAPI interface {
	CreateJobDefinition(ctx context.Context, p scheduler.CreateJobDefinitionParams) (scheduler.JobDefinition, error)
	UpdateJobDefinition(ctx context.Context, p scheduler.UpdateJobDefinitionParams) (scheduler.JobDefinition, error)
	ListJobDefinitions(ctx context.Context) ([]scheduler.JobDefinition, error)
	ToggleJobDefinitionStatus(ctx context.Context, projectID, jobKey string) (scheduler.JobDefinition, error)
}

// RunAPI 为管理台处理器依赖的最小执行记录查询与重放接口。
type RunAPI interface {
	CreateManualRun(ctx context.Context, p scheduler.CreateManualRunParams) (scheduler.JobRun, error)
	ListJobRuns(ctx context.Context, filter scheduler.JobRunFilter) ([]scheduler.JobRun, error)
	GetJobRunByRunID(ctx context.Context, runID string) (scheduler.JobRun, error)
	ListAttemptsByRunID(ctx context.Context, runID string) ([]scheduler.AttemptRecord, error)
	ReplayDeadRun(ctx context.Context, runID string) (scheduler.JobRun, error)
	ReplayDeadRunsBatch(ctx context.Context, runIDs []string) (scheduler.BatchReplayResult, error)
}

// AuditAPI 为管理台处理器依赖的最小审计记录接口。
type AuditAPI interface {
	Record(ctx context.Context, entry audit.Entry) error
}

// AuditQueryAPI 为管理台审计日志列表依赖的最小查询接口，由 audit.Store 隐式实现。
type AuditQueryAPI interface {
	List(ctx context.Context, filter audit.Filter) ([]audit.Log, error)
}

// AlertConfig 表示告警配置页面的脱敏视图，不包含 Webhook 与加签密钥明文。
type AlertConfig struct {
	Enabled           bool   `json:"enabled"`
	WebhookConfigured bool   `json:"webhook_configured"`
	WebhookMasked     string `json:"webhook_masked,omitempty"`
	SecretConfigured  bool   `json:"secret_configured"`
	EventDead         bool   `json:"event_dead"`
	EventTimeout      bool   `json:"event_timeout"`
	EventEndpoint     bool   `json:"event_endpoint"`
	EventDBError      bool   `json:"event_db_error"`
	AggEnabled        bool   `json:"agg_enabled"`
	AggWindowSec      int    `json:"agg_window_sec"`
	BackoffBaseSec    int    `json:"backoff_base_sec"`
	BackoffMaxSec     int    `json:"backoff_max_sec"`
	BackoffResetSec   int    `json:"backoff_reset_sec"`
}

// BasePage 为所有管理台页面共享的视图数据。
type BasePage struct {
	Title       string
	Section     string
	ActiveNav   string
	Locale      string
	Theme       string
	Path        string
	Query       url.Values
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

// DashboardStats 为概览页 KPI 卡片聚合数据，全部来自调度仓储真实查询。
type DashboardStats struct {
	EndpointTotal  int
	EndpointActive int
	JobTotal       int
	JobEnabled     int
	RunTotal       int
	RunPending     int
	RunRetryWait   int
	RunAccepted    int
	RunSucceeded   int
	RunDead        int
	RunCanceled    int
}

// DashboardPage 为概览页面视图数据。
type DashboardPage struct {
	BasePage
	PermissionCount int
	PermissionList  []string
	Stats           DashboardStats
	RecentRuns      []JobRunView
}

// EndpointTabView 为接入点下拉选择器视图数据（用于任务定义页按接入点归属切换）。
type EndpointTabView struct {
	ProjectID string
	Name      string
	JobCount  int
}

// Handler 聚合管理台路由处理器依赖，调度侧按接入点、任务定义与执行记录三域拆分接口。
type Handler struct {
	auth       AuthAPI
	users      UserAPI
	roles      RoleAPI
	menus      MenuAPI
	endpoints  EndpointAPI
	jobs       JobAPI
	runs       RunAPI
	audit      AuditAPI
	auditQuery AuditQueryAPI
	alerts     AlertAPI
	ipAllow    IPAllowlistAPI
	renderer   *Renderer
}

// NewHandler 创建管理台处理器，调度侧三个小接口按域分别注入。
func NewHandler(authSvc AuthAPI, userSvc UserAPI, roleSvc RoleAPI, menuSvc MenuAPI, endpointSvc EndpointAPI, jobSvc JobAPI, runSvc RunAPI, auditSvc AuditAPI, renderer *Renderer) *Handler {
	handler := &Handler{
		auth:      authSvc,
		users:     userSvc,
		roles:     roleSvc,
		menus:     menuSvc,
		endpoints: endpointSvc,
		jobs:      jobSvc,
		runs:      runSvc,
		audit:     auditSvc,
		renderer:  renderer,
	}
	// 未额外注入查询实现时，自动复用实现了 AuditQueryAPI 的审计存储。
	if querySvc, ok := auditSvc.(AuditQueryAPI); ok {
		handler.auditQuery = querySvc
	}
	return handler
}

// WithAuditQuery 注入审计日志查询实现，替代默认从 auditSvc 推断的结果。
func (h *Handler) WithAuditQuery(querySvc AuditQueryAPI) *Handler {
	h.auditQuery = querySvc
	return h
}

// WithAlerts 注入告警配置存储实现；未注入时告警页展示默认空态。
func (h *Handler) WithAlerts(alertSvc AlertAPI) *Handler {
	h.alerts = alertSvc
	return h
}

// SetIPAllowlist 注入管理台与 /metrics 的 IP 白名单存储实现。
func (h *Handler) SetIPAllowlist(api IPAllowlistAPI) {
	if h == nil {
		return
	}
	h.ipAllow = api
}

// Routes 注册管理台全部 HTTP/htmx 路由，并按需挂载会话、RBAC 与 CSRF 中间件。
func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()

	mux.Handle("GET /static/", http.StripPrefix("/static/", h.renderer.AssetHandler()))
	mux.HandleFunc("GET /healthz", h.handleHealthz)
	mux.HandleFunc("GET /login", h.handleLoginPage)
	mux.HandleFunc("POST /login", h.handleLoginSubmit)
	mux.Handle("POST /logout", requireSession(h.auth)(csrfMiddleware(http.HandlerFunc(h.handleLogout))))
	mux.Handle("GET /{$}", requireSession(h.auth)(http.HandlerFunc(h.handleDashboard)))

	readGuard := func(permCode string, next http.HandlerFunc) http.Handler {
		return requirePermission(h.auth, h.auth, permCode)(next)
	}
	readAnyGuard := func(permCodes []string, next http.HandlerFunc) http.Handler {
		checker := anyPermissionChecker{inner: h.auth, codes: permCodes}
		return requirePermission(h.auth, checker, strings.Join(permCodes, " | "))(next)
	}
	writeAnyGuard := func(permCodes []string, next http.HandlerFunc) http.Handler {
		checker := anyPermissionChecker{inner: h.auth, codes: permCodes}
		return requirePermission(h.auth, checker, strings.Join(permCodes, " | "))(csrfMiddleware(next))
	}
	writeGuard := func(permCode string, next http.HandlerFunc) http.Handler {
		return requirePermission(h.auth, h.auth, permCode)(csrfMiddleware(next))
	}

	mux.Handle("GET /users", readGuard(perm.UserRead, h.handleListUsers))
	mux.Handle("POST /users", writeGuard(perm.UserWrite, h.handleCreateUser))
	mux.Handle("POST /users/{id}/roles", writeGuard(perm.UserWrite, h.handleAssignUserRoles))

	mux.Handle("GET /roles", readGuard(perm.RoleRead, h.handleListRoles))
	mux.Handle("POST /roles", writeGuard(perm.RoleWrite, h.handleCreateRole))
	mux.Handle("POST /roles/{id}/menus", writeGuard(perm.RoleWrite, h.handleAssignRoleMenus))

	mux.Handle("GET /menus", readGuard(perm.MenuRead, h.handleListMenus))
	mux.Handle("POST /menus", writeGuard(perm.MenuWrite, h.handleCreateMenu))

	mux.Handle("GET /api/v1/users", readGuard(perm.UserRead, h.handleListUsers))
	mux.Handle("POST /api/v1/users", writeGuard(perm.UserWrite, h.handleCreateUser))
	mux.Handle("POST /api/v1/users/{id}/roles", writeGuard(perm.UserWrite, h.handleAssignUserRoles))
	mux.Handle("GET /api/v1/roles", readGuard(perm.RoleRead, h.handleListRoles))
	mux.Handle("POST /api/v1/roles", writeGuard(perm.RoleWrite, h.handleCreateRole))
	mux.Handle("POST /api/v1/roles/{id}/menus", writeGuard(perm.RoleWrite, h.handleAssignRoleMenus))
	mux.Handle("GET /api/v1/menus", readGuard(perm.MenuRead, h.handleListMenus))
	mux.Handle("POST /api/v1/menus", writeGuard(perm.MenuWrite, h.handleCreateMenu))

	mux.Handle("GET /endpoints", readGuard(perm.EndpointRead, h.handleListEndpoints))
	mux.Handle("POST /endpoints", writeGuard(perm.EndpointWrite, h.handleCreateEndpoint))
	mux.Handle("POST /endpoints/{project_id}/toggle", writeGuard(perm.EndpointWrite, h.handleToggleEndpoint))
	mux.Handle("POST /endpoints/{project_id}/rotate-key", writeGuard(perm.EndpointWrite, h.handleRotateEndpointKey))
	mux.Handle("POST /endpoints/{project_id}/clear-secondary-key", writeGuard(perm.EndpointWrite, h.handleClearEndpointSecondaryKey))
	mux.Handle("GET /api/v1/endpoints", readGuard(perm.EndpointRead, h.handleListEndpoints))
	mux.Handle("POST /api/v1/endpoints", writeGuard(perm.EndpointWrite, h.handleCreateEndpoint))
	mux.Handle("POST /api/v1/endpoints/{project_id}/toggle", writeGuard(perm.EndpointWrite, h.handleToggleEndpoint))
	mux.Handle("POST /api/v1/endpoints/{project_id}/rotate-key", writeGuard(perm.EndpointWrite, h.handleRotateEndpointKey))
	mux.Handle("POST /api/v1/endpoints/{project_id}/clear-secondary-key", writeGuard(perm.EndpointWrite, h.handleClearEndpointSecondaryKey))

	mux.Handle("GET /jobs", readGuard(perm.JobRead, h.handleListJobs))
	mux.Handle("POST /jobs", writeGuard(perm.JobWrite, h.handleCreateJob))
	mux.Handle("POST /jobs/{project_id}/{job_key}", writeGuard(perm.JobWrite, h.handleUpdateJob))
	mux.Handle("POST /jobs/{project_id}/{job_key}/toggle", writeGuard(perm.JobWrite, h.handleToggleJob))
	mux.Handle("POST /jobs/{project_id}/{job_key}/trigger", writeGuard(perm.JobTrigger, h.handleTriggerJob))
	mux.Handle("GET /api/v1/jobs", readGuard(perm.JobRead, h.handleListJobs))
	mux.Handle("POST /api/v1/jobs", writeGuard(perm.JobWrite, h.handleCreateJob))
	mux.Handle("POST /api/v1/jobs/{project_id}/{job_key}", writeGuard(perm.JobWrite, h.handleUpdateJob))
	mux.Handle("POST /api/v1/jobs/{project_id}/{job_key}/toggle", writeGuard(perm.JobWrite, h.handleToggleJob))
	mux.Handle("POST /api/v1/jobs/{project_id}/{job_key}/trigger", writeGuard(perm.JobTrigger, h.handleTriggerJob))

	mux.Handle("GET /runs", readGuard(perm.RunRead, h.handleListRuns))
	mux.Handle("GET /runs/{run_id}", readGuard(perm.RunRead, h.handleRunDetail))
	mux.Handle("POST /runs/{run_id}/replay", writeGuard(perm.RunReplay, h.handleReplayRun))
	mux.Handle("POST /runs/replay-batch", writeGuard(perm.RunReplay, h.handleReplayRunsBatch))
	mux.Handle("GET /api/v1/runs", readGuard(perm.RunRead, h.handleListRuns))
	mux.Handle("GET /api/v1/runs/{run_id}", readGuard(perm.RunRead, h.handleRunDetail))
	mux.Handle("POST /api/v1/runs/{run_id}/replay", writeGuard(perm.RunReplay, h.handleReplayRun))
	mux.Handle("POST /api/v1/runs/replay-batch", writeGuard(perm.RunReplay, h.handleReplayRunsBatch))

	mux.Handle("GET /api/v1/alerts", readGuard(perm.AlertRead, h.handleGetAlerts))
	mux.Handle("POST /api/v1/alerts", writeGuard(perm.AlertWrite, h.handleUpdateAlerts))
	mux.Handle("POST /api/v1/alerts/test", writeGuard(perm.AlertWrite, h.handleTestAlert))

	mux.Handle("GET /api/v1/security/ip-allowlist", readGuard(perm.SecurityRead, h.handleGetIPAllowlist))
	mux.Handle("POST /api/v1/security/ip-allowlist", writeGuard(perm.SecurityWrite, h.handleUpdateIPAllowlist))

	// 审计与告警：审计列表走 action 精确匹配 + 关键词模糊查询；告警与安全配置页面兼容对应权限与 system:manage。
	mux.Handle("GET /audit", readGuard(perm.AuditRead, h.handleListAudit))
	mux.Handle("GET /api/v1/audit", readGuard(perm.AuditRead, h.handleListAudit))
	mux.Handle("GET /alerts", readAnyGuard([]string{perm.AlertRead, perm.SystemManage}, h.handleAlertsPage))
	mux.Handle("POST /alerts", writeAnyGuard([]string{perm.AlertWrite, perm.SystemManage}, h.handleAlertsSubmit))
	mux.Handle("GET /security", readAnyGuard([]string{perm.SecurityRead, perm.SystemManage}, h.handleSecurityPage))
	mux.Handle("POST /security", writeAnyGuard([]string{perm.SecurityWrite, perm.SystemManage}, h.handleSecuritySubmit))

	return i18n.Middleware(mux)
}

// anyPermissionChecker 在多个权限码之间按“任一满足”语义校验权限。
type anyPermissionChecker struct {
	inner interface {
		HasPermission(ctx context.Context, userID int64, permCode string) (bool, error)
	}
	codes []string
}

// HasPermission 依次检查给定权限码，任一通过即视为拥有权限。
func (c anyPermissionChecker) HasPermission(ctx context.Context, userID int64, _ string) (bool, error) {
	for _, code := range c.codes {
		allowed, err := c.inner.HasPermission(ctx, userID, code)
		if err != nil {
			return false, err
		}
		if allowed {
			return true, nil
		}
	}
	return false, nil
}

func (h *Handler) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handler) handleLoginPage(w http.ResponseWriter, r *http.Request) {
	if _, err := h.auth.Authenticate(r.Context(), r); err == nil {
		http.Redirect(w, r, "/", http.StatusFound)
		return
	}
	locale := i18n.LocaleFromContext(r.Context())
	page := LoginPage{BasePage: BasePage{Title: i18n.T(locale, "common.login"), Locale: locale, Theme: themeFromRequest(r)}}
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
	locale := i18n.LocaleFromContext(r.Context())
	page := LoginPage{
		BasePage: BasePage{Title: i18n.T(locale, "common.login"), Locale: locale, Theme: themeFromRequest(r), Error: message},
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

	stats, recent, statsErr := h.loadDashboardData(r)
	if statsErr != nil {
		h.logError(r.Context(), "聚合概览统计数据失败", statsErr)
		writeGenericError(w, r, http.StatusInternalServerError)
		return
	}

	if isAPIRequest(r) {
		writeJSON(w, http.StatusOK, map[string]any{
			"user":        base.User,
			"permissions": perms,
			"stats":       stats,
		})
		return
	}

	page := DashboardPage{
		BasePage:        base,
		PermissionCount: len(perms),
		PermissionList:  perms,
		Stats:           stats,
		RecentRuns:      recent,
	}
	if err := h.renderer.Render(w, "dashboard", "", http.StatusOK, page); err != nil {
		h.renderFailed(r.Context(), err)
		writeGenericError(w, r, http.StatusInternalServerError)
	}
}

// loadDashboardData 从调度仓储聚合概览 KPI 与最近执行记录。
func (h *Handler) loadDashboardData(r *http.Request) (DashboardStats, []JobRunView, error) {
	var stats DashboardStats
	recent := make([]JobRunView, 0)
	if h.endpoints == nil || h.jobs == nil || h.runs == nil {
		return stats, recent, nil
	}
	endpoints, err := h.endpoints.ListEndpoints(r.Context())
	if err != nil {
		return stats, nil, fmt.Errorf("admin: 查询接入点统计失败: %w", err)
	}
	stats.EndpointTotal = len(endpoints)
	for i := range endpoints {
		if endpoints[i].Status == scheduler.EndpointStatusActive {
			stats.EndpointActive++
		}
	}
	defs, err := h.jobs.ListJobDefinitions(r.Context())
	if err != nil {
		return stats, nil, fmt.Errorf("admin: 查询任务定义统计失败: %w", err)
	}
	stats.JobTotal = len(defs)
	for i := range defs {
		if defs[i].Status == scheduler.JobStatusEnabled {
			stats.JobEnabled++
		}
	}
	runs, err := h.runs.ListJobRuns(r.Context(), scheduler.JobRunFilter{Limit: 200})
	if err != nil {
		return stats, nil, fmt.Errorf("admin: 查询执行记录统计失败: %w", err)
	}
	stats.RunTotal = len(runs)
	for i := range runs {
		switch runs[i].Status {
		case scheduler.RunStatusPending:
			stats.RunPending++
		case scheduler.RunStatusRetryWait:
			stats.RunRetryWait++
		case scheduler.RunStatusAccepted:
			stats.RunAccepted++
		case scheduler.RunStatusSucceeded:
			stats.RunSucceeded++
		case scheduler.RunStatusDead:
			stats.RunDead++
		case scheduler.RunStatusCanceled:
			stats.RunCanceled++
		}
	}
	limit := 8
	if len(runs) < limit {
		limit = len(runs)
	}
	for i := 0; i < limit; i++ {
		recent = append(recent, toJobRunView(runs[i]))
	}
	return stats, recent, nil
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
	locale := i18n.LocaleFromContext(r.Context())
	section, activeNav := pageNavMeta(r.URL.Path)
	return BasePage{
		Title:       title,
		Section:     section,
		ActiveNav:   activeNav,
		Locale:      locale,
		Theme:       themeFromRequest(r),
		Path:        r.URL.Path,
		Query:       r.URL.Query(),
		User:        session.User,
		CSRFToken:   session.CSRFToken,
		Permissions: perms,
		Nav:         nav,
	}, nil
}

// pageNavMeta 根据请求路径推导面包屑所属模块与侧栏激活项。
func pageNavMeta(path string) (section, activeNav string) {
	switch {
	case path == "/" || path == "":
		return "调度中心", "dashboard"
	case strings.HasPrefix(path, "/endpoints"):
		return "调度中心", "endpoints"
	case strings.HasPrefix(path, "/jobs"):
		return "调度中心", "jobs"
	case strings.HasPrefix(path, "/runs"):
		return "调度中心", "runs"
	case strings.HasPrefix(path, "/users"):
		return "系统管理", "users"
	case strings.HasPrefix(path, "/roles"):
		return "系统管理", "roles"
	case strings.HasPrefix(path, "/menus"):
		return "系统管理", "menus"
	case strings.HasPrefix(path, "/alerts"):
		return "系统管理", "alerts"
	case strings.HasPrefix(path, "/security"):
		return "系统管理", "security"
	case strings.HasPrefix(path, "/audit"):
		return "系统管理", "audit"
	default:
		return "调度中心", ""
	}
}

// themeFromRequest 从 Cookie 读取主题偏好（light/dark），默认 light。
func themeFromRequest(r *http.Request) string {
	if r == nil {
		return "light"
	}
	if cookie, err := r.Cookie("x1ayu_theme"); err == nil && cookie.Value == "dark" {
		return "dark"
	}
	return "light"
}

// requestTraceID 读取请求链路 TraceID：优先使用中间件写入 context 的值，
// 未经过中间件（如单测直接调用 Routes）时回退读取 X-Trace-ID 请求头，确保手动触发透传不丢失。
func requestTraceID(r *http.Request) string {
	if traceID := observability.TraceIDFromContext(r.Context()); traceID != "" {
		return traceID
	}
	return strings.TrimSpace(r.Header.Get(observability.HeaderTraceID))
}

func (h *Handler) actor(r *http.Request) auth.Actor {
	session, _ := auth.SessionFromContext(r.Context())
	return auth.Actor{
		UserID:   session.User.ID,
		Username: session.User.Username,
		TraceID:  requestTraceID(r),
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
	case errors.Is(err, auth.ErrConflict), errors.Is(err, scheduler.ErrDuplicate):
		return http.StatusConflict, "记录已存在，请检查唯一字段"
	case errors.Is(err, auth.ErrNotFound), errors.Is(err, scheduler.ErrNotFound):
		return http.StatusNotFound, "目标记录不存在"
	case errors.Is(err, scheduler.ErrStateConflict):
		return http.StatusConflict, "当前状态不允许执行该操作"
	default:
		return http.StatusBadRequest, "操作失败，请检查输入后重试"
	}
}

func (h *Handler) recordAudit(ctx context.Context, r *http.Request, action, targetType, targetID string, detail map[string]any) error {
	if h.audit == nil {
		return errors.New("admin: 未配置审计记录器")
	}
	actor := h.actor(r)
	traceID := actor.TraceID
	if traceID == "" {
		traceID = observability.TraceIDFromContext(ctx)
	}
	return h.audit.Record(ctx, audit.Entry{
		ActorUserID:   actor.UserID,
		ActorUsername: actor.Username,
		Action:        action,
		TargetType:    targetType,
		TargetID:      targetID,
		Detail:        detail,
		TraceID:       traceID,
	})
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
