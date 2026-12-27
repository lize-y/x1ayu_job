package httpadmin

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"log/slog"
	"net/http"
	"time"

	"github.com/lize-y/x1ayu_job/internal/domain/auth"
	"github.com/lize-y/x1ayu_job/internal/platform/observability"
)

// CSRF 请求头与表单字段名称。
const (
	HeaderCSRF    = "X-CSRF-Token"
	FormFieldCSRF = "_csrf"
)

// requestCookieCarrier 将 *http.Request 适配为 auth.SessionCarrier，用于从请求 Cookie 读取会话令牌。
type requestCookieCarrier struct {
	req *http.Request
}

// CookieValue 读取指定名称的 Cookie 值，未携带或请求为空时返回空字符串。
func (c requestCookieCarrier) CookieValue(name string) string {
	if c.req == nil {
		return ""
	}
	cookie, err := c.req.Cookie(name)
	if err != nil {
		return ""
	}
	return cookie.Value
}

// domainSessionAPI 将领域层仅感知 Cookie 令牌的 *auth.Service 适配为传输层面向 *http.Request 的 AuthAPI。
type domainSessionAPI struct {
	svc *auth.Service
}

// Authenticate 从请求 Cookie 读取会话令牌并委托领域服务校验。
func (d domainSessionAPI) Authenticate(ctx context.Context, r *http.Request) (auth.Session, error) {
	if d.svc == nil {
		return auth.Session{}, auth.ErrUnauthorized
	}
	token := requestCookieCarrier{req: r}.CookieValue(d.svc.CookieName())
	return d.svc.Authenticate(ctx, token)
}

// Login 校验凭证并写入安全 HttpOnly Session Cookie。
func (d domainSessionAPI) Login(ctx context.Context, w http.ResponseWriter, username, password string) (auth.Session, error) {
	if d.svc == nil {
		return auth.Session{}, errors.New("admin: 认证服务未初始化")
	}
	session, rawToken, err := d.svc.Login(ctx, username, password)
	if err != nil {
		return auth.Session{}, err
	}
	ttl := d.svc.CookieTTL()
	writeSessionCookie(w, d.svc.CookieName(), rawToken, d.svc.CookieSecure(), int(ttl.Seconds()), session.ExpiresAt)
	return session, nil
}

// Logout 读取请求 Cookie 中的令牌并删除数据库会话，同时清理 Cookie。
func (d domainSessionAPI) Logout(ctx context.Context, w http.ResponseWriter, r *http.Request) error {
	if d.svc == nil {
		return errors.New("admin: 认证服务未初始化")
	}
	token := requestCookieCarrier{req: r}.CookieValue(d.svc.CookieName())
	err := d.svc.Logout(ctx, token)
	clearSessionCookie(w, d.svc.CookieName(), d.svc.CookieSecure())
	return err
}

// HasPermission 判断用户是否拥有指定权限码。
func (d domainSessionAPI) HasPermission(ctx context.Context, userID int64, permCode string) (bool, error) {
	return d.svc.HasPermission(ctx, userID, permCode)
}

// PermissionSet 返回用户权限码集合。
func (d domainSessionAPI) PermissionSet(ctx context.Context, userID int64) (map[string]bool, error) {
	return d.svc.PermissionSet(ctx, userID)
}

// NavMenus 返回用户可见的树形导航菜单。
func (d domainSessionAPI) NavMenus(ctx context.Context, userID int64) ([]auth.Menu, error) {
	return d.svc.NavMenus(ctx, userID)
}

// NewSessionAPI 将领域认证服务适配为管理台处理器依赖的 AuthAPI。
func NewSessionAPI(svc *auth.Service) AuthAPI {
	return domainSessionAPI{svc: svc}
}

// requireSession 校验登录会话，未登录时按 API/htmx/页面返回 401 或重定向登录页。
func requireSession(api AuthAPI) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			session, err := api.Authenticate(r.Context(), r)
			if err != nil {
				if !errors.Is(err, auth.ErrUnauthorized) {
					logInternalError(r.Context(), "会话认证失败", err)
				}
				rejectUnauthorized(w, r)
				return
			}
			next.ServeHTTP(w, r.WithContext(auth.WithSession(r.Context(), session)))
		})
	}
}

// requirePermission 校验当前用户是否拥有指定菜单或按钮权限码。
// 未登录返回 401（页面请求重定向 /login），无权限返回 403（htmx 返回 HTML 片段，API 返回 JSON）。
func requirePermission(api AuthAPI, checker auth.PermissionChecker, permCode string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			session, err := api.Authenticate(r.Context(), r)
			if err != nil {
				if !errors.Is(err, auth.ErrUnauthorized) {
					logInternalError(r.Context(), "会话认证失败", err)
				}
				rejectUnauthorized(w, r)
				return
			}

			allowed, err := checker.HasPermission(r.Context(), session.User.ID, permCode)
			if err != nil {
				logInternalError(r.Context(), "权限校验失败", err)
				rejectInternalError(w, r)
				return
			}
			if !allowed {
				rejectForbidden(w, r, fmt.Sprintf("无权限执行该操作（需要权限码：%s）", permCode))
				return
			}

			next.ServeHTTP(w, r.WithContext(auth.WithSession(r.Context(), session)))
		})
	}
}

// csrfMiddleware 保护所有非登录写请求（POST/PUT/PATCH/DELETE），校验 X-CSRF-Token 或 _csrf 表单字段。
func csrfMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isSafeMethod(r.Method) || r.URL.Path == "/login" {
			next.ServeHTTP(w, r)
			return
		}

		session, ok := auth.SessionFromContext(r.Context())
		if !ok {
			rejectUnauthorized(w, r)
			return
		}

		token := r.Header.Get(HeaderCSRF)
		if token == "" {
			if err := r.ParseForm(); err == nil {
				token = r.PostFormValue(FormFieldCSRF)
			}
		}
		if token == "" || subtle.ConstantTimeCompare([]byte(token), []byte(session.CSRFToken)) != 1 {
			rejectForbidden(w, r, "CSRF 校验失败，请刷新页面后重试")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func isSafeMethod(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodTrace:
		return true
	default:
		return false
	}
}

// writeSessionCookie 向响应写入会话 Cookie（HttpOnly + SameSite=Lax，Secure 由部署配置控制）。
func writeSessionCookie(w http.ResponseWriter, name, rawToken string, secure bool, maxAge int, expiresAt time.Time) {
	//nolint:gosec // G124: Cookie 始终设置 HttpOnly 与 SameSite=Lax，Secure 由部署环境 COOKIE_SECURE 控制。
	http.SetCookie(w, &http.Cookie{
		Name:     name,
		Value:    rawToken,
		Path:     "/",
		HttpOnly: true,
		Secure:   secure,
		SameSite: http.SameSiteLaxMode,
		Expires:  expiresAt,
		MaxAge:   maxAge,
	})
}

// clearSessionCookie 清理会话 Cookie，使浏览器立即失效。
func clearSessionCookie(w http.ResponseWriter, name string, secure bool) {
	//nolint:gosec // G124: Cookie 始终设置 HttpOnly 与 SameSite=Lax，Secure 由部署环境 COOKIE_SECURE 控制。
	http.SetCookie(w, &http.Cookie{
		Name:     name,
		Value:    "",
		Path:     "/",
		HttpOnly: true,
		Secure:   secure,
		SameSite: http.SameSiteLaxMode,
		Expires:  time.Unix(1, 0),
		MaxAge:   -1,
	})
}

func rejectUnauthorized(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if isAPIRequest(r) {
		writeJSONError(w, http.StatusUnauthorized, "UNAUTHORIZED", "未登录或会话已失效")
		return
	}
	if isHXRequest(r) {
		w.Header().Set("HX-Redirect", "/login")
		writeHTMLFragment(ctx, w, http.StatusUnauthorized, `<div class="alert alert-error" role="alert">登录已失效，请重新登录</div>`)
		return
	}
	status := http.StatusFound
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		status = http.StatusSeeOther
	}
	http.Redirect(w, r, "/login", status)
}

func rejectForbidden(w http.ResponseWriter, r *http.Request, message string) {
	ctx := r.Context()
	if isAPIRequest(r) {
		writeJSONErrorCtx(ctx, w, http.StatusForbidden, "FORBIDDEN", message)
		return
	}
	fragment := fmt.Sprintf(`<div class="alert alert-error" role="alert">%s</div>`, html.EscapeString(message))
	if isHXRequest(r) {
		writeHTMLFragment(ctx, w, http.StatusForbidden, fragment)
		return
	}
	writeHTMLFragment(ctx, w, http.StatusForbidden, "<!doctype html><html lang=\"zh-CN\"><head><meta charset=\"utf-8\"><title>403 无权限</title></head><body><h1>403 无权限</h1>"+fragment+"</body></html>")
}

func rejectInternalError(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if isAPIRequest(r) {
		writeJSONErrorCtx(ctx, w, http.StatusInternalServerError, "INTERNAL_ERROR", "服务内部错误")
		return
	}
	fragment := `<div class="alert alert-error" role="alert">服务内部错误，请稍后重试</div>`
	if isHXRequest(r) {
		writeHTMLFragment(ctx, w, http.StatusInternalServerError, fragment)
		return
	}
	writeHTMLFragment(ctx, w, http.StatusInternalServerError, "<!doctype html><html lang=\"zh-CN\"><head><meta charset=\"utf-8\"><title>500 服务内部错误</title></head><body><h1>500 服务内部错误</h1>"+fragment+"</body></html>")
}

func writeJSONErrorCtx(ctx context.Context, w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(map[string]string{
		"code":    code,
		"message": message,
	}); err != nil {
		slog.Default().WarnContext(ctx, "写入 JSON 错误响应失败", slog.String("error", err.Error()))
	}
}

func writeHTMLFragment(ctx context.Context, w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	if _, err := w.Write([]byte(body)); err != nil {
		slog.Default().WarnContext(ctx, "写入 HTML 响应失败", slog.String("error", err.Error()))
	}
}

func logInternalError(ctx context.Context, message string, err error) {
	slog.Default().WarnContext(ctx, message,
		slog.String("trace_id", observability.TraceIDFromContext(ctx)),
		slog.String("error", err.Error()),
	)
}
