package auth

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"log/slog"
	"net/http"
	"strings"

	"github.com/lize-y/x1ayu_job/internal/platform/observability"
)

// CSRF 请求头与表单字段名称。
const (
	HeaderCSRF    = "X-CSRF-Token"
	FormFieldCSRF = "_csrf"
)

type sessionContextKey struct{}

// WithSession 将会话信息写入 context，供后续中间件与处理器读取。
func WithSession(ctx context.Context, session Session) context.Context {
	return context.WithValue(ctx, sessionContextKey{}, session)
}

// SessionFromContext 从 context 中读取已认证会话。
func SessionFromContext(ctx context.Context) (Session, bool) {
	if ctx == nil {
		return Session{}, false
	}
	session, ok := ctx.Value(sessionContextKey{}).(Session)
	return session, ok
}

// RequireSession 校验登录会话，未登录时按 API/htmx/页面返回 401 或重定向登录页。
func RequireSession(authn SessionAuthenticator) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			session, err := authn.Authenticate(r.Context(), r)
			if err != nil {
				if !errors.Is(err, ErrUnauthorized) {
					logInternalError(r.Context(), "会话认证失败", err)
				}
				rejectUnauthorized(w, r)
				return
			}
			next.ServeHTTP(w, r.WithContext(WithSession(r.Context(), session)))
		})
	}
}

// RequirePermission 校验当前用户是否拥有指定菜单或按钮权限码。
// 未登录返回 401（页面请求重定向 /login），无权限返回 403（htmx 返回 HTML 片段，API 返回 JSON）。
func RequirePermission(authn SessionAuthenticator, checker PermissionChecker, permCode string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			session, err := authn.Authenticate(r.Context(), r)
			if err != nil {
				if !errors.Is(err, ErrUnauthorized) {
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

			next.ServeHTTP(w, r.WithContext(WithSession(r.Context(), session)))
		})
	}
}

// CSRF 保护所有非登录写请求（POST/PUT/PATCH/DELETE），校验 X-CSRF-Token 或 _csrf 表单字段。
func CSRF(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isSafeMethod(r.Method) || r.URL.Path == "/login" {
			next.ServeHTTP(w, r)
			return
		}

		session, ok := SessionFromContext(r.Context())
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

func isAPIRequest(r *http.Request) bool {
	if strings.HasPrefix(r.URL.Path, "/api/") {
		return true
	}
	accept := r.Header.Get("Accept")
	return strings.Contains(accept, "application/json")
}

func isHXRequest(r *http.Request) bool {
	return r.Header.Get("HX-Request") == "true"
}

func rejectUnauthorized(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if isAPIRequest(r) {
		writeJSONError(ctx, w, http.StatusUnauthorized, "UNAUTHORIZED", "未登录或会话已失效")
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
		writeJSONError(ctx, w, http.StatusForbidden, "FORBIDDEN", message)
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
		writeJSONError(ctx, w, http.StatusInternalServerError, "INTERNAL_ERROR", "服务内部错误")
		return
	}
	fragment := `<div class="alert alert-error" role="alert">服务内部错误，请稍后重试</div>`
	if isHXRequest(r) {
		writeHTMLFragment(ctx, w, http.StatusInternalServerError, fragment)
		return
	}
	writeHTMLFragment(ctx, w, http.StatusInternalServerError, "<!doctype html><html lang=\"zh-CN\"><head><meta charset=\"utf-8\"><title>500 服务内部错误</title></head><body><h1>500 服务内部错误</h1>"+fragment+"</body></html>")
}

func writeJSONError(ctx context.Context, w http.ResponseWriter, status int, code, message string) {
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
