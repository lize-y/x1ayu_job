package httpadmin

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/lize-y/x1ayu_job/internal/domain/auth"
)

func TestRequirePermission(t *testing.T) {
	t.Parallel()

	now := time.Now()
	validSession := auth.Session{
		User:      auth.SessionUser{ID: 7, Username: "admin", DisplayName: "管理员", Status: auth.StatusActive},
		CSRFToken: "csrf-token",
		ExpiresAt: now.Add(time.Hour),
	}

	tests := []struct {
		name            string
		authErr         error
		allowed         bool
		method          string
		path            string
		headers         map[string]string
		wantStatus      int
		wantLocation    string
		wantHXRedirect  string
		wantContentType string
		wantBody        []string
		wantNotBody     []string
		wantCalled      bool
	}{
		{
			name:            "未登录 API 返回 401 JSON",
			authErr:         auth.ErrUnauthorized,
			method:          http.MethodGet,
			path:            "/api/v1/users",
			wantStatus:      http.StatusUnauthorized,
			wantContentType: "application/json",
			wantBody:        []string{"UNAUTHORIZED"},
			wantNotBody:     []string{"<!doctype html>"},
		},
		{
			name:         "未登录页面请求重定向登录页",
			authErr:      auth.ErrUnauthorized,
			method:       http.MethodGet,
			path:         "/users",
			wantStatus:   http.StatusFound,
			wantLocation: "/login",
		},
		{
			name:           "未登录 htmx 请求返回 401 并设置 HX-Redirect",
			authErr:        auth.ErrUnauthorized,
			method:         http.MethodGet,
			path:           "/users",
			headers:        map[string]string{"HX-Request": "true"},
			wantStatus:     http.StatusUnauthorized,
			wantHXRedirect: "/login",
			wantBody:       []string{"登录已失效"},
		},
		{
			name:            "已登录但无权限 API 返回 403 JSON",
			allowed:         false,
			method:          http.MethodGet,
			path:            "/api/v1/users",
			wantStatus:      http.StatusForbidden,
			wantContentType: "application/json",
			wantBody:        []string{"FORBIDDEN", "user:write"},
		},
		{
			name:            "已登录但无权限 htmx 请求返回 HTML 片段",
			allowed:         false,
			method:          http.MethodGet,
			path:            "/users",
			headers:         map[string]string{"HX-Request": "true"},
			wantStatus:      http.StatusForbidden,
			wantContentType: "text/html",
			wantBody:        []string{"无权限执行该操作", "user:write"},
			wantNotBody:     []string{"<!doctype html>"},
		},
		{
			name:        "已登录但无权限普通页面返回 403",
			allowed:     false,
			method:      http.MethodGet,
			path:        "/users",
			wantStatus:  http.StatusForbidden,
			wantBody:    []string{"403 无权限", "user:write"},
			wantNotBody: []string{"UNAUTHORIZED"},
		},
		{
			name:       "拥有权限放行并注入会话上下文",
			allowed:    true,
			method:     http.MethodGet,
			path:       "/users",
			wantStatus: http.StatusOK,
			wantBody:   []string{"ok"},
			wantCalled: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			authn := &fakeAuthAPI{session: validSession, authErr: tc.authErr}
			checker := &fakePermissionChecker{allowed: tc.allowed}
			called := false
			next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				called = true
				session, ok := auth.SessionFromContext(r.Context())
				if !ok || session.User.ID != validSession.User.ID {
					t.Errorf("处理器未获取到会话上下文")
				}
				if _, err := w.Write([]byte("ok")); err != nil {
					t.Errorf("写入响应失败: %v", err)
				}
			})

			handler := requirePermission(authn, checker, "user:write")(next)
			req := httptest.NewRequestWithContext(context.Background(), tc.method, tc.path, http.NoBody)
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("状态码 = %d，期望 %d，响应体=%s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if tc.wantLocation != "" && rec.Header().Get("Location") != tc.wantLocation {
				t.Fatalf("Location = %q，期望 %q", rec.Header().Get("Location"), tc.wantLocation)
			}
			if tc.wantHXRedirect != "" && rec.Header().Get("HX-Redirect") != tc.wantHXRedirect {
				t.Fatalf("HX-Redirect = %q，期望 %q", rec.Header().Get("HX-Redirect"), tc.wantHXRedirect)
			}
			if tc.wantContentType != "" && !strings.Contains(rec.Header().Get("Content-Type"), tc.wantContentType) {
				t.Fatalf("Content-Type = %q，期望包含 %q", rec.Header().Get("Content-Type"), tc.wantContentType)
			}
			if called != tc.wantCalled {
				t.Fatalf("处理器是否被调用 = %v，期望 %v", called, tc.wantCalled)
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
			if tc.authErr == nil && tc.wantCalled {
				if !checker.called || checker.gotUserID != validSession.User.ID || checker.gotPermCode != "user:write" {
					t.Fatalf("权限校验入参异常: called=%v userID=%d perm=%q", checker.called, checker.gotUserID, checker.gotPermCode)
				}
			}
		})
	}
}

func TestRequirePermissionPermissionCheckErrorReturns500(t *testing.T) {
	t.Parallel()

	authn := &fakeAuthAPI{session: auth.Session{User: auth.SessionUser{ID: 1, Status: auth.StatusActive}}}
	checker := &fakePermissionChecker{err: errors.New("数据库不可用")}
	handler := requirePermission(authn, checker, "user:read")(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		t.Fatal("权限查询异常时不应进入处理器")
	}))

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v1/users", http.NoBody)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("状态码 = %d，期望 500", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "INTERNAL_ERROR") {
		t.Fatalf("响应体缺少 INTERNAL_ERROR: %s", rec.Body.String())
	}
}

func TestCSRFMiddleware(t *testing.T) {
	t.Parallel()

	session := auth.Session{
		User:      auth.SessionUser{ID: 1, Username: "admin", Status: auth.StatusActive},
		CSRFToken: "csrf-ok",
		ExpiresAt: time.Now().Add(time.Hour),
	}
	authn := &fakeAuthAPI{session: session}

	newRequest := func(method, path, body, contentType string, headers map[string]string) *http.Request {
		var reader *strings.Reader
		if body == "" {
			reader = strings.NewReader("")
		} else {
			reader = strings.NewReader(body)
		}
		req := httptest.NewRequestWithContext(context.Background(), method, path, reader)
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		return req
	}

	formBody := url.Values{FormFieldCSRF: {"csrf-ok"}}.Encode()

	tests := []struct {
		name            string
		useSession      bool
		method          string
		path            string
		body            string
		contentType     string
		headers         map[string]string
		wantStatus      int
		wantCalled      bool
		wantContentType string
		wantBody        []string
	}{
		{
			name:       "写请求携带合法 Header Token 放行",
			useSession: true,
			method:     http.MethodPost,
			path:       "/users",
			headers:    map[string]string{HeaderCSRF: "csrf-ok"},
			wantStatus: http.StatusOK,
			wantCalled: true,
		},
		{
			name:        "写请求携带合法表单字段放行",
			useSession:  true,
			method:      http.MethodPost,
			path:        "/users",
			body:        formBody,
			contentType: "application/x-www-form-urlencoded",
			wantStatus:  http.StatusOK,
			wantCalled:  true,
		},
		{
			name:       "写请求缺少 Token 被拦截",
			useSession: true,
			method:     http.MethodPost,
			path:       "/users",
			wantStatus: http.StatusForbidden,
			wantCalled: false,
			wantBody:   []string{"CSRF 校验失败"},
		},
		{
			name:       "写请求错误 Header Token 被拦截",
			useSession: true,
			method:     http.MethodDelete,
			path:       "/users/1",
			headers:    map[string]string{HeaderCSRF: "csrf-wrong"},
			wantStatus: http.StatusForbidden,
			wantCalled: false,
		},
		{
			name:       "PATCH 同样受 CSRF 保护",
			useSession: true,
			method:     http.MethodPatch,
			path:       "/users/1",
			wantStatus: http.StatusForbidden,
			wantCalled: false,
		},
		{
			name:            "API 缺少 Token 返回 JSON 403",
			useSession:      true,
			method:          http.MethodPost,
			path:            "/api/v1/users",
			wantStatus:      http.StatusForbidden,
			wantCalled:      false,
			wantContentType: "application/json",
			wantBody:        []string{"FORBIDDEN"},
		},
		{
			name:            "htmx 缺少 Token 返回 HTML 片段",
			useSession:      true,
			method:          http.MethodPost,
			path:            "/users",
			headers:         map[string]string{"HX-Request": "true"},
			wantStatus:      http.StatusForbidden,
			wantCalled:      false,
			wantContentType: "text/html",
			wantBody:        []string{"CSRF 校验失败"},
		},
		{
			name:       "安全方法 GET 无需 Token",
			useSession: true,
			method:     http.MethodGet,
			path:       "/users",
			wantStatus: http.StatusOK,
			wantCalled: true,
		},
		{
			name:       "登录路由无需 CSRF Token",
			useSession: false,
			method:     http.MethodPost,
			path:       "/login",
			wantStatus: http.StatusOK,
			wantCalled: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			called := false
			next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				called = true
				if _, err := w.Write([]byte("ok")); err != nil {
					t.Errorf("写入响应失败: %v", err)
				}
			})

			var handler http.Handler
			if tc.useSession {
				handler = requireSession(authn)(csrfMiddleware(next))
			} else {
				handler = csrfMiddleware(next)
			}

			req := newRequest(tc.method, tc.path, tc.body, tc.contentType, tc.headers)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("状态码 = %d，期望 %d，响应体=%s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if called != tc.wantCalled {
				t.Fatalf("处理器是否被调用 = %v，期望 %v", called, tc.wantCalled)
			}
			if tc.wantContentType != "" && !strings.Contains(rec.Header().Get("Content-Type"), tc.wantContentType) {
				t.Fatalf("Content-Type = %q，期望包含 %q", rec.Header().Get("Content-Type"), tc.wantContentType)
			}
			for _, want := range tc.wantBody {
				if !strings.Contains(rec.Body.String(), want) {
					t.Fatalf("响应体缺少 %q，实际=%s", want, rec.Body.String())
				}
			}
		})
	}
}

// fakePermissionChecker 为中间件单测提供可控的权限校验结果与入参记录。
type fakePermissionChecker struct {
	allowed     bool
	err         error
	called      bool
	gotUserID   int64
	gotPermCode string
}

func (f *fakePermissionChecker) HasPermission(_ context.Context, userID int64, permCode string) (bool, error) {
	f.called = true
	f.gotUserID = userID
	f.gotPermCode = permCode
	return f.allowed, f.err
}
