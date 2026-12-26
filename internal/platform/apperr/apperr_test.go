package apperr

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type sentinelError struct {
	msg string
}

func (e *sentinelError) Error() string {
	return e.msg
}

func TestStandardConstructors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		build      func(string, error) *AppError
		wantCode   Code
		wantStatus int
		wantKey    string
		wantMsg    string
	}{
		{
			name:       "InvalidArgument",
			build:      InvalidArgument,
			wantCode:   CodeInvalidArgument,
			wantStatus: http.StatusBadRequest,
			wantKey:    MessageKeyInvalidArgument,
			wantMsg:    "请求参数不合法",
		},
		{
			name:       "Unauthorized",
			build:      Unauthorized,
			wantCode:   CodeUnauthorized,
			wantStatus: http.StatusUnauthorized,
			wantKey:    MessageKeyUnauthorized,
			wantMsg:    "未认证或登录已失效",
		},
		{
			name:       "Forbidden",
			build:      Forbidden,
			wantCode:   CodeForbidden,
			wantStatus: http.StatusForbidden,
			wantKey:    MessageKeyForbidden,
			wantMsg:    "无权执行该操作",
		},
		{
			name:       "NotFound",
			build:      NotFound,
			wantCode:   CodeNotFound,
			wantStatus: http.StatusNotFound,
			wantKey:    MessageKeyNotFound,
			wantMsg:    "请求的资源不存在",
		},
		{
			name:       "Conflict",
			build:      Conflict,
			wantCode:   CodeConflict,
			wantStatus: http.StatusConflict,
			wantKey:    MessageKeyConflict,
			wantMsg:    "资源状态冲突",
		},
		{
			name:       "RateLimited",
			build:      RateLimited,
			wantCode:   CodeRateLimited,
			wantStatus: http.StatusTooManyRequests,
			wantKey:    MessageKeyRateLimited,
			wantMsg:    "请求过于频繁，请稍后重试",
		},
		{
			name:       "Internal",
			build:      Internal,
			wantCode:   CodeInternal,
			wantStatus: http.StatusInternalServerError,
			wantKey:    MessageKeyInternal,
			wantMsg:    "服务内部错误，请稍后重试",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := tc.build("", nil)
			if got.Code != tc.wantCode || got.HTTPStatus != tc.wantStatus ||
				got.MessageKey != tc.wantKey || got.DefaultMessage != tc.wantMsg {
				t.Fatalf("构造结果异常: %+v", got)
			}
			if got.Error() != tc.wantMsg {
				t.Fatalf("Error() = %q，期望 %q", got.Error(), tc.wantMsg)
			}
			if got.Unwrap() != nil {
				t.Fatalf("无底层错误时 Unwrap() 应为 nil，实际 %v", got.Unwrap())
			}
		})
	}
}

func TestCustomMessageAndCause(t *testing.T) {
	t.Parallel()

	cause := &sentinelError{msg: "底层数据库连接串 password=secret"}
	appErr := InvalidArgument("参数格式错误", cause)
	if appErr.DefaultMessage != "参数格式错误" {
		t.Fatalf("DefaultMessage = %q", appErr.DefaultMessage)
	}
	if !errors.Is(appErr, cause) {
		t.Fatal("errors.Is 应能识别底层 Cause")
	}
	if strings.Contains(appErr.Error(), "password=secret") {
		t.Fatalf("Error() 不得泄露底层 Cause: %q", appErr.Error())
	}

	var target *AppError
	if !errors.As(appErr, &target) || target != appErr {
		t.Fatal("errors.As 应能识别 *AppError")
	}
	wrapped := fmt.Errorf("外层包装: %w", appErr)
	if !errors.As(wrapped, &target) || target != appErr {
		t.Fatal("errors.As 应能穿透包装识别 *AppError")
	}
}

func TestNewFallbacks(t *testing.T) {
	t.Parallel()

	got := New(CodeNotFound, 0, "", "", nil)
	if got.HTTPStatus != http.StatusNotFound || got.MessageKey != MessageKeyNotFound {
		t.Fatalf("非法状态码与空文案应回退标准值: %+v", got)
	}
	custom := New(CodeRateLimited, http.StatusTooManyRequests, "custom.key", "自定义限流文案", nil)
	if custom.MessageKey != "custom.key" || custom.DefaultMessage != "自定义限流文案" {
		t.Fatalf("显式文案不应被覆盖: %+v", custom)
	}
}

func TestFromError(t *testing.T) {
	t.Parallel()

	if got := FromError(nil); got != nil {
		t.Fatalf("FromError(nil) = %+v，期望 nil", got)
	}

	existing := NotFound("任务不存在", nil)
	if got := FromError(existing); got != existing {
		t.Fatalf("已存在的 *AppError 应原样返回: %p != %p", got, existing)
	}
	wrappedApp := fmt.Errorf("查询失败: %w", existing)
	if got := FromError(wrappedApp); got != existing {
		t.Fatalf("包装后的 *AppError 应返回内部实体: %+v", got)
	}

	cause := errors.New("postgres://user:super-secret@db/x1ayu_job")
	got := FromError(cause)
	if got.Code != CodeInternal || got.HTTPStatus != http.StatusInternalServerError {
		t.Fatalf("未知错误应映射为 500 内部错误: %+v", got)
	}
	if !errors.Is(got, cause) {
		t.Fatal("FromError 应保留底层 Cause 供诊断")
	}
	if strings.Contains(got.Error(), "super-secret") {
		t.Fatalf("未知错误对外文案不得泄露底层信息: %q", got.Error())
	}
}

func TestHTTPStatus(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
		want int
	}{
		{name: "nil", err: nil, want: http.StatusOK},
		{name: "400", err: InvalidArgument("", nil), want: http.StatusBadRequest},
		{name: "401", err: Unauthorized("", nil), want: http.StatusUnauthorized},
		{name: "403", err: Forbidden("", nil), want: http.StatusForbidden},
		{name: "404", err: NotFound("", nil), want: http.StatusNotFound},
		{name: "409", err: Conflict("", nil), want: http.StatusConflict},
		{name: "429", err: RateLimited("", nil), want: http.StatusTooManyRequests},
		{name: "500", err: Internal("", nil), want: http.StatusInternalServerError},
		{name: "包装错误", err: fmt.Errorf("包装: %w", Conflict("", nil)), want: http.StatusConflict},
		{name: "未知错误", err: errors.New("boom"), want: http.StatusInternalServerError},
		{name: "非法状态码回退", err: New(CodeNotFound, 999, "", "", nil), want: http.StatusNotFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := HTTPStatus(tc.err); got != tc.want {
				t.Fatalf("HTTPStatus() = %d，期望 %d", got, tc.want)
			}
		})
	}
}

func TestWriteHTTP(t *testing.T) {
	t.Parallel()

	cause := errors.New("Authorization: Bearer super-secret-token")
	tests := []struct {
		name       string
		err        error
		wantStatus int
		wantCode   Code
		wantMsg    string
	}{
		{
			name:       "业务错误",
			err:        InvalidArgument("字段 job_key 不能为空", cause),
			wantStatus: http.StatusBadRequest,
			wantCode:   CodeInvalidArgument,
			wantMsg:    "字段 job_key 不能为空",
		},
		{
			name:       "未知内部错误",
			err:        cause,
			wantStatus: http.StatusInternalServerError,
			wantCode:   CodeInternal,
			wantMsg:    "服务内部错误，请稍后重试",
		},
		{
			name:       "nil 错误不写入",
			err:        nil,
			wantStatus: http.StatusOK,
			wantMsg:    "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rec := httptest.NewRecorder()
			if err := WriteHTTP(rec, tc.err); err != nil {
				t.Fatalf("WriteHTTP 返回错误: %v", err)
			}
			if rec.Code != tc.wantStatus {
				t.Fatalf("状态码 = %d，期望 %d", rec.Code, tc.wantStatus)
			}
			if tc.err == nil {
				if rec.Body.Len() != 0 {
					t.Fatalf("nil 错误不应写响应体: %s", rec.Body.String())
				}
				return
			}
			if got := rec.Header().Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
				t.Fatalf("Content-Type = %q", got)
			}
			if strings.Contains(rec.Body.String(), "super-secret-token") {
				t.Fatalf("响应体不得泄露底层敏感信息: %s", rec.Body.String())
			}
			var body ErrorResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatalf("响应体不是合法 JSON: %v", err)
			}
			if body.Code != tc.wantCode || body.Message != tc.wantMsg {
				t.Fatalf("响应体 = %+v，期望 code=%s msg=%q", body, tc.wantCode, tc.wantMsg)
			}
		})
	}
}
