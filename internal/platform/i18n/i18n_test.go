package i18n

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lize-y/x1ayu_job/internal/platform/apperr"
)

func TestNormalizeLocale(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		raw  string
		want string
	}{
		{name: "空值回退默认", raw: "", want: LocaleZhCN},
		{name: "zh 归一化", raw: "zh", want: LocaleZhCN},
		{name: "zh-CN 归一化", raw: "zh-CN", want: LocaleZhCN},
		{name: "zh_CN 归一化", raw: "zh_CN", want: LocaleZhCN},
		{name: "zh-Hans 归一化", raw: "zh-Hans", want: LocaleZhCN},
		{name: "en 归一化", raw: "en", want: LocaleEnUS},
		{name: "en-US 归一化", raw: "en-US", want: LocaleEnUS},
		{name: "en-GB 回退英文", raw: "en-GB", want: LocaleEnUS},
		{name: "不支持语言回退默认", raw: "fr-FR", want: LocaleZhCN},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := NormalizeLocale(tc.raw); got != tc.want {
				t.Fatalf("NormalizeLocale(%q) = %q，期望 %q", tc.raw, got, tc.want)
			}
		})
	}
}

func TestT(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		locale string
		key    string
		args   []any
		want   string
	}{
		{name: "中文默认文案", locale: LocaleZhCN, key: apperr.MessageKeyInvalidArgument, want: "请求参数不合法"},
		{name: "英文错误文案", locale: LocaleEnUS, key: apperr.MessageKeyNotFound, want: "The requested resource was not found"},
		{name: "管理台通用文案", locale: LocaleEnUS, key: "common.save", want: "Save"},
		{name: "未知语言回退中文", locale: "fr-FR", key: "common.login", want: "登录"},
		{name: "缺少文案回退键名", locale: LocaleEnUS, key: "missing.key", want: "missing.key"},
		{name: "占位参数格式化", locale: LocaleZhCN, key: "custom.greeting", want: "custom.greeting"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := T(tc.locale, tc.key, tc.args...); got != tc.want {
				t.Fatalf("T(%q, %q) = %q，期望 %q", tc.locale, tc.key, got, tc.want)
			}
		})
	}
}

func TestTTemplateArguments(t *testing.T) {
	t.Parallel()

	if got := T(LocaleZhCN, "missing %s %d", "run_id", 2); got != "missing run_id 2" {
		t.Fatalf("带参数翻译结果 = %q", got)
	}
	if got := T(LocaleZhCN, apperr.MessageKeyNotFound); strings.Contains(got, "%") {
		t.Fatalf("无参数文案不应残留占位符: %q", got)
	}
}

func TestErrorMessage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		locale string
		err    *apperr.AppError
		want   string
	}{
		{
			name:   "中文限流错误",
			locale: LocaleZhCN,
			err:    apperr.RateLimited("", nil),
			want:   "请求过于频繁，请稍后重试",
		},
		{
			name:   "英文内部错误",
			locale: LocaleEnUS,
			err:    apperr.Internal("", nil),
			want:   "Internal server error, please try again later",
		},
		{
			name:   "nil 回退内部错误",
			locale: LocaleEnUS,
			err:    nil,
			want:   "Internal server error, please try again later",
		},
		{
			name:   "未知文案键回退错误默认文案",
			locale: "fr-FR",
			err:    apperr.New(apperr.CodeInvalidArgument, http.StatusBadRequest, "custom.unknown", "自定义安全文案", nil),
			want:   "自定义安全文案",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := ErrorMessage(tc.locale, tc.err); got != tc.want {
				t.Fatalf("ErrorMessage(%q) = %q，期望 %q", tc.locale, got, tc.want)
			}
		})
	}
}

func TestParseLocalePriority(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		target     string
		cookie     string
		acceptLang string
		want       string
	}{
		{
			name:       "查询参数最高优先级",
			target:     "/jobs?lang=en-US",
			cookie:     LocaleZhCN,
			acceptLang: "zh-CN,zh;q=0.9",
			want:       LocaleEnUS,
		},
		{
			name:       "查询参数非法时回退 Cookie",
			target:     "/jobs?lang=fr-FR",
			cookie:     LocaleEnUS,
			acceptLang: "zh-CN",
			want:       LocaleEnUS,
		},
		{
			name:       "Cookie 优先于 Accept-Language",
			target:     "/jobs",
			cookie:     LocaleEnUS,
			acceptLang: "zh-CN,zh;q=0.9",
			want:       LocaleEnUS,
		},
		{
			name:       "Cookie 非法时回退 Accept-Language",
			target:     "/jobs",
			cookie:     "fr-FR",
			acceptLang: "en-US,en;q=0.9",
			want:       LocaleEnUS,
		},
		{
			name:       "Accept-Language 按权重选择",
			target:     "/jobs",
			acceptLang: "zh-CN;q=0.2, en-US;q=0.8",
			want:       LocaleEnUS,
		},
		{
			name:       "Accept-Language 忽略零权重",
			target:     "/jobs",
			acceptLang: "en-US;q=0, zh-CN;q=0.5",
			want:       LocaleZhCN,
		},
		{
			name:   "全部缺失回退默认中文",
			target: "/jobs",
			want:   LocaleZhCN,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, tc.target, http.NoBody)
			if tc.cookie != "" {
				req.AddCookie(&http.Cookie{Name: CookieLocaleName, Value: tc.cookie})
			}
			if tc.acceptLang != "" {
				req.Header.Set("Accept-Language", tc.acceptLang)
			}
			if got := ParseLocale(req); got != tc.want {
				t.Fatalf("ParseLocale() = %q，期望 %q", got, tc.want)
			}
		})
	}
}

func TestParseLocaleNilRequest(t *testing.T) {
	t.Parallel()
	if got := ParseLocale(nil); got != DefaultLocale {
		t.Fatalf("ParseLocale(nil) = %q，期望 %q", got, DefaultLocale)
	}
}

func TestMiddlewareAndContext(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		target string
		want   string
	}{
		{name: "英文请求", target: "/jobs?lang=en-US", want: LocaleEnUS},
		{name: "默认中文请求", target: "/jobs", want: LocaleZhCN},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var got string
			next := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				got = LocaleFromContext(r.Context())
				if msg := T(got, apperr.MessageKeyForbidden); msg == "" {
					t.Error("翻译结果不能为空")
				}
			})
			req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, tc.target, http.NoBody)
			rec := httptest.NewRecorder()
			Middleware(next).ServeHTTP(rec, req)
			if got != tc.want {
				t.Fatalf("LocaleFromContext() = %q，期望 %q", got, tc.want)
			}
		})
	}
}

func TestLocaleFromContextFallback(t *testing.T) {
	t.Parallel()

	var nilCtx context.Context
	if got := LocaleFromContext(nilCtx); got != DefaultLocale {
		t.Fatalf("nil context 应返回默认语言，实际 %q", got)
	}
	if got := LocaleFromContext(context.Background()); got != DefaultLocale {
		t.Fatalf("空 context 应返回默认语言，实际 %q", got)
	}
	if got := LocaleFromContext(WithLocale(context.Background(), "fr-FR")); got != DefaultLocale {
		t.Fatalf("非法语言应归一化为默认语言，实际 %q", got)
	}
	if got := LocaleFromContext(WithLocale(context.Background(), LocaleEnUS)); got != LocaleEnUS {
		t.Fatalf("WithLocale 应写入 en-US，实际 %q", got)
	}
}
