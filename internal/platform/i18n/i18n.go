// Package i18n 提供零第三方依赖的多语言文案解析与 HTTP 语言中间件。
package i18n

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/lize-y/x1ayu_job/internal/platform/apperr"
)

// 支持的语言标识常量。
const (
	// LocaleZhCN 为简体中文语言标识，也是默认语言。
	LocaleZhCN = "zh-CN"
	// LocaleEnUS 为美式英语语言标识。
	LocaleEnUS = "en-US"
	// DefaultLocale 为系统默认语言。
	DefaultLocale = LocaleZhCN
)

// 语言解析来源常量。
const (
	// QueryLangParam 为 URL 查询参数中的语言参数名。
	QueryLangParam = "lang"
	// CookieLocaleName 为记住用户语言偏好的 Cookie 名。
	CookieLocaleName = "x1ayu_lang"
)

// 通用多语言文案键常量，供业务代码安全引用，避免手写魔法字符串。
const (
	KeyCommonAppName      = "common.app_name"
	KeyCommonLogin        = "common.login"
	KeyCommonLogout       = "common.logout"
	KeyCommonSave         = "common.save"
	KeyCommonCancel       = "common.cancel"
	KeyCommonConfirm      = "common.confirm"
	KeyCommonDelete       = "common.delete"
	KeyCommonEdit         = "common.edit"
	KeyCommonCreate       = "common.create"
	KeyCommonSearch       = "common.search"
	KeyCommonReset        = "common.reset"
	KeyCommonRefresh      = "common.refresh"
	KeyCommonBack         = "common.back"
	KeyCommonSubmit       = "common.submit"
	KeyCommonLoading      = "common.loading"
	KeyCommonSuccess      = "common.success"
	KeyCommonFailed       = "common.failed"
	KeyCommonEmpty        = "common.empty"
	KeyCommonUnauthorized = "common.unauthorized"
)

type localeContextKey struct{}

var catalogs = map[string]map[string]string{
	LocaleZhCN: {
		KeyCommonAppName:                 "任务调度管理台",
		KeyCommonLogin:                   "登录",
		KeyCommonLogout:                  "退出登录",
		KeyCommonSave:                    "保存",
		KeyCommonCancel:                  "取消",
		KeyCommonConfirm:                 "确认",
		KeyCommonDelete:                  "删除",
		KeyCommonEdit:                    "编辑",
		KeyCommonCreate:                  "新建",
		KeyCommonSearch:                  "搜索",
		KeyCommonReset:                   "重置",
		KeyCommonRefresh:                 "刷新",
		KeyCommonBack:                    "返回",
		KeyCommonSubmit:                  "提交",
		KeyCommonLoading:                 "加载中...",
		KeyCommonSuccess:                 "操作成功",
		KeyCommonFailed:                  "操作失败",
		KeyCommonEmpty:                   "暂无数据",
		KeyCommonUnauthorized:            "请先登录",
		apperr.MessageKeyInvalidArgument: "请求参数不合法",
		apperr.MessageKeyUnauthorized:    "未认证或登录已失效",
		apperr.MessageKeyForbidden:       "无权执行该操作",
		apperr.MessageKeyNotFound:        "请求的资源不存在",
		apperr.MessageKeyConflict:        "资源状态冲突",
		apperr.MessageKeyRateLimited:     "请求过于频繁，请稍后重试",
		apperr.MessageKeyInternal:        "服务内部错误，请稍后重试",
	},
	LocaleEnUS: {
		KeyCommonAppName:                 "Job Scheduling Console",
		KeyCommonLogin:                   "Sign in",
		KeyCommonLogout:                  "Sign out",
		KeyCommonSave:                    "Save",
		KeyCommonCancel:                  "Cancel",
		KeyCommonConfirm:                 "Confirm",
		KeyCommonDelete:                  "Delete",
		KeyCommonEdit:                    "Edit",
		KeyCommonCreate:                  "Create",
		KeyCommonSearch:                  "Search",
		KeyCommonReset:                   "Reset",
		KeyCommonRefresh:                 "Refresh",
		KeyCommonBack:                    "Back",
		KeyCommonSubmit:                  "Submit",
		KeyCommonLoading:                 "Loading...",
		KeyCommonSuccess:                 "Success",
		KeyCommonFailed:                  "Operation failed",
		KeyCommonEmpty:                   "No data",
		KeyCommonUnauthorized:            "Please sign in first",
		apperr.MessageKeyInvalidArgument: "Invalid request parameters",
		apperr.MessageKeyUnauthorized:    "Unauthenticated or session expired",
		apperr.MessageKeyForbidden:       "You do not have permission to perform this action",
		apperr.MessageKeyNotFound:        "The requested resource was not found",
		apperr.MessageKeyConflict:        "Resource state conflict",
		apperr.MessageKeyRateLimited:     "Too many requests, please try again later",
		apperr.MessageKeyInternal:        "Internal server error, please try again later",
	},
}

// NormalizeLocale 将任意语言标识归一化为受支持的语言，无法识别时返回默认语言。
func NormalizeLocale(raw string) string {
	candidate := strings.TrimSpace(strings.ReplaceAll(raw, "_", "-"))
	if candidate == "" {
		return DefaultLocale
	}
	lower := strings.ToLower(candidate)
	switch {
	case lower == "zh" || lower == "zh-cn" || lower == "zh-hans" || strings.HasPrefix(lower, "zh-hans-"):
		return LocaleZhCN
	case lower == "en" || lower == "en-us" || strings.HasPrefix(lower, "en-"):
		return LocaleEnUS
	default:
		return DefaultLocale
	}
}

// T 按语言标识与文案键执行翻译；支持 fmt.Sprintf 风格占位参数。
// 未知语言回退到默认语言，缺少文案时先回退默认语言字典，仍缺失则返回文案键本身。
func T(locale, key string, args ...any) string {
	resolved := NormalizeLocale(locale)
	message := lookup(resolved, key)
	if message == "" {
		message = lookup(DefaultLocale, key)
	}
	if message == "" {
		message = key
	}
	if len(args) == 0 {
		return message
	}
	return fmt.Sprintf(message, args...)
}

// ErrorMessage 根据业务错误的 MessageKey 返回当前语言下的安全文案。
// 若字典缺少该键，则回退到 AppError.DefaultMessage，绝不输出底层 Cause。
func ErrorMessage(locale string, appErr *apperr.AppError) string {
	if appErr == nil {
		return T(locale, apperr.MessageKeyInternal)
	}
	if appErr.MessageKey != "" {
		if msg := lookupTranslation(locale, appErr.MessageKey); msg != "" {
			return msg
		}
	}
	if appErr.DefaultMessage != "" {
		return appErr.DefaultMessage
	}
	return T(locale, apperr.MessageKeyInternal)
}

// ParseLocale 按优先级解析请求语言：
// ?lang= 查询参数 > x1ayu_lang Cookie > Accept-Language 请求头 > 默认 zh-CN。
// 高优先级来源出现但不受支持时继续尝试下一来源。
func ParseLocale(r *http.Request) string {
	if r == nil {
		return DefaultLocale
	}
	if raw := strings.TrimSpace(r.URL.Query().Get(QueryLangParam)); raw != "" {
		if locale, ok := matchSupported(raw); ok {
			return locale
		}
	}
	if cookie, err := r.Cookie(CookieLocaleName); err == nil {
		if locale, ok := matchSupported(cookie.Value); ok {
			return locale
		}
	}
	if locale, ok := parseAcceptLanguage(r.Header.Get("Accept-Language")); ok {
		return locale
	}
	return DefaultLocale
}

// Middleware 解析请求语言并将语言标识注入 context 供下游处理器使用。
func Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		locale := ParseLocale(r)
		next.ServeHTTP(w, r.WithContext(WithLocale(r.Context(), locale)))
	})
}

// WithLocale 将语言标识写入 context，非法值会被归一化为默认语言。
func WithLocale(ctx context.Context, locale string) context.Context {
	return context.WithValue(ctx, localeContextKey{}, NormalizeLocale(locale))
}

// LocaleFromContext 从 context 中读取语言标识，不存在时返回默认语言。
func LocaleFromContext(ctx context.Context) string {
	if ctx == nil {
		return DefaultLocale
	}
	locale, ok := ctx.Value(localeContextKey{}).(string)
	if !ok || locale == "" {
		return DefaultLocale
	}
	return NormalizeLocale(locale)
}

func lookup(locale, key string) string {
	catalog, ok := catalogs[locale]
	if !ok {
		return ""
	}
	return catalog[key]
}

func lookupTranslation(locale, key string) string {
	resolved := NormalizeLocale(locale)
	if msg := lookup(resolved, key); msg != "" {
		return msg
	}
	return lookup(DefaultLocale, key)
}

func matchSupported(raw string) (string, bool) {
	lower := strings.ToLower(strings.TrimSpace(strings.ReplaceAll(raw, "_", "-")))
	switch {
	case lower == "zh" || lower == "zh-cn" || lower == "zh-hans" || strings.HasPrefix(lower, "zh-hans-"):
		return LocaleZhCN, true
	case lower == "en" || lower == "en-us" || strings.HasPrefix(lower, "en-"):
		return LocaleEnUS, true
	default:
		return "", false
	}
}

type acceptLanguageEntry struct {
	locale string
	weight float64
	order  int
}

func parseAcceptLanguage(header string) (string, bool) {
	if strings.TrimSpace(header) == "" {
		return "", false
	}
	entries := make([]acceptLanguageEntry, 0, 4)
	for i, part := range strings.Split(header, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		segments := strings.Split(part, ";")
		locale, ok := matchSupported(segments[0])
		if !ok {
			continue
		}
		weight := 1.0
		for _, segment := range segments[1:] {
			segment = strings.TrimSpace(segment)
			if !strings.HasPrefix(strings.ToLower(segment), "q=") {
				continue
			}
			q, err := strconv.ParseFloat(strings.TrimSpace(segment[2:]), 64)
			if err != nil || q < 0 || q > 1 {
				weight = 0
				break
			}
			weight = q
		}
		if weight <= 0 {
			continue
		}
		entries = append(entries, acceptLanguageEntry{locale: locale, weight: weight, order: i})
	}
	if len(entries) == 0 {
		return "", false
	}
	sort.SliceStable(entries, func(i, j int) bool {
		if entries[i].weight == entries[j].weight {
			return entries[i].order < entries[j].order
		}
		return entries[i].weight > entries[j].weight
	})
	return entries[0].locale, true
}
