// Package apperr 提供统一的业务错误类型、标准错误码与 HTTP 响应映射能力。
// 对外错误消息只暴露安全文案，严禁携带底层敏感堆栈、密钥或签名等内部细节。
package apperr

import (
	"encoding/json"
	"errors"
	"net/http"
)

// Code 表示稳定的业务错误码，供客户端与多语言文案键关联使用。
type Code string

// 标准业务错误码常量。
const (
	// CodeInvalidArgument 表示请求参数不合法。
	CodeInvalidArgument Code = "INVALID_ARGUMENT"
	// CodeUnauthorized 表示请求未认证或凭据失效。
	CodeUnauthorized Code = "UNAUTHORIZED"
	// CodeForbidden 表示请求已认证但无权执行操作。
	CodeForbidden Code = "FORBIDDEN"
	// CodeNotFound 表示目标资源不存在。
	CodeNotFound Code = "NOT_FOUND"
	// CodeConflict 表示资源当前状态与操作冲突。
	CodeConflict Code = "CONFLICT"
	// CodeRateLimited 表示请求触发限流。
	CodeRateLimited Code = "RATE_LIMITED"
	// CodeInternal 表示服务内部错误。
	CodeInternal Code = "INTERNAL"
)

// 与标准错误码对应的多语言文案键常量，供 internal/i18n 字典联动复用。
const (
	// MessageKeyInvalidArgument 为参数不合法文案键。
	MessageKeyInvalidArgument = "error.invalid_argument"
	// MessageKeyUnauthorized 为未认证文案键。
	MessageKeyUnauthorized = "error.unauthorized"
	// MessageKeyForbidden 为无权限文案键。
	MessageKeyForbidden = "error.forbidden"
	// MessageKeyNotFound 为资源不存在文案键。
	MessageKeyNotFound = "error.not_found"
	// MessageKeyConflict 为状态冲突文案键。
	MessageKeyConflict = "error.conflict"
	// MessageKeyRateLimited 为限流文案键。
	MessageKeyRateLimited = "error.rate_limited"
	// MessageKeyInternal 为内部错误文案键。
	MessageKeyInternal = "error.internal"
)

// AppError 表示携带稳定错误码、HTTP 状态码与多语言文案键的业务错误。
// Cause 仅用于调用方通过 errors.Is/errors.As 诊断，不参与对外文案输出。
type AppError struct {
	Code           Code
	HTTPStatus     int
	MessageKey     string
	DefaultMessage string
	Cause          error
}

// Error 返回面向日志与调用方的安全错误文案，不回显底层 Cause，避免泄露敏感信息。
func (e *AppError) Error() string {
	if e == nil {
		return ""
	}
	if e.DefaultMessage != "" {
		return e.DefaultMessage
	}
	if e.MessageKey != "" {
		return e.MessageKey
	}
	return string(e.Code)
}

// Unwrap 返回底层 Cause，使 errors.Is 与 errors.As 可穿透诊断。
func (e *AppError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// New 按显式参数构造业务错误；若消息键或默认文案为空则回退到该错误码的标准值。
func New(code Code, status int, messageKey, defaultMessage string, cause error) *AppError {
	if messageKey == "" {
		messageKey = messageKeyForCode(code)
	}
	if defaultMessage == "" {
		defaultMessage = defaultMessageForCode(code)
	}
	if status < http.StatusBadRequest || status > http.StatusInternalServerError {
		status = standardStatusForCode(code)
	}
	return &AppError{
		Code:           code,
		HTTPStatus:     status,
		MessageKey:     messageKey,
		DefaultMessage: defaultMessage,
		Cause:          cause,
	}
}

// InvalidArgument 构造 400 参数不合法错误；message 应为可对外展示的安全文案。
func InvalidArgument(message string, cause error) *AppError {
	return New(CodeInvalidArgument, http.StatusBadRequest, MessageKeyInvalidArgument, message, cause)
}

// Unauthorized 构造 401 未认证错误。
func Unauthorized(message string, cause error) *AppError {
	return New(CodeUnauthorized, http.StatusUnauthorized, MessageKeyUnauthorized, message, cause)
}

// Forbidden 构造 403 无权限错误。
func Forbidden(message string, cause error) *AppError {
	return New(CodeForbidden, http.StatusForbidden, MessageKeyForbidden, message, cause)
}

// NotFound 构造 404 资源不存在错误。
func NotFound(message string, cause error) *AppError {
	return New(CodeNotFound, http.StatusNotFound, MessageKeyNotFound, message, cause)
}

// Conflict 构造 409 状态冲突错误。
func Conflict(message string, cause error) *AppError {
	return New(CodeConflict, http.StatusConflict, MessageKeyConflict, message, cause)
}

// RateLimited 构造 429 限流错误。
func RateLimited(message string, cause error) *AppError {
	return New(CodeRateLimited, http.StatusTooManyRequests, MessageKeyRateLimited, message, cause)
}

// Internal 构造 500 内部错误；面向外部的默认文案不包含任何底层错误细节。
func Internal(message string, cause error) *AppError {
	return New(CodeInternal, http.StatusInternalServerError, MessageKeyInternal, message, cause)
}

// FromError 将任意错误归一化为 *AppError。
// nil 返回 nil；已存在的 *AppError 原样返回；未知错误统一映射为不泄露内部细节的 500 错误。
func FromError(err error) *AppError {
	if err == nil {
		return nil
	}
	var appErr *AppError
	if errors.As(err, &appErr) && appErr != nil {
		return appErr
	}
	return Internal("", err)
}

// HTTPStatus 返回错误对应的 HTTP 状态码；nil 错误返回 200。
func HTTPStatus(err error) int {
	if err == nil {
		return http.StatusOK
	}
	appErr := FromError(err)
	if appErr.HTTPStatus >= http.StatusBadRequest && appErr.HTTPStatus <= http.StatusInternalServerError {
		return appErr.HTTPStatus
	}
	return standardStatusForCode(appErr.Code)
}

// ErrorResponse 为对外错误响应的 JSON 结构，仅包含稳定错误码与安全文案。
type ErrorResponse struct {
	Code    Code   `json:"code"`
	Message string `json:"message"`
}

// WriteHTTP 将错误映射为统一的 JSON HTTP 响应；err 为 nil 时不写入任何内容。
// 响应体不包含 Cause、堆栈或内部实现细节。
func WriteHTTP(w http.ResponseWriter, err error) error {
	if err == nil || w == nil {
		return nil
	}
	appErr := FromError(err)
	response := ErrorResponse{
		Code:    appErr.Code,
		Message: appWriteMessage(appErr),
	}

	raw, marshalErr := json.Marshal(response)
	if marshalErr != nil {
		return marshalErr
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(HTTPStatus(appErr))
	_, writeErr := w.Write(raw)
	return writeErr
}

func appWriteMessage(e *AppError) string {
	if e == nil {
		return defaultMessageForCode(CodeInternal)
	}
	if e.DefaultMessage != "" {
		return e.DefaultMessage
	}
	if msg := defaultMessageForCode(e.Code); msg != "" {
		return msg
	}
	return defaultMessageForCode(CodeInternal)
}

func standardStatusForCode(code Code) int {
	switch code {
	case CodeInvalidArgument:
		return http.StatusBadRequest
	case CodeUnauthorized:
		return http.StatusUnauthorized
	case CodeForbidden:
		return http.StatusForbidden
	case CodeNotFound:
		return http.StatusNotFound
	case CodeConflict:
		return http.StatusConflict
	case CodeRateLimited:
		return http.StatusTooManyRequests
	default:
		return http.StatusInternalServerError
	}
}

func messageKeyForCode(code Code) string {
	switch code {
	case CodeInvalidArgument:
		return MessageKeyInvalidArgument
	case CodeUnauthorized:
		return MessageKeyUnauthorized
	case CodeForbidden:
		return MessageKeyForbidden
	case CodeNotFound:
		return MessageKeyNotFound
	case CodeConflict:
		return MessageKeyConflict
	case CodeRateLimited:
		return MessageKeyRateLimited
	default:
		return MessageKeyInternal
	}
}

func defaultMessageForCode(code Code) string {
	switch code {
	case CodeInvalidArgument:
		return "请求参数不合法"
	case CodeUnauthorized:
		return "未认证或登录已失效"
	case CodeForbidden:
		return "无权执行该操作"
	case CodeNotFound:
		return "请求的资源不存在"
	case CodeConflict:
		return "资源状态冲突"
	case CodeRateLimited:
		return "请求过于频繁，请稍后重试"
	default:
		return "服务内部错误，请稍后重试"
	}
}
