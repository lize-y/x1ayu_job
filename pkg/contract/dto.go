package contract

import (
	"encoding/json"
	"time"
)

// HTTP 请求头常量，与 docs/contract.md 保持严格一致。
const (
	// HeaderProjectID 表示接入项目唯一标识。
	HeaderProjectID = "X-Project-ID"
	// HeaderKeyID 表示本次 HMAC 签名使用的密钥版本号。
	HeaderKeyID = "X-Key-ID"
	// HeaderTimestamp 表示请求发出的 Unix 秒时间戳。
	HeaderTimestamp = "X-Timestamp"
	// HeaderNonce 表示单次请求的随机防重放串。
	HeaderNonce = "X-Nonce"
	// HeaderSignature 表示 v1=<hex(HMAC-SHA256)> 格式的签名。
	HeaderSignature = "X-Signature"
	// HeaderRunID 表示本次执行实例的全局唯一 ID。
	HeaderRunID = "X-Run-ID"
	// HeaderAttempt 表示当前投递尝试序号，从 1 开始递增。
	HeaderAttempt = "X-Attempt"
	// HeaderIdempotencyKey 表示业务幂等键。
	HeaderIdempotencyKey = "X-Idempotency-Key"
	// HeaderTraceID 表示全链路追踪 ID。
	HeaderTraceID = "X-Trace-ID"
	// HeaderReplay 表示是否为死信重放请求。
	HeaderReplay = "X-Replay"
	// HeaderCallbackURL 表示异步任务完成后的回调入口地址。
	HeaderCallbackURL = "X-Callback-URL"
	// HeaderCallbackToken 表示与 run_id 和 attempt 绑定的回调鉴权令牌。
	HeaderCallbackToken = "X-Callback-Token"
	// HeaderRetryAfter 表示下游限流时建议的重试等待时间。
	HeaderRetryAfter = "Retry-After"
)

// 契约通用常量。
const (
	// ContentTypeJSON 为契约规定的 JSON 内容类型。
	ContentTypeJSON = "application/json; charset=utf-8"
	// HeaderContentType 为 HTTP Content-Type 请求头名称。
	HeaderContentType = "Content-Type"
	// SignatureVersion 为当前 HMAC 签名版本标识。
	SignatureVersion = "v1"
	// SignaturePrefix 为签名头值前缀。
	SignaturePrefix = SignatureVersion + "="
	// DefaultTimestampSkew 为允许的请求时间戳最大偏移窗口。
	DefaultTimestampSkew = 300 * time.Second
	// DefaultNonceTTL 为建议的 Nonce 去重保留时长。
	DefaultNonceTTL = 600 * time.Second
)

// 触发响应与回调枚举常量。
const (
	// CallbackStatusSucceeded 表示业务异步执行成功。
	CallbackStatusSucceeded = "SUCCEEDED"
	// CallbackStatusFailed 表示业务异步执行失败。
	CallbackStatusFailed = "FAILED"
	// ResponseCodeOK 表示成功响应的标准业务码。
	ResponseCodeOK = "OK"
)

// 调度中心标准错误码常量，与 docs/contract.md 第六节对齐。
const (
	// ErrorCodeInvalidArgument 表示请求参数缺失、格式错误或非法状态枚举。
	ErrorCodeInvalidArgument = "INVALID_ARGUMENT"
	// ErrorCodeUnauthorized 表示签名无效、时间戳超窗或回调令牌失效。
	ErrorCodeUnauthorized = "UNAUTHORIZED"
	// ErrorCodeForbidden 表示权限不足或项目归属不匹配。
	ErrorCodeForbidden = "FORBIDDEN"
	// ErrorCodeNotFound 表示接入点、任务定义或执行记录不存在。
	ErrorCodeNotFound = "NOT_FOUND"
	// ErrorCodeConflict 表示幂等键冲突或非法状态机流转。
	ErrorCodeConflict = "CONFLICT"
	// ErrorCodeRateLimited 表示触发或重放频次超限。
	ErrorCodeRateLimited = "RATE_LIMITED"
	// ErrorCodeInternalError 表示调度中心内部错误。
	ErrorCodeInternalError = "INTERNAL_ERROR"
)

// TriggerRequest 表示调度中心向下游业务网关发起的触发请求体。
type TriggerRequest struct {
	RunID          string          `json:"run_id"`
	ProjectID      string          `json:"project_id"`
	JobKey         string          `json:"job_key"`
	Attempt        int             `json:"attempt"`
	IdempotencyKey string          `json:"idempotency_key"`
	ScheduledAt    time.Time       `json:"scheduled_at"`
	Replay         bool            `json:"replay"`
	Payload        json.RawMessage `json:"payload"`
}

// TriggerResponse 表示业务网关对触发请求的标准响应体。
type TriggerResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

// CallbackRequest 表示业务网关向调度中心回报异步执行结果的请求体。
type CallbackRequest struct {
	RunID      string    `json:"run_id"`
	Attempt    int       `json:"attempt"`
	Status     string    `json:"status"`
	Code       string    `json:"code,omitempty"`
	Message    string    `json:"message,omitempty"`
	FinishedAt time.Time `json:"finished_at"`
	// Retryable 仅用于 FAILED 场景，nil 表示按契约默认值 true 处理。
	Retryable *bool `json:"retryable,omitempty"`
}

// HeartbeatRequest 表示异步任务执行期间向调度中心发起心跳续租的请求体。
type HeartbeatRequest struct {
	RunID           string `json:"run_id"`
	ProjectID       string `json:"project_id"`
	JobKey          string `json:"job_key,omitempty"`
	Attempt         int    `json:"attempt"`
	ExtendSeconds   int    `json:"extend_seconds,omitempty"`
	ProgressMessage string `json:"progress_message,omitempty"`
	// TraceID 仅用于客户端在 X-Trace-ID 请求头透传原链路 TraceID，不参与 JSON 请求体序列化。
	TraceID string `json:"-"`
}

// HeartbeatResponse 表示调度中心对心跳续租请求的标准响应体。
type HeartbeatResponse struct {
	Code       string    `json:"code"`
	Message    string    `json:"message"`
	LeaseUntil time.Time `json:"lease_until"`
	// Result 表示续租处理结果（extended / ignored_stale），便于调用方区分。
	Result string `json:"result,omitempty"`
	// RunStatus 表示执行记录当前状态，仅在幂等忽略场景返回。
	RunStatus string `json:"run_status,omitempty"`
	// Attempt 表示心跳请求声明的尝试序号。
	Attempt int `json:"attempt,omitempty"`
	// CurrentAttempt 表示执行记录当前尝试序号，仅在旧 attempt 被忽略时返回。
	CurrentAttempt int `json:"current_attempt,omitempty"`
}

// ErrorResponse 表示调度中心与 SDK 的标准错误响应体。
type ErrorResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}
