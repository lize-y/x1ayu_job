package contract

// HTTPStatusClass 表示下游 HTTP 状态码对应的调度重试语义分类。
type HTTPStatusClass string

// HTTP 状态码语义分类枚举。
const (
	// StatusSyncSuccess 表示 200 同步执行成功，任务终结为 SUCCEEDED。
	StatusSyncSuccess HTTPStatusClass = "SYNC_SUCCESS"
	// StatusAsyncAccepted 表示 202 异步受理成功，等待业务回调。
	StatusAsyncAccepted HTTPStatusClass = "ASYNC_ACCEPTED"
	// StatusRateLimited 表示 429 下游限流，可重试并优先遵循 Retry-After。
	StatusRateLimited HTTPStatusClass = "RATE_LIMITED"
	// StatusClientError 表示其他 4xx 客户端或契约错误，不可重试直接进 DEAD。
	StatusClientError HTTPStatusClass = "CLIENT_ERROR"
	// StatusServerError 表示 5xx 下游服务端异常，可重试。
	StatusServerError HTTPStatusClass = "SERVER_ERROR"
	// StatusUnexpected 表示契约未定义的其余状态码，按不可重试的契约异常处理。
	StatusUnexpected HTTPStatusClass = "UNEXPECTED"
)

// ClassifyHTTPStatus 将 HTTP 状态码映射为调度状态机使用的重试语义分类。
func ClassifyHTTPStatus(code int) HTTPStatusClass {
	switch {
	case code == 200:
		return StatusSyncSuccess
	case code == 202:
		return StatusAsyncAccepted
	case code == 429:
		return StatusRateLimited
	case code >= 400 && code < 500:
		return StatusClientError
	case code >= 500 && code < 600:
		return StatusServerError
	default:
		return StatusUnexpected
	}
}
