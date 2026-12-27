// Package httpcallback 承载外部业务网关的异步回调与心跳续租入口。
//
// 该包与管理台 httpadmin 共享同一 HTTP 端口，但独立路由且不经过管理台 Session 与 CSRF 中间件：
// 仅通过 X-Project-ID + X-Callback-Token（由领域层校验令牌哈希与项目归属）完成鉴权。
package httpcallback

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"

	"github.com/lize-y/x1ayu_job/internal/domain/scheduler"
	"github.com/lize-y/x1ayu_job/internal/platform/observability"
	"github.com/lize-y/x1ayu_job/pkg/contract"
)

const maxCallbackBodyBytes = 64 * 1024

// CallbackAPI 为回调处理器依赖的最小调度领域接口。
type CallbackAPI interface {
	ApplyCallback(ctx context.Context, p scheduler.CallbackParams) (scheduler.CallbackResult, error)
	ExtendAcceptedLease(ctx context.Context, p scheduler.ExtendLeaseParams) (scheduler.ExtendLeaseResult, error)
}

// Handler 处理异步回调与心跳续租请求。
type Handler struct {
	scheduler CallbackAPI
}

// NewHandler 创建回调处理器，scheduler 为必填的领域实现。
func NewHandler(schedulerAPI CallbackAPI) *Handler {
	return &Handler{scheduler: schedulerAPI}
}

// Routes 注册异步回调与心跳续租路由。
func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/callbacks/runs/{run_id}", h.handleRunCallback)
	mux.HandleFunc("POST /api/v1/callbacks/runs/{run_id}/heartbeat", h.handleRunHeartbeat)
	return mux
}

// handleRunCallback 处理业务网关异步执行结果回调。
//
// 该入口只校验 X-Project-ID + X-Callback-Token 归属与令牌，不依赖管理台 Session/CSRF；
// 读取 X-Trace-ID 并写入请求 context（供领域层与日志使用）以及响应头回写；
// 日志仅记录关联字段与结果枚举，严禁输出 Callback Token 原文。
func (h *Handler) handleRunCallback(w http.ResponseWriter, r *http.Request) {
	runID := strings.TrimSpace(r.PathValue("run_id"))
	traceID := observability.TraceIDFromContext(r.Context())
	if traceID == "" {
		traceID = strings.TrimSpace(r.Header.Get(contract.HeaderTraceID))
	}
	if traceID != "" {
		w.Header().Set(contract.HeaderTraceID, traceID)
		r = r.WithContext(observability.WithTraceID(r.Context(), traceID))
	}
	projectID := strings.TrimSpace(r.Header.Get(contract.HeaderProjectID))
	callbackToken := strings.TrimSpace(r.Header.Get(contract.HeaderCallbackToken))

	if runID == "" {
		writeJSONError(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, "缺少 run_id")
		return
	}
	if projectID == "" {
		writeJSONError(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, "缺少 X-Project-ID 请求头")
		return
	}
	if callbackToken == "" {
		logCallbackRejected(r, traceID, projectID, runID, 0, "missing_callback_token")
		writeJSONError(w, http.StatusUnauthorized, contract.ErrorCodeUnauthorized, "回调令牌无效")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxCallbackBodyBytes)
	var req contract.CallbackRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		logCallbackRejected(r, traceID, projectID, runID, 0, "invalid_json")
		writeJSONError(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, "回调请求体不是合法 JSON")
		return
	}
	req.RunID = strings.TrimSpace(req.RunID)
	if req.RunID == "" || req.RunID != runID {
		logCallbackRejected(r, traceID, projectID, runID, req.Attempt, "run_id_mismatch")
		writeJSONError(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, "run_id 与路径不一致")
		return
	}
	if req.Attempt <= 0 {
		logCallbackRejected(r, traceID, projectID, runID, req.Attempt, "invalid_attempt")
		writeJSONError(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, "attempt 必须为正整数")
		return
	}
	if req.Status != contract.CallbackStatusSucceeded && req.Status != contract.CallbackStatusFailed {
		logCallbackRejected(r, traceID, projectID, runID, req.Attempt, "invalid_status")
		writeJSONError(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, "status 仅允许 SUCCEEDED 或 FAILED")
		return
	}
	if h.scheduler == nil {
		logCallbackRejected(r, traceID, projectID, runID, req.Attempt, "scheduler_unavailable")
		writeJSONError(w, http.StatusInternalServerError, contract.ErrorCodeInternalError, "回调处理失败")
		return
	}

	result, err := h.scheduler.ApplyCallback(r.Context(), scheduler.CallbackParams{
		RunID:         runID,
		ProjectID:     projectID,
		CallbackToken: callbackToken,
		Attempt:       req.Attempt,
		Status:        req.Status,
		Code:          req.Code,
		Message:       req.Message,
		Retryable:     req.Retryable,
		FinishedAt:    req.FinishedAt,
		Backoff:       scheduler.DefaultBackoffPolicy(),
	})
	if err != nil {
		status, code, message := callbackErrorResponse(err)
		slog.WarnContext(r.Context(), "异步回调处理失败",
			slog.String("trace_id", traceID),
			slog.String("project_id", projectID),
			slog.String("job_key", ""),
			slog.String("run_id", runID),
			slog.Int("attempt", req.Attempt),
			slog.String("error_code", code),
			slog.String("error", err.Error()),
		)
		writeJSONError(w, status, code, message)
		return
	}

	logTraceID := traceID
	if logTraceID == "" {
		logTraceID = result.TraceID
	}
	logProjectID := result.ProjectID
	if logProjectID == "" {
		logProjectID = projectID
	}
	attrs := []any{
		slog.String("trace_id", logTraceID),
		slog.String("project_id", logProjectID),
		slog.String("job_key", result.JobKey),
		slog.String("run_id", runID),
		slog.Int("attempt", req.Attempt),
		slog.String("callback_status", req.Status),
		slog.String("result", result.Outcome),
		slog.String("run_status", result.RunStatus),
	}
	data := map[string]any{
		"result":  result.Outcome,
		"run_id":  runID,
		"status":  result.RunStatus,
		"attempt": req.Attempt,
	}

	switch result.Outcome {
	case scheduler.CallbackResultIgnoredStale:
		attrs = append(attrs, slog.Int("current_attempt", result.CurrentAttempt))
		slog.WarnContext(r.Context(), "忽略过期 attempt 的异步回调", attrs...)
		data["current_attempt"] = result.CurrentAttempt
		writeJSON(w, http.StatusOK, map[string]any{
			"code":    contract.ResponseCodeOK,
			"message": scheduler.CallbackResultIgnoredStale,
			"data":    data,
		})
	case scheduler.CallbackResultAlreadyFinalized:
		slog.InfoContext(r.Context(), "重复回调命中已终态执行记录", attrs...)
		writeJSON(w, http.StatusOK, map[string]any{
			"code":    contract.ResponseCodeOK,
			"message": scheduler.CallbackResultAlreadyFinalized,
			"data":    data,
		})
	default:
		slog.InfoContext(r.Context(), "异步回调已推进执行状态", attrs...)
		writeJSON(w, http.StatusOK, map[string]any{
			"code":    contract.ResponseCodeOK,
			"message": "callback processed",
			"data":    data,
		})
	}
}

func logCallbackRejected(r *http.Request, traceID, projectID, runID string, attempt int, reason string) {
	slog.WarnContext(r.Context(), "异步回调请求校验失败",
		slog.String("trace_id", traceID),
		slog.String("project_id", projectID),
		slog.String("job_key", ""),
		slog.String("run_id", runID),
		slog.Int("attempt", attempt),
		slog.String("reason", reason),
	)
}

// handleRunHeartbeat 处理异步任务执行期间的心跳续租请求。
//
// 该入口与回调入口一致，仅校验 X-Project-ID + X-Callback-Token 归属与令牌，不依赖管理台 Session/CSRF；
// 读取 X-Trace-ID 并写入请求 context（供领域层与日志使用）以及响应头回写；
// 日志仅记录关联字段与结果枚举，严禁输出 Callback Token 原文。
func (h *Handler) handleRunHeartbeat(w http.ResponseWriter, r *http.Request) {
	runID := strings.TrimSpace(r.PathValue("run_id"))
	traceID := observability.TraceIDFromContext(r.Context())
	if traceID == "" {
		traceID = strings.TrimSpace(r.Header.Get(contract.HeaderTraceID))
	}
	if traceID != "" {
		w.Header().Set(contract.HeaderTraceID, traceID)
		r = r.WithContext(observability.WithTraceID(r.Context(), traceID))
	}
	projectID := strings.TrimSpace(r.Header.Get(contract.HeaderProjectID))
	callbackToken := strings.TrimSpace(r.Header.Get(contract.HeaderCallbackToken))

	if runID == "" {
		writeJSONError(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, "缺少 run_id")
		return
	}
	if projectID == "" {
		writeJSONError(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, "缺少 X-Project-ID 请求头")
		return
	}
	if callbackToken == "" {
		logCallbackRejected(r, traceID, projectID, runID, 0, "missing_callback_token")
		writeJSONError(w, http.StatusUnauthorized, contract.ErrorCodeUnauthorized, "回调令牌无效")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxCallbackBodyBytes)
	var req contract.HeartbeatRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		logCallbackRejected(r, traceID, projectID, runID, 0, "invalid_json")
		writeJSONError(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, "心跳请求体不是合法 JSON")
		return
	}
	req.RunID = strings.TrimSpace(req.RunID)
	if req.RunID == "" || req.RunID != runID {
		logCallbackRejected(r, traceID, projectID, runID, req.Attempt, "run_id_mismatch")
		writeJSONError(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, "run_id 与路径不一致")
		return
	}
	if req.ProjectID != "" && strings.TrimSpace(req.ProjectID) != projectID {
		logCallbackRejected(r, traceID, projectID, runID, req.Attempt, "project_id_mismatch")
		writeJSONError(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, "project_id 与请求头不一致")
		return
	}
	if req.Attempt <= 0 {
		logCallbackRejected(r, traceID, projectID, runID, req.Attempt, "invalid_attempt")
		writeJSONError(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, "attempt 必须为正整数")
		return
	}
	if req.ExtendSeconds < 0 {
		logCallbackRejected(r, traceID, projectID, runID, req.Attempt, "invalid_extend_seconds")
		writeJSONError(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, "extend_seconds 不能为负数")
		return
	}
	if h.scheduler == nil {
		logCallbackRejected(r, traceID, projectID, runID, req.Attempt, "scheduler_unavailable")
		writeJSONError(w, http.StatusInternalServerError, contract.ErrorCodeInternalError, "心跳处理失败")
		return
	}

	result, err := h.scheduler.ExtendAcceptedLease(r.Context(), scheduler.ExtendLeaseParams{
		RunID:           runID,
		ProjectID:       projectID,
		CallbackToken:   callbackToken,
		Attempt:         req.Attempt,
		ExtendSeconds:   req.ExtendSeconds,
		ProgressMessage: req.ProgressMessage,
	})
	if err != nil {
		status, code, message := callbackErrorResponse(err)
		slog.WarnContext(r.Context(), "异步任务心跳续租失败",
			slog.String("trace_id", traceID),
			slog.String("project_id", projectID),
			slog.String("job_key", result.JobKey),
			slog.String("run_id", runID),
			slog.Int("attempt", req.Attempt),
			slog.String("error_code", code),
			slog.String("error", err.Error()),
		)
		writeJSONError(w, status, code, message)
		return
	}

	logTraceID := traceID
	if logTraceID == "" {
		logTraceID = result.TraceID
	}
	logProjectID := result.ProjectID
	if logProjectID == "" {
		logProjectID = projectID
	}
	attrs := []any{
		slog.String("trace_id", logTraceID),
		slog.String("project_id", logProjectID),
		slog.String("job_key", result.JobKey),
		slog.String("run_id", runID),
		slog.Int("attempt", req.Attempt),
		slog.String("result", result.Outcome),
		slog.String("run_status", result.RunStatus),
	}

	resp := contract.HeartbeatResponse{
		Code:      contract.ResponseCodeOK,
		Message:   "heartbeat processed",
		Result:    result.Outcome,
		RunStatus: result.RunStatus,
		Attempt:   req.Attempt,
	}
	if result.LeaseUntil != nil {
		resp.LeaseUntil = result.LeaseUntil.UTC()
	}
	if result.Outcome == scheduler.LeaseExtendResultIgnoredStale {
		resp.Message = scheduler.LeaseExtendResultIgnoredStale
		resp.CurrentAttempt = result.CurrentAttempt
		attrs = append(attrs, slog.Int("current_attempt", result.CurrentAttempt))
		slog.WarnContext(r.Context(), "忽略过期 attempt 或非 ACCEPTED 状态的心跳续租", attrs...)
		writeJSON(w, http.StatusOK, resp)
		return
	}
	slog.InfoContext(r.Context(), "异步任务心跳续租成功", attrs...)
	writeJSON(w, http.StatusOK, resp)
}

func callbackErrorResponse(err error) (status int, code, message string) {
	switch {
	case errors.Is(err, scheduler.ErrNotFound):
		return http.StatusNotFound, contract.ErrorCodeNotFound, "执行记录不存在"
	case errors.Is(err, scheduler.ErrForbidden):
		return http.StatusForbidden, contract.ErrorCodeForbidden, "项目归属不匹配"
	case errors.Is(err, scheduler.ErrUnauthorized):
		return http.StatusUnauthorized, contract.ErrorCodeUnauthorized, "回调令牌无效"
	case errors.Is(err, scheduler.ErrStateConflict):
		return http.StatusConflict, contract.ErrorCodeConflict, "执行记录状态不允许该回调"
	default:
		return http.StatusInternalServerError, contract.ErrorCodeInternalError, "回调处理失败"
	}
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
