package httpadmin

import (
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

// handleRunCallback 处理业务网关异步执行结果回调。
//
// 该入口只校验 X-Project-ID + X-Callback-Token 归属与令牌，不依赖管理台 Session/CSRF；
// 日志仅记录关联字段与结果枚举，严禁输出 Callback Token 原文。
func (h *Handler) handleRunCallback(w http.ResponseWriter, r *http.Request) {
	runID := strings.TrimSpace(r.PathValue("run_id"))
	traceID := observability.TraceIDFromContext(r.Context())
	if traceID == "" {
		traceID = strings.TrimSpace(r.Header.Get(contract.HeaderTraceID))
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
// 日志仅记录关联字段与结果枚举，严禁输出 Callback Token 原文。
func (h *Handler) handleRunHeartbeat(w http.ResponseWriter, r *http.Request) {
	runID := strings.TrimSpace(r.PathValue("run_id"))
	traceID := observability.TraceIDFromContext(r.Context())
	if traceID == "" {
		traceID = strings.TrimSpace(r.Header.Get(contract.HeaderTraceID))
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
