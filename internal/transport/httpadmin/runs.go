package httpadmin

import (
	"errors"
	"fmt"
	"html"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lize-y/x1ayu_job/internal/domain/scheduler"
)

// JobRunView 为执行记录的页面与 API 视图，不包含回调令牌哈希与业务 Payload。
type JobRunView struct {
	ID             int64      `json:"id"`
	RunID          string     `json:"run_id"`
	ParentRunID    *string    `json:"parent_run_id,omitempty"`
	ProjectID      string     `json:"project_id"`
	JobKey         string     `json:"job_key"`
	IdempotencyKey string     `json:"idempotency_key"`
	Status         string     `json:"status"`
	Attempt        int        `json:"attempt"`
	MaxRetries     int        `json:"max_retries"`
	ScheduledAt    time.Time  `json:"scheduled_at"`
	NextRunAt      time.Time  `json:"next_run_at"`
	LeaseUntil     *time.Time `json:"lease_until,omitempty"`
	TraceID        string     `json:"trace_id"`
	IsReplay       bool       `json:"is_replay"`
	LastHTTPStatus *int       `json:"last_http_status,omitempty"`
	LastError      string     `json:"last_error"`
	FinishedAt     *time.Time `json:"finished_at,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

// AttemptView 为投递明细的页面与 API 视图。
type AttemptView struct {
	RunID           string     `json:"run_id"`
	Attempt         int        `json:"attempt"`
	Outcome         string     `json:"outcome"`
	HTTPStatus      int        `json:"http_status"`
	DurationMS      int64      `json:"duration_ms"`
	ResponseSummary string     `json:"response_summary"`
	ErrorMessage    string     `json:"error_message"`
	DispatchedAt    time.Time  `json:"dispatched_at"`
	CallbackAt      *time.Time `json:"callback_at,omitempty"`
}

// RunFilter 为执行记录列表的页面筛选条件。
type RunFilter struct {
	ProjectID string
	JobKey    string
	Status    string
}

// RunTabCounts 为执行记录状态 Tab 的计数汇总。
type RunTabCounts struct {
	All       int
	RetryWait int
	Accepted  int
	Dead      int
}

// RunsPage 为执行记录列表页面视图数据。
type RunsPage struct {
	BasePage
	Runs             []JobRunView
	Filter           RunFilter
	Statuses         []string
	Endpoints        []EndpointView
	Counts           RunTabCounts
	SelectedRunID    string
	SelectedRun      *JobRunView
	SelectedAttempts []AttemptView
}

// RunDetailPage 为执行记录明细页面视图数据。
type RunDetailPage struct {
	BasePage
	Run      JobRunView
	Attempts []AttemptView
}

var runStatuses = []string{
	scheduler.RunStatusPending,
	scheduler.RunStatusRetryWait,
	scheduler.RunStatusDispatching,
	scheduler.RunStatusAccepted,
	scheduler.RunStatusSucceeded,
	scheduler.RunStatusDead,
	scheduler.RunStatusCanceled,
}

func toJobRunView(run scheduler.JobRun) JobRunView {
	return JobRunView{
		ID:             run.ID,
		RunID:          run.RunID,
		ParentRunID:    run.ParentRunID,
		ProjectID:      run.ProjectID,
		JobKey:         run.JobKey,
		IdempotencyKey: run.IdempotencyKey,
		Status:         run.Status,
		Attempt:        run.Attempt,
		MaxRetries:     run.MaxRetries,
		ScheduledAt:    run.ScheduledAt,
		NextRunAt:      run.NextRunAt,
		LeaseUntil:     run.LeaseUntil,
		TraceID:        run.TraceID,
		IsReplay:       run.IsReplay,
		LastHTTPStatus: run.LastHTTPStatus,
		LastError:      run.LastError,
		FinishedAt:     run.FinishedAt,
		CreatedAt:      run.CreatedAt,
		UpdatedAt:      run.UpdatedAt,
	}
}

func toAttemptView(rec scheduler.AttemptRecord) AttemptView {
	return AttemptView{
		RunID:           rec.RunID,
		Attempt:         rec.Attempt,
		Outcome:         rec.Outcome,
		HTTPStatus:      rec.HTTPStatus,
		DurationMS:      rec.DurationMS,
		ResponseSummary: rec.ResponseSummary,
		ErrorMessage:    rec.ErrorMessage,
		DispatchedAt:    rec.DispatchedAt,
		CallbackAt:      rec.CallbackAt,
	}
}

func (h *Handler) handleListRuns(w http.ResponseWriter, r *http.Request) {
	filter := scheduler.JobRunFilter{
		ProjectID: strings.TrimSpace(r.URL.Query().Get("project_id")),
		JobKey:    strings.TrimSpace(r.URL.Query().Get("job_key")),
		Status:    strings.TrimSpace(r.URL.Query().Get("status")),
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 {
			h.respondRunsError(w, r, http.StatusBadRequest, "limit 参数不合法")
			return
		}
		filter.Limit = parsed
	}

	page, err := h.loadRunsPage(r, filter, "")
	if err != nil {
		h.logError(r.Context(), "加载执行记录页面失败", err)
		writeGenericError(w, r, http.StatusInternalServerError)
		return
	}
	if isAPIRequest(r) {
		writeJSON(w, http.StatusOK, map[string]any{"data": page.Runs})
		return
	}
	fragment := ""
	if isHXRequest(r) {
		fragment = "runs_table"
	}
	h.renderRunsPage(w, r, fragment, http.StatusOK, page)
}

func (h *Handler) handleRunDetail(w http.ResponseWriter, r *http.Request) {
	runID := strings.TrimSpace(r.PathValue("run_id"))
	if runID == "" {
		h.respondRunsError(w, r, http.StatusNotFound, "执行记录不存在")
		return
	}
	if h.scheduler == nil {
		h.logError(r.Context(), "查询执行记录明细失败", fmt.Errorf("未配置调度存储"))
		h.respondRunsError(w, r, http.StatusInternalServerError, "服务内部错误，请稍后重试")
		return
	}

	run, err := h.scheduler.GetJobRunByRunID(r.Context(), runID)
	if err != nil {
		if errors.Is(err, scheduler.ErrNotFound) {
			h.respondRunsError(w, r, http.StatusNotFound, "执行记录不存在")
			return
		}
		h.logError(r.Context(), "查询执行记录失败", err)
		h.respondRunsError(w, r, http.StatusInternalServerError, "服务内部错误，请稍后重试")
		return
	}
	attempts, err := h.scheduler.ListAttemptsByRunID(r.Context(), runID)
	if err != nil {
		h.logError(r.Context(), "查询投递明细失败", err)
		h.respondRunsError(w, r, http.StatusInternalServerError, "服务内部错误，请稍后重试")
		return
	}

	runView := toJobRunView(run)
	attemptViews := make([]AttemptView, 0, len(attempts))
	for i := range attempts {
		attemptViews = append(attemptViews, toAttemptView(attempts[i]))
	}
	if isAPIRequest(r) {
		writeJSON(w, http.StatusOK, map[string]any{
			"data": map[string]any{
				"run":      runView,
				"attempts": attemptViews,
			},
		})
		return
	}

	base, err := h.basePage(r, "执行记录明细")
	if err != nil {
		h.logError(r.Context(), "加载执行记录明细页面基础数据失败", err)
		writeGenericError(w, r, http.StatusInternalServerError)
		return
	}
	page := RunDetailPage{BasePage: base, Run: runView, Attempts: attemptViews}
	if err := h.renderer.Render(w, "run_detail", "", http.StatusOK, page); err != nil {
		h.renderFailed(r.Context(), err)
		writeGenericError(w, r, http.StatusInternalServerError)
	}
}

func (h *Handler) respondRunsError(w http.ResponseWriter, r *http.Request, status int, message string) {
	if isAPIRequest(r) {
		writeJSONError(w, status, "RUN_OPERATION_FAILED", message)
		return
	}
	if isHXRequest(r) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(status)
		fragment := fmt.Sprintf(`<div class="alert alert-error" role="alert">%s</div>`, html.EscapeString(message))
		if _, err := w.Write([]byte(fragment)); err != nil {
			h.logError(r.Context(), "写入执行记录错误片段失败", err)
		}
		return
	}
	http.Error(w, message, status)
}

func (h *Handler) loadRunsPage(r *http.Request, filter scheduler.JobRunFilter, errorMessage string) (RunsPage, error) {
	base, err := h.basePage(r, "执行记录")
	if err != nil {
		return RunsPage{}, err
	}
	base.Error = errorMessage
	if h.scheduler == nil {
		return RunsPage{}, fmt.Errorf("admin: 未配置调度存储")
	}
	// 状态 Tab 计数基于相同 project_id/job_key 条件、忽略 status 的宽查询统计。
	countsFilter := scheduler.JobRunFilter{
		ProjectID: filter.ProjectID,
		JobKey:    filter.JobKey,
		Limit:     200,
	}
	allRuns, err := h.scheduler.ListJobRuns(r.Context(), countsFilter)
	if err != nil {
		return RunsPage{}, fmt.Errorf("admin: 查询执行记录状态统计失败: %w", err)
	}
	var counts RunTabCounts
	for i := range allRuns {
		switch allRuns[i].Status {
		case scheduler.RunStatusRetryWait:
			counts.RetryWait++
		case scheduler.RunStatusAccepted:
			counts.Accepted++
		case scheduler.RunStatusDead:
			counts.Dead++
		}
	}
	counts.All = len(allRuns)

	runs, err := h.scheduler.ListJobRuns(r.Context(), filter)
	if err != nil {
		return RunsPage{}, fmt.Errorf("admin: 查询执行记录列表失败: %w", err)
	}
	views := make([]JobRunView, 0, len(runs))
	for i := range runs {
		views = append(views, toJobRunView(runs[i]))
	}

	endpoints, err := h.scheduler.ListEndpoints(r.Context())
	if err != nil {
		return RunsPage{}, fmt.Errorf("admin: 查询接入点列表失败: %w", err)
	}
	endpointViews := make([]EndpointView, 0, len(endpoints))
	for i := range endpoints {
		endpointViews = append(endpointViews, toEndpointView(endpoints[i]))
	}

	page := RunsPage{
		BasePage:  base,
		Runs:      views,
		Endpoints: endpointViews,
		Counts:    counts,
		Filter: RunFilter{
			ProjectID: filter.ProjectID,
			JobKey:    filter.JobKey,
			Status:    filter.Status,
		},
		Statuses: append([]string(nil), runStatuses...),
	}

	// 选中第一条记录时加载其投递明细（job_attempts），支持行内/详情查看。
	if len(views) > 0 {
		selected := views[0]
		attempts, attemptErr := h.scheduler.ListAttemptsByRunID(r.Context(), selected.RunID)
		if attemptErr != nil {
			return RunsPage{}, fmt.Errorf("admin: 查询投递明细失败: %w", attemptErr)
		}
		attemptViews := make([]AttemptView, 0, len(attempts))
		for i := range attempts {
			attemptViews = append(attemptViews, toAttemptView(attempts[i]))
		}
		page.SelectedRunID = selected.RunID
		page.SelectedRun = &selected
		page.SelectedAttempts = attemptViews
	}
	return page, nil
}

func (h *Handler) renderRunsPage(w http.ResponseWriter, r *http.Request, fragment string, status int, page RunsPage) {
	if err := h.renderer.Render(w, "runs", fragment, status, page); err != nil {
		h.renderFailed(r.Context(), err)
		writeGenericError(w, r, http.StatusInternalServerError)
	}
}
