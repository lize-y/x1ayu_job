package httpadmin

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/lize-y/x1ayu_job/internal/domain/scheduler"
	"github.com/lize-y/x1ayu_job/internal/platform/observability"
)

// JobDefinitionView 为任务定义的页面与 API 视图，不包含业务 Payload 明文。
type JobDefinitionView struct {
	ID                   int64      `json:"id"`
	ProjectID            string     `json:"project_id"`
	JobKey               string     `json:"job_key"`
	Name                 string     `json:"name"`
	TargetPath           string     `json:"target_path"`
	HTTPMethod           string     `json:"http_method"`
	ScheduleType         string     `json:"schedule_type"`
	CronExpr             string     `json:"cron_expr"`
	Timezone             string     `json:"timezone"`
	MaxRetries           int        `json:"max_retries"`
	AllowAsync           bool       `json:"allow_async"`
	DispatchLeaseTTLSec  int        `json:"dispatch_lease_ttl_sec"`
	AcceptedLeaseTTLSec  int        `json:"accepted_lease_ttl_sec"`
	AcceptedExpirePolicy string     `json:"accepted_expire_policy"`
	Status               string     `json:"status"`
	NextTriggerAt        *time.Time `json:"next_trigger_at,omitempty"`
	CreatedAt            time.Time  `json:"created_at"`
	UpdatedAt            time.Time  `json:"updated_at"`
}

// JobsPage 为任务定义管理页面视图数据。
type JobsPage struct {
	BasePage
	Jobs              []JobDefinitionView
	Endpoints         []EndpointView
	Projects          []EndpointTabView
	SelectedProjectID string
	SelectedEndpoint  *EndpointView
}

// JobTriggerResult 为手动触发任务后的 htmx 提示片段视图数据。
type JobTriggerResult struct {
	RunID     string
	ProjectID string
	JobKey    string
	Error     string
}

func toJobDefinitionView(def scheduler.JobDefinition) JobDefinitionView {
	expirePolicy := def.AcceptedExpirePolicy
	if expirePolicy == "" {
		expirePolicy = scheduler.AcceptedExpirePolicyDead
	}
	return JobDefinitionView{
		ID:                   def.ID,
		ProjectID:            def.ProjectID,
		JobKey:               def.JobKey,
		Name:                 def.Name,
		TargetPath:           def.TargetPath,
		HTTPMethod:           def.HTTPMethod,
		ScheduleType:         def.ScheduleType,
		CronExpr:             def.CronExpr,
		Timezone:             def.Timezone,
		MaxRetries:           def.MaxRetries,
		AllowAsync:           def.AllowAsync,
		DispatchLeaseTTLSec:  def.DispatchLeaseTTLSec,
		AcceptedLeaseTTLSec:  def.AcceptedLeaseTTLSec,
		AcceptedExpirePolicy: expirePolicy,
		Status:               def.Status,
		NextTriggerAt:        def.NextTriggerAt,
		CreatedAt:            def.CreatedAt,
		UpdatedAt:            def.UpdatedAt,
	}
}

func (h *Handler) handleListJobs(w http.ResponseWriter, r *http.Request) {
	page, err := h.loadJobsPage(r, "", "")
	if err != nil {
		h.logError(r.Context(), "加载任务定义管理页面失败", err)
		writeGenericError(w, r, http.StatusInternalServerError)
		return
	}
	if isAPIRequest(r) {
		writeJSON(w, http.StatusOK, map[string]any{"data": page.Jobs})
		return
	}
	fragment := ""
	if isHXRequest(r) {
		fragment = "jobs_table"
	}
	h.renderJobsPage(w, r, fragment, http.StatusOK, page)
}

func (h *Handler) handleCreateJob(w http.ResponseWriter, r *http.Request) {
	input, err := decodeJobDefinitionInput(r)
	if err != nil {
		h.respondJobsError(w, r, http.StatusBadRequest, "任务定义参数不合法，请检查后重试")
		return
	}
	if h.endpoints == nil || h.jobs == nil || h.runs == nil {
		h.logError(r.Context(), "创建任务定义失败", fmt.Errorf("未配置调度存储"))
		h.respondJobsError(w, r, http.StatusInternalServerError, "服务内部错误，请稍后重试")
		return
	}

	def, err := h.jobs.CreateJobDefinition(r.Context(), input)
	if err != nil {
		h.logError(r.Context(), "创建任务定义失败", err)
		status, message := errorMessageFor(err)
		h.respondJobsError(w, r, status, message)
		return
	}
	if auditErr := h.recordAudit(r.Context(), r, "job.create", "job", strconv.FormatInt(def.ID, 10), map[string]any{
		"project_id":             def.ProjectID,
		"job_key":                def.JobKey,
		"name":                   def.Name,
		"target_path":            def.TargetPath,
		"http_method":            def.HTTPMethod,
		"schedule_type":          def.ScheduleType,
		"cron_expr":              def.CronExpr,
		"timezone":               def.Timezone,
		"max_retries":            def.MaxRetries,
		"allow_async":            def.AllowAsync,
		"accepted_expire_policy": def.AcceptedExpirePolicy,
		"status":                 def.Status,
	}); auditErr != nil {
		h.logError(r.Context(), "记录任务定义创建审计日志失败", auditErr)
		h.respondJobsError(w, r, http.StatusInternalServerError, "操作已完成但审计记录失败，请稍后重试")
		return
	}

	if isAPIRequest(r) {
		writeJSON(w, http.StatusCreated, map[string]any{"data": toJobDefinitionView(def)})
		return
	}
	if isHXRequest(r) {
		page, loadErr := h.loadJobsPage(r, "任务定义创建成功", "")
		if loadErr != nil {
			h.logError(r.Context(), "创建任务定义后加载页面失败", loadErr)
			writeGenericError(w, r, http.StatusInternalServerError)
			return
		}
		h.renderJobsPage(w, r, "jobs_table", http.StatusOK, page)
		return
	}
	http.Redirect(w, r, "/jobs", http.StatusSeeOther)
}

// handleUpdateJob 更新已有任务定义（含回调超时策略），仅影响后续新建执行实例，不改变在途实例快照。
func (h *Handler) handleUpdateJob(w http.ResponseWriter, r *http.Request) {
	projectID := strings.TrimSpace(r.PathValue("project_id"))
	jobKey := strings.TrimSpace(r.PathValue("job_key"))
	if projectID == "" || jobKey == "" {
		h.respondJobsError(w, r, http.StatusBadRequest, "任务标识不合法")
		return
	}
	input, err := decodeJobDefinitionUpdateInput(r)
	if err != nil {
		h.respondJobsError(w, r, http.StatusBadRequest, "任务定义参数不合法，请检查后重试")
		return
	}
	input.ProjectID = projectID
	input.JobKey = jobKey
	if h.endpoints == nil || h.jobs == nil || h.runs == nil {
		h.logError(r.Context(), "更新任务定义失败", fmt.Errorf("未配置调度存储"))
		h.respondJobsError(w, r, http.StatusInternalServerError, "服务内部错误，请稍后重试")
		return
	}

	def, err := h.jobs.UpdateJobDefinition(r.Context(), input)
	if err != nil {
		h.logError(r.Context(), "更新任务定义失败", err)
		status, message := errorMessageFor(err)
		h.respondJobsError(w, r, status, message)
		return
	}
	if auditErr := h.recordAudit(r.Context(), r, "job.update", "job", strconv.FormatInt(def.ID, 10), map[string]any{
		"project_id":             def.ProjectID,
		"job_key":                def.JobKey,
		"name":                   def.Name,
		"max_retries":            def.MaxRetries,
		"allow_async":            def.AllowAsync,
		"accepted_expire_policy": def.AcceptedExpirePolicy,
		"status":                 def.Status,
	}); auditErr != nil {
		h.logError(r.Context(), "记录任务定义更新审计日志失败", auditErr)
		h.respondJobsError(w, r, http.StatusInternalServerError, "操作已完成但审计记录失败，请稍后重试")
		return
	}

	if isAPIRequest(r) {
		writeJSON(w, http.StatusOK, map[string]any{"data": toJobDefinitionView(def)})
		return
	}
	if isHXRequest(r) {
		page, loadErr := h.loadJobsPage(r, "任务定义更新成功", "")
		if loadErr != nil {
			h.logError(r.Context(), "更新任务定义后加载页面失败", loadErr)
			writeGenericError(w, r, http.StatusInternalServerError)
			return
		}
		h.renderJobsPage(w, r, "jobs_table", http.StatusOK, page)
		return
	}
	http.Redirect(w, r, "/jobs", http.StatusSeeOther)
}

func (h *Handler) handleToggleJob(w http.ResponseWriter, r *http.Request) {
	projectID := strings.TrimSpace(r.PathValue("project_id"))
	jobKey := strings.TrimSpace(r.PathValue("job_key"))
	if projectID == "" || jobKey == "" {
		h.respondJobsError(w, r, http.StatusBadRequest, "任务标识不合法")
		return
	}
	if h.endpoints == nil || h.jobs == nil || h.runs == nil {
		h.logError(r.Context(), "切换任务定义状态失败", fmt.Errorf("未配置调度存储"))
		h.respondJobsError(w, r, http.StatusInternalServerError, "服务内部错误，请稍后重试")
		return
	}

	def, err := h.jobs.ToggleJobDefinitionStatus(r.Context(), projectID, jobKey)
	if err != nil {
		h.logError(r.Context(), "切换任务定义状态失败", err)
		status, message := errorMessageFor(err)
		h.respondJobsError(w, r, status, message)
		return
	}
	if auditErr := h.recordAudit(r.Context(), r, "job.toggle", "job", strconv.FormatInt(def.ID, 10), map[string]any{
		"project_id": def.ProjectID,
		"job_key":    def.JobKey,
		"status":     def.Status,
	}); auditErr != nil {
		h.logError(r.Context(), "记录任务状态切换审计日志失败", auditErr)
		h.respondJobsError(w, r, http.StatusInternalServerError, "操作已完成但审计记录失败，请稍后重试")
		return
	}

	if isAPIRequest(r) {
		writeJSON(w, http.StatusOK, map[string]any{"data": toJobDefinitionView(def)})
		return
	}
	if isHXRequest(r) {
		page, loadErr := h.loadJobsPage(r, fmt.Sprintf("任务状态已切换为 %s", def.Status), "")
		if loadErr != nil {
			h.logError(r.Context(), "切换任务状态后加载页面失败", loadErr)
			writeGenericError(w, r, http.StatusInternalServerError)
			return
		}
		h.renderJobsPage(w, r, "jobs_table", http.StatusOK, page)
		return
	}
	http.Redirect(w, r, "/jobs", http.StatusSeeOther)
}

func (h *Handler) handleTriggerJob(w http.ResponseWriter, r *http.Request) {
	projectID := strings.TrimSpace(r.PathValue("project_id"))
	jobKey := strings.TrimSpace(r.PathValue("job_key"))
	if projectID == "" || jobKey == "" {
		h.respondJobTriggerError(w, r, http.StatusBadRequest, "任务标识不合法", projectID, jobKey)
		return
	}
	if h.endpoints == nil || h.jobs == nil || h.runs == nil {
		h.logError(r.Context(), "手动触发任务失败", fmt.Errorf("未配置调度存储"))
		h.respondJobTriggerError(w, r, http.StatusInternalServerError, "服务内部错误，请稍后重试", projectID, jobKey)
		return
	}

	params, err := decodeManualTriggerInput(r)
	if err != nil {
		h.respondJobTriggerError(w, r, http.StatusBadRequest, "触发参数不合法，请检查后重试", projectID, jobKey)
		return
	}
	params.ProjectID = projectID
	params.JobKey = jobKey
	params.TraceID = observability.TraceIDFromContext(r.Context())

	run, err := h.runs.CreateManualRun(r.Context(), params)
	if err != nil {
		h.logError(r.Context(), "手动触发任务失败", err)
		status, message := errorMessageFor(err)
		h.respondJobTriggerError(w, r, status, message, projectID, jobKey)
		return
	}
	if auditErr := h.recordAudit(r.Context(), r, "job.trigger", "job_run", run.RunID, map[string]any{
		"project_id": projectID,
		"job_key":    jobKey,
		"run_id":     run.RunID,
		"status":     run.Status,
		"is_replay":  run.IsReplay,
	}); auditErr != nil {
		h.logError(r.Context(), "记录手动触发任务审计日志失败", auditErr)
		h.respondJobTriggerError(w, r, http.StatusInternalServerError, "任务已触发但审计记录失败，请稍后重试", projectID, jobKey)
		return
	}

	if isAPIRequest(r) {
		writeJSON(w, http.StatusCreated, map[string]any{"data": toJobRunView(run)})
		return
	}
	if isHXRequest(r) {
		result := JobTriggerResult{RunID: run.RunID, ProjectID: projectID, JobKey: jobKey}
		if err := h.renderer.Render(w, "jobs", "job_trigger_result", http.StatusOK, result); err != nil {
			h.renderFailed(r.Context(), err)
			writeGenericError(w, r, http.StatusInternalServerError)
		}
		return
	}
	http.Redirect(w, r, "/runs/"+url.PathEscape(run.RunID), http.StatusSeeOther)
}

func (h *Handler) respondJobTriggerError(w http.ResponseWriter, r *http.Request, status int, message, projectID, jobKey string) {
	if isAPIRequest(r) {
		writeJSONError(w, status, "JOB_OPERATION_FAILED", message)
		return
	}
	if isHXRequest(r) {
		result := JobTriggerResult{Error: message, ProjectID: projectID, JobKey: jobKey}
		if err := h.renderer.Render(w, "jobs", "job_trigger_result", http.StatusOK, result); err != nil {
			h.renderFailed(r.Context(), err)
			writeGenericError(w, r, http.StatusInternalServerError)
		}
		return
	}
	h.respondJobsError(w, r, status, message)
}

func (h *Handler) respondJobsError(w http.ResponseWriter, r *http.Request, status int, message string) {
	if isAPIRequest(r) {
		writeJSONError(w, status, "JOB_OPERATION_FAILED", message)
		return
	}
	page, err := h.loadJobsPage(r, "", message)
	if err != nil {
		h.logError(r.Context(), "加载任务错误页面失败", err)
		writeGenericError(w, r, http.StatusInternalServerError)
		return
	}
	fragment := ""
	renderStatus := status
	if isHXRequest(r) {
		fragment = "jobs_table"
		renderStatus = http.StatusOK
	}
	h.renderJobsPage(w, r, fragment, renderStatus, page)
}

func (h *Handler) loadJobsPage(r *http.Request, message, errorMessage string) (JobsPage, error) {
	base, err := h.basePage(r, "任务定义")
	if err != nil {
		return JobsPage{}, err
	}
	base.Message = message
	base.Error = errorMessage

	if h.endpoints == nil || h.jobs == nil || h.runs == nil {
		return JobsPage{}, fmt.Errorf("admin: 未配置调度存储")
	}
	endpoints, err := h.endpoints.ListEndpoints(r.Context())
	if err != nil {
		return JobsPage{}, fmt.Errorf("admin: 查询接入点列表失败: %w", err)
	}
	defs, err := h.jobs.ListJobDefinitions(r.Context())
	if err != nil {
		return JobsPage{}, fmt.Errorf("admin: 查询任务定义列表失败: %w", err)
	}

	jobCounts := make(map[string]int, len(endpoints))
	for i := range defs {
		jobCounts[defs[i].ProjectID]++
	}
	endpointViews := make([]EndpointView, 0, len(endpoints))
	endpointByID := make(map[string]*EndpointView, len(endpoints))
	projects := make([]EndpointTabView, 0, len(endpoints))
	for i := range endpoints {
		view := toEndpointView(endpoints[i])
		view.JobCount = jobCounts[endpoints[i].ProjectID]
		endpointViews = append(endpointViews, view)
		projects = append(projects, EndpointTabView{
			ProjectID: endpoints[i].ProjectID,
			Name:      endpoints[i].Name,
			JobCount:  jobCounts[endpoints[i].ProjectID],
		})
	}
	for i := range endpointViews {
		endpointByID[endpointViews[i].ProjectID] = &endpointViews[i]
	}

	selectedProjectID := strings.TrimSpace(r.URL.Query().Get("project_id"))
	if selectedProjectID == "" && len(projects) > 0 {
		selectedProjectID = projects[0].ProjectID
	}

	views := make([]JobDefinitionView, 0, len(defs))
	for i := range defs {
		if selectedProjectID != "" && defs[i].ProjectID != selectedProjectID {
			continue
		}
		views = append(views, toJobDefinitionView(defs[i]))
	}
	return JobsPage{
		BasePage:          base,
		Jobs:              views,
		Endpoints:         endpointViews,
		Projects:          projects,
		SelectedProjectID: selectedProjectID,
		SelectedEndpoint:  endpointByID[selectedProjectID],
	}, nil
}

func (h *Handler) renderJobsPage(w http.ResponseWriter, r *http.Request, fragment string, status int, page JobsPage) {
	if err := h.renderer.Render(w, "jobs", fragment, status, page); err != nil {
		h.renderFailed(r.Context(), err)
		writeGenericError(w, r, http.StatusInternalServerError)
	}
}

func decodeJobDefinitionInput(r *http.Request) (scheduler.CreateJobDefinitionParams, error) {
	if isJSONContent(r) {
		var payload struct {
			ProjectID            string          `json:"project_id"`
			JobKey               string          `json:"job_key"`
			Name                 string          `json:"name"`
			TargetPath           string          `json:"target_path"`
			HTTPMethod           string          `json:"http_method"`
			ScheduleType         string          `json:"schedule_type"`
			CronExpr             string          `json:"cron_expr"`
			Timezone             string          `json:"timezone"`
			Payload              json.RawMessage `json:"payload"`
			MaxRetries           *int            `json:"max_retries"`
			AllowAsync           bool            `json:"allow_async"`
			DispatchLeaseTTLSec  int             `json:"dispatch_lease_ttl_sec"`
			AcceptedLeaseTTLSec  int             `json:"accepted_lease_ttl_sec"`
			AcceptedExpirePolicy string          `json:"accepted_expire_policy"`
			Status               string          `json:"status"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			return scheduler.CreateJobDefinitionParams{}, err
		}
		maxRetries := 3
		if payload.MaxRetries != nil {
			maxRetries = *payload.MaxRetries
		}
		var rawPayload []byte
		if len(payload.Payload) > 0 && string(payload.Payload) != "null" {
			rawPayload = payload.Payload
		}
		return scheduler.CreateJobDefinitionParams{
			ProjectID:            payload.ProjectID,
			JobKey:               payload.JobKey,
			Name:                 payload.Name,
			TargetPath:           payload.TargetPath,
			HTTPMethod:           payload.HTTPMethod,
			ScheduleType:         payload.ScheduleType,
			CronExpr:             payload.CronExpr,
			Timezone:             payload.Timezone,
			Payload:              rawPayload,
			MaxRetries:           maxRetries,
			AllowAsync:           payload.AllowAsync,
			DispatchLeaseTTLSec:  payload.DispatchLeaseTTLSec,
			AcceptedLeaseTTLSec:  payload.AcceptedLeaseTTLSec,
			AcceptedExpirePolicy: payload.AcceptedExpirePolicy,
			Status:               payload.Status,
		}, nil
	}

	if err := r.ParseForm(); err != nil {
		return scheduler.CreateJobDefinitionParams{}, err
	}
	maxRetries := 3
	if raw := strings.TrimSpace(r.PostFormValue("max_retries")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 0 {
			return scheduler.CreateJobDefinitionParams{}, fmt.Errorf("无效的最大重试次数")
		}
		maxRetries = parsed
	}
	dispatchTTL := 0
	if raw := strings.TrimSpace(r.PostFormValue("dispatch_lease_ttl_sec")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 {
			return scheduler.CreateJobDefinitionParams{}, fmt.Errorf("无效的投递租约秒数")
		}
		dispatchTTL = parsed
	}
	acceptedTTL := 0
	if raw := strings.TrimSpace(r.PostFormValue("accepted_lease_ttl_sec")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 {
			return scheduler.CreateJobDefinitionParams{}, fmt.Errorf("无效的受理租约秒数")
		}
		acceptedTTL = parsed
	}
	var payload []byte
	if raw := strings.TrimSpace(r.PostFormValue("payload")); raw != "" {
		payload = []byte(raw)
	}
	return scheduler.CreateJobDefinitionParams{
		ProjectID:            strings.TrimSpace(r.PostFormValue("project_id")),
		JobKey:               strings.TrimSpace(r.PostFormValue("job_key")),
		Name:                 strings.TrimSpace(r.PostFormValue("name")),
		TargetPath:           strings.TrimSpace(r.PostFormValue("target_path")),
		HTTPMethod:           strings.TrimSpace(r.PostFormValue("http_method")),
		ScheduleType:         strings.TrimSpace(r.PostFormValue("schedule_type")),
		CronExpr:             strings.TrimSpace(r.PostFormValue("cron_expr")),
		Timezone:             strings.TrimSpace(r.PostFormValue("timezone")),
		Payload:              payload,
		MaxRetries:           maxRetries,
		AllowAsync:           parseLooseBool(r.PostFormValue("allow_async")),
		DispatchLeaseTTLSec:  dispatchTTL,
		AcceptedLeaseTTLSec:  acceptedTTL,
		AcceptedExpirePolicy: strings.TrimSpace(r.PostFormValue("accepted_expire_policy")),
		Status:               strings.TrimSpace(r.PostFormValue("status")),
	}, nil
}

// decodeJobDefinitionUpdateInput 解析任务定义更新请求，留空字段保持原值。
func decodeJobDefinitionUpdateInput(r *http.Request) (scheduler.UpdateJobDefinitionParams, error) {
	if isJSONContent(r) {
		var payload struct {
			Name                 string          `json:"name"`
			TargetPath           string          `json:"target_path"`
			HTTPMethod           string          `json:"http_method"`
			ScheduleType         string          `json:"schedule_type"`
			CronExpr             string          `json:"cron_expr"`
			Timezone             string          `json:"timezone"`
			Payload              json.RawMessage `json:"payload"`
			MaxRetries           *int            `json:"max_retries"`
			AllowAsync           *bool           `json:"allow_async"`
			DispatchLeaseTTLSec  int             `json:"dispatch_lease_ttl_sec"`
			AcceptedLeaseTTLSec  int             `json:"accepted_lease_ttl_sec"`
			AcceptedExpirePolicy string          `json:"accepted_expire_policy"`
			Status               string          `json:"status"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			return scheduler.UpdateJobDefinitionParams{}, err
		}
		var rawPayload []byte
		if len(payload.Payload) > 0 && string(payload.Payload) != "null" {
			rawPayload = payload.Payload
		}
		return scheduler.UpdateJobDefinitionParams{
			Name:                 payload.Name,
			TargetPath:           payload.TargetPath,
			HTTPMethod:           payload.HTTPMethod,
			ScheduleType:         payload.ScheduleType,
			CronExpr:             payload.CronExpr,
			Timezone:             payload.Timezone,
			Payload:              rawPayload,
			MaxRetries:           payload.MaxRetries,
			AllowAsync:           payload.AllowAsync,
			DispatchLeaseTTLSec:  payload.DispatchLeaseTTLSec,
			AcceptedLeaseTTLSec:  payload.AcceptedLeaseTTLSec,
			AcceptedExpirePolicy: payload.AcceptedExpirePolicy,
			Status:               payload.Status,
		}, nil
	}

	if err := r.ParseForm(); err != nil {
		return scheduler.UpdateJobDefinitionParams{}, err
	}
	var maxRetries *int
	if raw := strings.TrimSpace(r.PostFormValue("max_retries")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 0 {
			return scheduler.UpdateJobDefinitionParams{}, fmt.Errorf("无效的最大重试次数")
		}
		maxRetries = &parsed
	}
	var allowAsync *bool
	if raw := strings.TrimSpace(r.PostFormValue("allow_async")); raw != "" {
		parsed := parseLooseBool(raw)
		allowAsync = &parsed
	}
	dispatchTTL := 0
	if raw := strings.TrimSpace(r.PostFormValue("dispatch_lease_ttl_sec")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 {
			return scheduler.UpdateJobDefinitionParams{}, fmt.Errorf("无效的投递租约秒数")
		}
		dispatchTTL = parsed
	}
	acceptedTTL := 0
	if raw := strings.TrimSpace(r.PostFormValue("accepted_lease_ttl_sec")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 {
			return scheduler.UpdateJobDefinitionParams{}, fmt.Errorf("无效的受理租约秒数")
		}
		acceptedTTL = parsed
	}
	var payload []byte
	if raw := strings.TrimSpace(r.PostFormValue("payload")); raw != "" {
		payload = []byte(raw)
	}
	return scheduler.UpdateJobDefinitionParams{
		Name:                 strings.TrimSpace(r.PostFormValue("name")),
		TargetPath:           strings.TrimSpace(r.PostFormValue("target_path")),
		HTTPMethod:           strings.TrimSpace(r.PostFormValue("http_method")),
		ScheduleType:         strings.TrimSpace(r.PostFormValue("schedule_type")),
		CronExpr:             strings.TrimSpace(r.PostFormValue("cron_expr")),
		Timezone:             strings.TrimSpace(r.PostFormValue("timezone")),
		Payload:              payload,
		MaxRetries:           maxRetries,
		AllowAsync:           allowAsync,
		DispatchLeaseTTLSec:  dispatchTTL,
		AcceptedLeaseTTLSec:  acceptedTTL,
		AcceptedExpirePolicy: strings.TrimSpace(r.PostFormValue("accepted_expire_policy")),
		Status:               strings.TrimSpace(r.PostFormValue("status")),
	}, nil
}

func decodeManualTriggerInput(r *http.Request) (scheduler.CreateManualRunParams, error) {
	if isJSONContent(r) {
		var payload struct {
			IdempotencyKey string          `json:"idempotency_key"`
			Payload        json.RawMessage `json:"payload"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			return scheduler.CreateManualRunParams{}, err
		}
		var rawPayload []byte
		if len(payload.Payload) > 0 && string(payload.Payload) != "null" {
			rawPayload = payload.Payload
		}
		return scheduler.CreateManualRunParams{
			IdempotencyKey: strings.TrimSpace(payload.IdempotencyKey),
			Payload:        rawPayload,
		}, nil
	}
	if err := r.ParseForm(); err != nil {
		return scheduler.CreateManualRunParams{}, err
	}
	var payload []byte
	if raw := strings.TrimSpace(r.PostFormValue("payload")); raw != "" {
		payload = []byte(raw)
	}
	return scheduler.CreateManualRunParams{
		IdempotencyKey: strings.TrimSpace(r.PostFormValue("idempotency_key")),
		Payload:        payload,
	}, nil
}

func parseLooseBool(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "on", "yes":
		return true
	default:
		return false
	}
}
