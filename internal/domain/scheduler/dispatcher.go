package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/lize-y/x1ayu_job/internal/platform/observability"
	"github.com/lize-y/x1ayu_job/pkg/contract"
)

// DispatchStore 是下发器依赖的最小存储接口，按消费端需要定义以便单测替换。
type DispatchStore interface {
	ClaimDueRuns(ctx context.Context, limit int, defaultDispatchLease time.Duration) ([]ClaimedRun, error)
	GetEndpointByProjectID(ctx context.Context, projectID string) (ProjectEndpoint, error)
	GetJobDefinition(ctx context.Context, projectID, jobKey string) (JobDefinition, error)
	RecordAttempt(ctx context.Context, rec AttemptRecord) error
	CompleteSyncSuccess(ctx context.Context, runID string, attempt, httpStatus int, finishedAt time.Time) error
	MarkAccepted(ctx context.Context, runID string, attempt, httpStatus int, callbackTokenHash string, leaseTTL time.Duration) error
	ScheduleRetry(ctx context.Context, runID string, attempt, httpStatus int, lastError string, retryDelay time.Duration) error
	MarkDead(ctx context.Context, runID string, attempt, httpStatus int, lastError string, finishedAt time.Time) error
}

// DispatcherConfig 表示 HTTP 下发器构造配置。
type DispatcherConfig struct {
	// Store 为必填的存储实现，通常传入 *Store。
	Store DispatchStore
	// Client 为可选 HTTP 客户端；为 nil 时使用无全局超时的默认客户端，由单次请求 context 控制预算。
	Client *http.Client
	// Logger 为结构化日志器，为 nil 时使用 slog.Default()。
	Logger *slog.Logger
	// CallbackBaseURL 为调度中心回调入口前缀，例如 http://127.0.0.1:8080/api/v1/callbacks/runs。
	CallbackBaseURL string
	// Now 为时间基准函数，为 nil 时使用 time.Now。
	Now func() time.Time
	// Backoff 为失败重试退避策略，零值字段使用默认策略。
	Backoff BackoffPolicy
	// Metrics 为可选指标采集器；为 nil 时不采集投递指标。
	Metrics MetricsRecorder
	// NowDuration 为测试可选的耗时测量注入点，返回自 requestStart 以来的耗时。
	// 为 nil 时使用 time.Since；生产环境无需设置。
	NowDuration func(start time.Time) time.Duration
}

// Dispatcher 负责按契约签名并下发已抢占的 job_runs，再依据状态码推进状态机。
type Dispatcher struct {
	store           DispatchStore
	client          *http.Client
	logger          *slog.Logger
	callbackBaseURL string
	now             func() time.Time
	nowDuration     func(start time.Time) time.Duration
	backoff         BackoffPolicy
	metrics         MetricsRecorder
}

// NewDispatcher 校验配置并创建 HTTP 下发器。
func NewDispatcher(cfg DispatcherConfig) (*Dispatcher, error) {
	if cfg.Store == nil {
		return nil, errors.New("scheduler: Dispatcher 缺少 Store")
	}
	client := cfg.Client
	if client == nil {
		client = &http.Client{}
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	durationFn := cfg.NowDuration
	if durationFn == nil {
		durationFn = time.Since
	}
	return &Dispatcher{
		store:           cfg.Store,
		client:          client,
		logger:          logger,
		callbackBaseURL: strings.TrimSpace(cfg.CallbackBaseURL),
		now:             nowFn,
		nowDuration:     durationFn,
		backoff:         cfg.Backoff.normalized(),
		metrics:         cfg.Metrics,
	}, nil
}

// observeDispatch 在配置了指标采集器时记录一次投递的状态、HTTP 状态码与耗时。
func (d *Dispatcher) observeDispatch(status string, httpStatus int, duration time.Duration) {
	if d == nil || d.metrics == nil {
		return
	}
	d.metrics.ObserveDispatch(status, httpStatus, duration)
}

// DispatchDue 抢占一批到期任务并逐条下发；单条内部存储异常不会中断本批次其余任务。
func (d *Dispatcher) DispatchDue(ctx context.Context, limit int, defaultDispatchLease time.Duration) (int, error) {
	runs, err := d.store.ClaimDueRuns(ctx, limit, defaultDispatchLease)
	if err != nil {
		return 0, err
	}
	processed := 0
	var errs []error
	for i := range runs {
		if dispatchErr := d.Dispatch(ctx, runs[i]); dispatchErr != nil {
			errs = append(errs, dispatchErr)
			continue
		}
		processed++
	}
	return processed, errors.Join(errs...)
}

// Dispatch 对单条已抢占的执行记录执行一次契约签名 HTTP 投递并推进状态机。
func (d *Dispatcher) Dispatch(ctx context.Context, run ClaimedRun) error {
	traceID := strings.TrimSpace(run.TraceID)
	if traceID == "" {
		traceID = strings.TrimSpace(observability.TraceIDFromContext(ctx))
	}
	if traceID == "" {
		traceID = observability.NewTraceID()
	}
	log := d.logger.With(
		slog.String("trace_id", traceID),
		slog.String("project_id", run.ProjectID),
		slog.String("job_key", run.JobKey),
		slog.String("run_id", run.RunID),
		slog.Int("attempt", run.Attempt),
	)

	startNow := d.now().UTC()
	endpoint, err := d.store.GetEndpointByProjectID(ctx, run.ProjectID)
	if err != nil {
		return d.deadBeforeDispatch(ctx, log, run, "加载接入点配置失败", startNow)
	}
	if endpoint.Status != EndpointStatusActive {
		return d.deadBeforeDispatch(ctx, log, run, "接入点未启用", startNow)
	}
	if endpoint.ActiveKeyID == "" || endpoint.ActiveSecret == "" {
		return d.deadBeforeDispatch(ctx, log, run, "接入点签名密钥未配置", startNow)
	}

	jobDef, err := d.store.GetJobDefinition(ctx, run.ProjectID, run.JobKey)
	if err != nil {
		return d.deadBeforeDispatch(ctx, log, run, "加载任务定义失败", startNow)
	}

	targetURL, err := buildTargetURL(endpoint.BaseURL, jobDef.TargetPath)
	if err != nil {
		return d.deadBeforeDispatch(ctx, log, run, "目标地址配置非法", startNow)
	}
	method := strings.ToUpper(strings.TrimSpace(jobDef.HTTPMethod))
	if method == "" {
		method = HTTPMethodPost
	}
	if method != HTTPMethodPost && method != HTTPMethodPut {
		return d.deadBeforeDispatch(ctx, log, run, "任务 HTTP 方法非法", startNow)
	}

	payload := run.Payload
	if len(payload) == 0 {
		payload = []byte("{}")
	}
	if !json.Valid(payload) {
		return d.deadBeforeDispatch(ctx, log, run, "任务 payload 不是合法 JSON", startNow)
	}

	callbackURL := ""
	callbackToken := ""
	callbackTokenHash := ""
	if jobDef.AllowAsync {
		callbackURL = d.callbackURL(run.RunID)
		if callbackURL == "" {
			return d.deadBeforeDispatch(ctx, log, run, "异步任务未配置回调地址前缀", startNow)
		}
		token, tokenErr := NewRandomToken(32)
		if tokenErr != nil {
			log.ErrorContext(ctx, "生成回调令牌失败", slog.String("error", tokenErr.Error()))
			return tokenErr
		}
		callbackToken = token
		callbackTokenHash = HashCallbackToken(token)
	}

	triggerReq := contract.TriggerRequest{
		RunID:          run.RunID,
		ProjectID:      run.ProjectID,
		JobKey:         run.JobKey,
		Attempt:        run.Attempt,
		IdempotencyKey: run.IdempotencyKey,
		ScheduledAt:    run.ScheduledAt.UTC(),
		Replay:         run.IsReplay,
		Payload:        json.RawMessage(payload),
	}
	body, err := json.Marshal(triggerReq)
	if err != nil {
		return fmt.Errorf("scheduler: 序列化触发请求失败: %w", err)
	}

	nonce, err := NewRandomToken(16)
	if err != nil {
		return err
	}
	timestamp := strconv.FormatInt(startNow.Unix(), 10)

	dispatchLeaseTTL := run.DispatchLeaseTTL
	if dispatchLeaseTTL <= 0 {
		dispatchLeaseTTL = DefaultDispatchLeaseTTL
	}
	configuredTimeout := time.Duration(endpoint.HTTPTimeoutMS) * time.Millisecond
	effectiveTimeout := EffectiveHTTPTimeout(configuredTimeout, dispatchLeaseTTL)

	reqCtx, cancel := context.WithTimeout(ctx, effectiveTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, method, targetURL, bytes.NewReader(body))
	if err != nil {
		return d.deadBeforeDispatch(ctx, log, run, "构造 HTTP 请求失败", startNow)
	}
	req.Header.Set(contract.HeaderContentType, contract.ContentTypeJSON)
	req.Header.Set(contract.HeaderProjectID, run.ProjectID)
	req.Header.Set(contract.HeaderKeyID, endpoint.ActiveKeyID)
	req.Header.Set(contract.HeaderTimestamp, timestamp)
	req.Header.Set(contract.HeaderNonce, nonce)
	req.Header.Set(contract.HeaderRunID, run.RunID)
	req.Header.Set(contract.HeaderAttempt, strconv.Itoa(run.Attempt))
	req.Header.Set(contract.HeaderIdempotencyKey, run.IdempotencyKey)
	req.Header.Set(contract.HeaderTraceID, traceID)
	req.Header.Set(contract.HeaderReplay, strconv.FormatBool(run.IsReplay))
	if jobDef.AllowAsync {
		req.Header.Set(contract.HeaderCallbackURL, callbackURL)
		req.Header.Set(contract.HeaderCallbackToken, callbackToken)
	}

	signingInput := contract.SignInput{
		Method:    method,
		Path:      req.URL.RequestURI(),
		ProjectID: run.ProjectID,
		KeyID:     endpoint.ActiveKeyID,
		Timestamp: timestamp,
		Nonce:     nonce,
		RunID:     run.RunID,
		Attempt:   strconv.Itoa(run.Attempt),
		Body:      body,
	}
	req.Header.Set(contract.HeaderSignature, contract.Sign(endpoint.ActiveSecret, signingInput))

	requestStart := time.Now()
	resp, err := d.client.Do(req)
	reqDuration := d.nowDuration(requestStart)
	durationMS := reqDuration.Milliseconds()
	if err != nil {
		if ctx.Err() != nil {
			d.observeDispatch(AttemptOutcomeRetryableErr, 0, reqDuration)
			return fmt.Errorf("scheduler: 下发被取消: %w", ctx.Err())
		}
		errorMessage := truncateUTF8(err.Error(), MaxErrorBytes)
		finishedAt := d.now().UTC()
		if recordErr := d.store.RecordAttempt(ctx, AttemptRecord{
			RunID:        run.RunID,
			Attempt:      run.Attempt,
			Outcome:      AttemptOutcomeRetryableErr,
			HTTPStatus:   0,
			DurationMS:   durationMS,
			ErrorMessage: errorMessage,
			DispatchedAt: startNow,
		}); recordErr != nil {
			log.ErrorContext(ctx, "记录网络失败投递留痕失败", slog.String("error", recordErr.Error()))
			return recordErr
		}
		log.WarnContext(ctx, "HTTP 下发网络异常", slog.String("error", errorMessage))
		return d.handleRetryableFailure(ctx, log, run, 0, errorMessage, "", finishedAt, reqDuration)
	}

	bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, 2*MaxResponseSummaryBytes))
	closeErr := resp.Body.Close()
	if closeErr != nil {
		log.WarnContext(ctx, "关闭下游响应体失败", slog.String("error", closeErr.Error()))
	}
	if readErr != nil {
		if ctx.Err() != nil {
			d.observeDispatch(AttemptOutcomeRetryableErr, resp.StatusCode, reqDuration)
			return fmt.Errorf("scheduler: 下发被取消: %w", ctx.Err())
		}
		errorMessage := truncateUTF8(readErr.Error(), MaxErrorBytes)
		finishedAt := d.now().UTC()
		if recordErr := d.store.RecordAttempt(ctx, AttemptRecord{
			RunID:        run.RunID,
			Attempt:      run.Attempt,
			Outcome:      AttemptOutcomeRetryableErr,
			HTTPStatus:   resp.StatusCode,
			DurationMS:   durationMS,
			ErrorMessage: errorMessage,
			DispatchedAt: startNow,
		}); recordErr != nil {
			log.ErrorContext(ctx, "记录响应读取失败投递留痕失败", slog.String("error", recordErr.Error()))
			return recordErr
		}
		log.WarnContext(ctx, "读取下游响应体失败", slog.Int("http_status", resp.StatusCode), slog.String("error", errorMessage))
		return d.handleRetryableFailure(ctx, log, run, resp.StatusCode, errorMessage, "", finishedAt, reqDuration)
	}

	summary := truncateUTF8(string(bodyBytes), MaxResponseSummaryBytes)
	finishedAt := d.now().UTC()
	class := contract.ClassifyHTTPStatus(resp.StatusCode)
	outcome := outcomeForStatusClass(class, jobDef.AllowAsync)
	errorMessage := ""
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
		errorMessage = fmt.Sprintf("http status %d", resp.StatusCode)
	}
	if recordErr := d.store.RecordAttempt(ctx, AttemptRecord{
		RunID:           run.RunID,
		Attempt:         run.Attempt,
		Outcome:         outcome,
		HTTPStatus:      resp.StatusCode,
		DurationMS:      durationMS,
		ResponseSummary: summary,
		ErrorMessage:    errorMessage,
		DispatchedAt:    startNow,
	}); recordErr != nil {
		log.ErrorContext(ctx, "记录投递留痕失败", slog.String("error", recordErr.Error()))
		return recordErr
	}

	switch class {
	case contract.StatusSyncSuccess:
		if err := d.store.CompleteSyncSuccess(ctx, run.RunID, run.Attempt, resp.StatusCode, finishedAt); err != nil {
			log.ErrorContext(ctx, "推进同步成功状态失败", slog.Int("http_status", resp.StatusCode), slog.String("error", err.Error()))
			return err
		}
		d.observeDispatch(RunStatusSucceeded, resp.StatusCode, reqDuration)
		log.InfoContext(ctx, "投递成功", slog.Int("http_status", resp.StatusCode), slog.Int64("duration_ms", durationMS))
		return nil
	case contract.StatusAsyncAccepted:
		if !jobDef.AllowAsync {
			return d.markDead(ctx, log, run, resp.StatusCode, "任务未启用异步模式却收到 202", finishedAt, reqDuration)
		}
		acceptedTTL := time.Duration(jobDef.AcceptedLeaseTTLSec) * time.Second
		if acceptedTTL <= 0 {
			acceptedTTL = DefaultAcceptedLeaseTTL
		}
		if err := d.store.MarkAccepted(ctx, run.RunID, run.Attempt, resp.StatusCode, callbackTokenHash, acceptedTTL); err != nil {
			log.ErrorContext(ctx, "推进异步受理状态失败", slog.Int("http_status", resp.StatusCode), slog.String("error", err.Error()))
			return err
		}
		d.observeDispatch(RunStatusAccepted, resp.StatusCode, reqDuration)
		log.InfoContext(ctx, "异步任务已受理，等待业务回调",
			slog.Int("http_status", resp.StatusCode),
			slog.Duration("accepted_lease_ttl", acceptedTTL),
			slog.Int64("duration_ms", durationMS),
		)
		return nil
	case contract.StatusRateLimited:
		retryAfter := strings.TrimSpace(resp.Header.Get(contract.HeaderRetryAfter))
		return d.handleRetryableFailure(ctx, log, run, resp.StatusCode, errorMessage, retryAfter, finishedAt, reqDuration)
	case contract.StatusServerError:
		return d.handleRetryableFailure(ctx, log, run, resp.StatusCode, errorMessage, "", finishedAt, reqDuration)
	case contract.StatusClientError, contract.StatusUnexpected:
		return d.markDead(ctx, log, run, resp.StatusCode, errorMessage, finishedAt, reqDuration)
	default:
		return d.markDead(ctx, log, run, resp.StatusCode, errorMessage, finishedAt, reqDuration)
	}
}

func (d *Dispatcher) handleRetryableFailure(
	ctx context.Context,
	log *slog.Logger,
	run ClaimedRun,
	httpStatus int,
	errorMessage, retryAfter string,
	finishedAt time.Time,
	duration time.Duration,
) error {
	if run.Attempt < run.MaxRetries {
		delay := NextRetryDelay(run.Attempt, d.backoff, retryAfter, finishedAt)
		if err := d.store.ScheduleRetry(ctx, run.RunID, run.Attempt, httpStatus, errorMessage, delay); err != nil {
			log.ErrorContext(ctx, "安排退避重试失败", slog.Int("http_status", httpStatus), slog.String("error", err.Error()))
			return err
		}
		d.observeDispatch(RunStatusRetryWait, httpStatus, duration)
		log.WarnContext(ctx, "投递失败，已安排退避重试",
			slog.Int("http_status", httpStatus),
			slog.Duration("retry_delay", delay),
		)
		return nil
	}
	return d.markDead(ctx, log, run, httpStatus, errorMessage, finishedAt, duration)
}

func (d *Dispatcher) markDead(
	ctx context.Context,
	log *slog.Logger,
	run ClaimedRun,
	httpStatus int,
	errorMessage string,
	finishedAt time.Time,
	duration time.Duration,
) error {
	if err := d.store.MarkDead(ctx, run.RunID, run.Attempt, httpStatus, errorMessage, finishedAt); err != nil {
		log.ErrorContext(ctx, "推进死信状态失败", slog.Int("http_status", httpStatus), slog.String("error", err.Error()))
		return err
	}
	d.observeDispatch(RunStatusDead, httpStatus, duration)
	log.ErrorContext(ctx, "投递失败且不可重试或已达最大尝试次数，已转入 DEAD",
		slog.Int("http_status", httpStatus),
		slog.String("error", errorMessage),
	)
	return nil
}

func (d *Dispatcher) deadBeforeDispatch(ctx context.Context, log *slog.Logger, run ClaimedRun, message string, now time.Time) error {
	if err := d.store.RecordAttempt(ctx, AttemptRecord{
		RunID:        run.RunID,
		Attempt:      run.Attempt,
		Outcome:      AttemptOutcomePermanentErr,
		HTTPStatus:   0,
		DurationMS:   0,
		ErrorMessage: message,
		DispatchedAt: now,
	}); err != nil {
		log.ErrorContext(ctx, "记录投递前失败留痕失败", slog.String("error", err.Error()))
		return err
	}
	return d.markDead(ctx, log, run, 0, message, now, 0)
}

func outcomeForStatusClass(class contract.HTTPStatusClass, allowAsync bool) string {
	switch class {
	case contract.StatusSyncSuccess:
		return AttemptOutcomeSucceeded
	case contract.StatusAsyncAccepted:
		if allowAsync {
			return AttemptOutcomeAccepted202
		}
		return AttemptOutcomePermanentErr
	case contract.StatusRateLimited, contract.StatusServerError:
		return AttemptOutcomeRetryableErr
	default:
		return AttemptOutcomePermanentErr
	}
}

func (d *Dispatcher) callbackURL(runID string) string {
	base := strings.TrimSpace(d.callbackBaseURL)
	if base == "" {
		return ""
	}
	return strings.TrimRight(base, "/") + "/" + url.PathEscape(runID)
}

func buildTargetURL(baseURL, targetPath string) (string, error) {
	base := strings.TrimSpace(baseURL)
	target := strings.TrimSpace(targetPath)
	if base == "" || target == "" {
		return "", errors.New("scheduler: base_url 或 target_path 不能为空")
	}
	return strings.TrimRight(base, "/") + "/" + strings.TrimLeft(target, "/"), nil
}
