// Command mock-gateway 是基于 pkg/jobsdk 的模拟业务网关，用于本地联调与故障演练。
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lize-y/x1ayu_job/pkg/contract"
	"github.com/lize-y/x1ayu_job/pkg/jobsdk"
)

const (
	defaultAddr         = ":8090"
	defaultProjectID    = "order-center"
	defaultActiveKeyID  = "k_202612_v1"
	defaultActiveSecret = "mock-active-secret"
	defaultAsyncDelayMS = 200
	defaultSlowDelayMS  = 5000
	maxMockDelayMillis  = 600000
	defaultCallbackTime = 10 * time.Second
	readHeaderTimeout   = 5 * time.Second
	httpReadTimeout     = 15 * time.Second
	httpWriteTimeout    = 60 * time.Second
	httpIdleTimeout     = 60 * time.Second
	gracefulStopTimeout = 10 * time.Second
)

type gatewayConfig struct {
	HTTPAddr        string
	ProjectID       string
	ActiveKeyID     string
	ActiveSecret    string
	SecondaryKeyID  string
	SecondarySecret string
}

func loadConfigFromEnv() gatewayConfig {
	return gatewayConfig{
		HTTPAddr:        envOrDefault("MOCK_GATEWAY_ADDR", defaultAddr),
		ProjectID:       envOrDefault("MOCK_PROJECT_ID", defaultProjectID),
		ActiveKeyID:     envOrDefault("MOCK_ACTIVE_KEY_ID", defaultActiveKeyID),
		ActiveSecret:    envOrDefault("MOCK_ACTIVE_SECRET", defaultActiveSecret),
		SecondaryKeyID:  strings.TrimSpace(os.Getenv("MOCK_SECONDARY_KEY_ID")),
		SecondarySecret: os.Getenv("MOCK_SECONDARY_SECRET"),
	}
}

func envOrDefault(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}

type gateway struct {
	cfg            gatewayConfig
	logger         *slog.Logger
	callbackClient *jobsdk.CallbackClient
	stopCh         chan struct{}
	callbackWG     sync.WaitGroup
}

func main() {
	if err := run(); err != nil {
		slog.Error("mock-gateway 退出异常", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func run() error {
	cfg := loadConfigFromEnv()
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	gw := &gateway{
		cfg:            cfg,
		logger:         logger,
		callbackClient: jobsdk.NewCallbackClient(nil),
		stopCh:         make(chan struct{}),
	}

	verifyCfg := jobsdk.VerifyConfig{
		ProjectID:       cfg.ProjectID,
		ActiveKeyID:     cfg.ActiveKeyID,
		ActiveSecret:    cfg.ActiveSecret,
		SecondaryKeyID:  cfg.SecondaryKeyID,
		SecondarySecret: cfg.SecondarySecret,
		NonceStore:      jobsdk.NewMemoryNonceStore(),
		NonceTTL:        contract.DefaultNonceTTL,
	}
	protected := jobsdk.VerifyMiddleware(verifyCfg)(http.HandlerFunc(gw.handleJobs))

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		jobsdk.WriteOK(w, "ok", map[string]any{"service": "mock-gateway"})
	})
	mux.Handle("/jobs", protected)
	mux.Handle("/jobs/", protected)

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           mux,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       httpReadTimeout,
		WriteTimeout:      httpWriteTimeout,
		IdleTimeout:       httpIdleTimeout,
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.ListenAndServe()
	}()

	logger.Info("mock-gateway 启动",
		slog.String("http_addr", cfg.HTTPAddr),
		slog.String("project_id", cfg.ProjectID),
		slog.String("active_key_id", cfg.ActiveKeyID),
		slog.Bool("secondary_key_enabled", cfg.SecondaryKeyID != "" && cfg.SecondarySecret != ""),
	)

	select {
	case serveErr := <-errCh:
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			return fmt.Errorf("mock-gateway: HTTP 服务异常退出: %w", serveErr)
		}
		return nil
	case <-ctx.Done():
		logger.Info("mock-gateway 收到停机信号，开始优雅停机")
		close(gw.stopCh)
		shutdownCtx, cancel := context.WithTimeout(context.Background(), gracefulStopTimeout)
		defer cancel()
		if shutdownErr := srv.Shutdown(shutdownCtx); shutdownErr != nil {
			return fmt.Errorf("mock-gateway: 优雅停机失败: %w", shutdownErr)
		}
		if serveErr := <-errCh; serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			return fmt.Errorf("mock-gateway: HTTP 服务关闭异常: %w", serveErr)
		}
		gw.callbackWG.Wait()
		logger.Info("mock-gateway 已停止")
		return nil
	}
}

func (g *gateway) handleJobs(w http.ResponseWriter, r *http.Request) {
	mode := strings.TrimSpace(r.URL.Query().Get("mode"))
	if mode == "" {
		pathMode := strings.Trim(strings.TrimPrefix(r.URL.Path, "/jobs"), "/")
		if pathMode != "" {
			mode = pathMode
		}
	}
	switch mode {
	case "ok":
		g.handleOK(w, r)
	case "async":
		g.handleAsync(w, r)
	case "bad-request":
		jobsdk.WriteError(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, "mock bad request")
	case "rate-limit":
		g.handleRateLimit(w, r)
	case "error":
		jobsdk.WriteError(w, http.StatusInternalServerError, contract.ErrorCodeInternalError, "mock downstream error")
	case "slow":
		g.handleSlow(w, r)
	default:
		jobsdk.WriteError(w, http.StatusNotFound, contract.ErrorCodeNotFound, "unknown mock mode")
	}
}

func (g *gateway) handleOK(w http.ResponseWriter, r *http.Request) {
	info, ok := jobsdk.TriggerFromContext(r.Context())
	if !ok {
		jobsdk.WriteError(w, http.StatusInternalServerError, contract.ErrorCodeInternalError, "missing trigger context")
		return
	}
	g.logger.InfoContext(r.Context(), "mock-gateway 同步执行成功",
		slog.String("trace_id", info.TraceID),
		slog.String("run_id", info.Request.RunID),
		slog.Int("attempt", info.Request.Attempt),
	)
	jobsdk.WriteOK(w, "mock sync job succeeded", map[string]any{
		"run_id":  info.Request.RunID,
		"attempt": info.Request.Attempt,
	})
}

func (g *gateway) handleAsync(w http.ResponseWriter, r *http.Request) {
	info, ok := jobsdk.TriggerFromContext(r.Context())
	if !ok {
		jobsdk.WriteError(w, http.StatusInternalServerError, contract.ErrorCodeInternalError, "missing trigger context")
		return
	}

	delay, err := parseDelay(r, []string{"delay_ms", "callback_delay_ms"}, defaultAsyncDelayMS)
	if err != nil {
		jobsdk.WriteError(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, err.Error())
		return
	}
	callbackAttempt, err := parseCallbackAttempt(r, info.Request.Attempt)
	if err != nil {
		jobsdk.WriteError(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, err.Error())
		return
	}
	callbackReq, err := parseCallbackRequest(r, info.Request.RunID, callbackAttempt)
	if err != nil {
		jobsdk.WriteError(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, err.Error())
		return
	}

	jobsdk.WriteAccepted(w, "accepted for async processing", map[string]any{
		"run_id":            info.Request.RunID,
		"callback_attempt":  callbackAttempt,
		"callback_delay_ms": delay.Milliseconds(),
	})

	callbackURL := strings.TrimSpace(info.CallbackURL)
	callbackToken := strings.TrimSpace(info.CallbackToken)
	if callbackURL == "" || callbackToken == "" {
		g.logger.WarnContext(r.Context(), "mock-gateway 未收到完整回调元信息，跳过异步回调",
			slog.String("trace_id", info.TraceID),
			slog.String("run_id", info.Request.RunID),
			slog.Int("attempt", info.Request.Attempt),
		)
		return
	}

	projectID := info.Request.ProjectID
	traceID := info.TraceID
	g.callbackWG.Add(1)
	go g.deliverCallback(context.WithoutCancel(r.Context()), delay, callbackURL, projectID, callbackToken, traceID, callbackReq)
}

func (g *gateway) deliverCallback(
	ctx context.Context,
	delay time.Duration,
	callbackURL, projectID, callbackToken, traceID string,
	callbackReq contract.CallbackRequest,
) {
	defer g.callbackWG.Done()

	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		return
	case <-g.stopCh:
		return
	}

	reportCtx, cancelReport := context.WithTimeout(ctx, defaultCallbackTime)
	defer cancelReport()
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		select {
		case <-g.stopCh:
			cancelReport()
		case <-reportCtx.Done():
		}
	}()

	reportErr := g.callbackClient.Report(reportCtx, callbackURL, projectID, callbackToken, traceID, callbackReq)
	cancelReport()
	<-watcherDone
	if reportErr != nil {
		g.logger.WarnContext(reportCtx, "mock-gateway 异步回调发送失败",
			slog.String("trace_id", traceID),
			slog.String("run_id", callbackReq.RunID),
			slog.Int("attempt", callbackReq.Attempt),
			slog.String("error", reportErr.Error()),
		)
		return
	}
	g.logger.InfoContext(reportCtx, "mock-gateway 异步回调已发送",
		slog.String("trace_id", traceID),
		slog.String("run_id", callbackReq.RunID),
		slog.Int("attempt", callbackReq.Attempt),
		slog.String("status", callbackReq.Status),
	)
}

func (g *gateway) handleRateLimit(w http.ResponseWriter, r *http.Request) {
	retryAfter := strings.TrimSpace(r.URL.Query().Get("retry_after"))
	if retryAfter == "" {
		retryAfter = "1"
	}
	w.Header().Set(contract.HeaderRetryAfter, retryAfter)
	jobsdk.WriteError(w, http.StatusTooManyRequests, contract.ErrorCodeRateLimited, "mock rate limited")
}

func (g *gateway) handleSlow(w http.ResponseWriter, r *http.Request) {
	info, ok := jobsdk.TriggerFromContext(r.Context())
	if !ok {
		jobsdk.WriteError(w, http.StatusInternalServerError, contract.ErrorCodeInternalError, "missing trigger context")
		return
	}
	delay, err := parseDelay(r, []string{"delay_ms"}, defaultSlowDelayMS)
	if err != nil {
		jobsdk.WriteError(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, err.Error())
		return
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-r.Context().Done():
		return
	}
	g.logger.InfoContext(r.Context(), "mock-gateway 慢响应执行成功",
		slog.String("trace_id", info.TraceID),
		slog.String("run_id", info.Request.RunID),
		slog.Int("attempt", info.Request.Attempt),
		slog.Duration("delay", delay),
	)
	jobsdk.WriteOK(w, "mock slow job completed", map[string]any{
		"run_id":   info.Request.RunID,
		"attempt":  info.Request.Attempt,
		"delay_ms": delay.Milliseconds(),
	})
}

func parseDelay(r *http.Request, keys []string, fallbackMS int) (time.Duration, error) {
	query := r.URL.Query()
	raw := ""
	for _, key := range keys {
		if value := strings.TrimSpace(query.Get(key)); value != "" {
			raw = value
			break
		}
	}
	if raw == "" {
		return time.Duration(fallbackMS) * time.Millisecond, nil
	}
	ms, err := strconv.Atoi(raw)
	if err != nil || ms < 0 || ms > maxMockDelayMillis {
		return 0, fmt.Errorf("delay_ms 必须为 0 到 %d 之间的整数", maxMockDelayMillis)
	}
	return time.Duration(ms) * time.Millisecond, nil
}

func parseCallbackAttempt(r *http.Request, currentAttempt int) (int, error) {
	query := r.URL.Query()
	if raw := strings.TrimSpace(query.Get("callback_attempt")); raw != "" {
		attempt, err := strconv.Atoi(raw)
		if err != nil || attempt <= 0 {
			return 0, errors.New("callback_attempt 必须为正整数")
		}
		return attempt, nil
	}
	if raw := strings.TrimSpace(query.Get("stale_attempt")); raw != "" {
		stale, err := strconv.ParseBool(raw)
		if err != nil {
			return 0, errors.New("stale_attempt 必须为布尔值")
		}
		if stale {
			if currentAttempt > 1 {
				return currentAttempt - 1, nil
			}
			return currentAttempt, nil
		}
	}
	return currentAttempt, nil
}

func parseCallbackRequest(r *http.Request, runID string, attempt int) (contract.CallbackRequest, error) {
	query := r.URL.Query()
	status := strings.ToUpper(strings.TrimSpace(query.Get("status")))
	if status == "" {
		status = contract.CallbackStatusSucceeded
	}
	if status != contract.CallbackStatusSucceeded && status != contract.CallbackStatusFailed {
		return contract.CallbackRequest{}, errors.New("status 仅允许 SUCCEEDED 或 FAILED")
	}

	req := contract.CallbackRequest{
		RunID:   runID,
		Attempt: attempt,
		Status:  status,
		Code:    contract.ResponseCodeOK,
		Message: "mock async job completed",
	}
	if status == contract.CallbackStatusFailed {
		req.Code = contract.ErrorCodeInternalError
		req.Message = "mock async job failed"
		retryable := true
		if raw := strings.TrimSpace(query.Get("retryable")); raw != "" {
			parsed, err := strconv.ParseBool(raw)
			if err != nil {
				return contract.CallbackRequest{}, errors.New("retryable 必须为布尔值")
			}
			retryable = parsed
		}
		req.Retryable = &retryable
	}
	return req, nil
}
