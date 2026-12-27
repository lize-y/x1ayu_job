package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/lize-y/x1ayu_job/pkg/contract"
	"github.com/lize-y/x1ayu_job/pkg/jobsdk"
)

// gatewayMode 表示可控下游网关当前的响应模式。
type gatewayMode string

const (
	// gatewayModeOK 表示同步返回 200 OK。
	gatewayModeOK gatewayMode = "200"
	// gatewayModeAsync 表示返回 202 Accepted 并在后台按任务回调或心跳策略执行。
	gatewayModeAsync gatewayMode = "202"
	// gatewayModeError 表示返回 500 Internal Server Error，用于模拟下游雪崩。
	gatewayModeError gatewayMode = "500"
)

// callbackBehavior 表示网关收到一次触发后对异步任务的回调行为。
type callbackBehavior struct {
	// doCallback 为 true 时按 callbackDelay 延迟后发送回调。
	doCallback bool
	// callbackDelay 为回调前等待的时长。
	callbackDelay time.Duration
	// callbackStatus 为回调的 status 字段（SUCCEEDED / FAILED）。
	callbackStatus string
	// callbackAttemptOverride 非 0 时使用该 attempt 发送回调，用于模拟旧 attempt 迟到回调。
	callbackAttemptOverride int
	// heartbeatCount 为回调前通过 pkg/jobsdk.CallbackClient.ExtendLease 发送的心跳次数。
	heartbeatCount int
	// heartbeatInterval 为相邻两次心跳之间的间隔。
	heartbeatInterval time.Duration
	// progressMessage 为心跳携带的进度描述。
	progressMessage string
}

// defaultAsyncBehavior 为未显式配置时默认的异步回调行为：短延迟后回调 SUCCEEDED。
func defaultAsyncBehavior() callbackBehavior {
	return callbackBehavior{
		doCallback:     true,
		callbackDelay:  50 * time.Millisecond,
		callbackStatus: contract.CallbackStatusSucceeded,
	}
}

// controlledGateway 是基于 pkg/jobsdk 的可控下游网关：
// 通过 jobsdk.VerifyMiddleware 验签，按当前模式返回 200 / 202 / 500，并精确统计每个
// idempotency_key 的收包次数，用于断言零双发。
type controlledGateway struct {
	projectID string
	url       string
	server    *http.Server
	logger    *slog.Logger
	callback  *jobsdk.CallbackClient
	stopCh    chan struct{}
	wg        sync.WaitGroup

	mu               sync.Mutex
	mode             gatewayMode
	behavior         callbackBehavior
	nextBehavior     *callbackBehavior
	perKeyCounts     map[string]int
	seenTraceIDs     map[string]string
	seenReplay       map[string]bool
	noCallbackRunIDs map[string]bool
	callbackTokens   map[string]string
	heartbeatCounts  map[string]int
	receivedTotal    int
}

// startControlledGateway 在本地随机端口启动可控下游网关。
func startControlledGateway(ctx context.Context, projectID, keyID, secret string, logger *slog.Logger) (*controlledGateway, error) {
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("drill: 监听可控下游网关端口失败: %w", err)
	}

	gw := &controlledGateway{
		projectID:        projectID,
		url:              "http://" + listener.Addr().String(),
		logger:           logger,
		callback:         jobsdk.NewCallbackClient(nil),
		stopCh:           make(chan struct{}),
		mode:             gatewayModeOK,
		behavior:         defaultAsyncBehavior(),
		perKeyCounts:     make(map[string]int),
		seenTraceIDs:     make(map[string]string),
		seenReplay:       make(map[string]bool),
		noCallbackRunIDs: make(map[string]bool),
		callbackTokens:   make(map[string]string),
		heartbeatCounts:  make(map[string]int),
	}

	verifyCfg := jobsdk.VerifyConfig{
		ProjectID:    projectID,
		ActiveKeyID:  keyID,
		ActiveSecret: secret,
		NonceStore:   jobsdk.NewMemoryNonceStore(),
		NonceTTL:     contract.DefaultNonceTTL,
	}
	mux := http.NewServeMux()
	mux.Handle("/jobs", jobsdk.VerifyMiddleware(verifyCfg)(http.HandlerFunc(gw.handleJob)))
	mux.Handle("/jobs/", jobsdk.VerifyMiddleware(verifyCfg)(http.HandlerFunc(gw.handleJob)))

	gw.server = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	go func() {
		if serveErr := gw.server.Serve(listener); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			logger.Error("drill 可控下游网关异常退出", slog.String("error", serveErr.Error()))
		}
	}()
	return gw, nil
}

// Close 停止接收触发并等待所有异步回调协程退出。
func (g *controlledGateway) Close(ctx context.Context) error {
	if g == nil {
		return nil
	}
	select {
	case <-g.stopCh:
	default:
		close(g.stopCh)
	}
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), gracefulStopTimeout)
	defer cancel()
	err := g.server.Shutdown(shutdownCtx)
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		// 优雅停机超时（如空闲 keep-alive 连接未及时释放）时强制关闭本地端口，
		// 避免演练在全部断言已通过后因收尾噪声失败；所有回调协程仍由 stopCh 保证退出。
		if closeErr := g.server.Close(); closeErr != nil && !errors.Is(closeErr, http.ErrServerClosed) {
			return fmt.Errorf("drill: 关闭可控下游网关失败: %w", closeErr)
		}
	}
	g.wg.Wait()
	return nil
}

// SetMode 切换网关响应模式；切换到 200 或 500 时清空待生效的异步行为覆盖。
func (g *controlledGateway) SetMode(mode gatewayMode) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.mode = mode
	if mode != gatewayModeAsync {
		g.nextBehavior = nil
	}
	g.behavior = defaultAsyncBehavior()
}

// SetAsyncBehavior 配置 202 异步受理后的默认回调/心跳行为，并清除一次性的暂无回调豁免。
func (g *controlledGateway) SetAsyncBehavior(behavior callbackBehavior) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.behavior = behavior
	g.nextBehavior = nil
	g.noCallbackRunIDs = make(map[string]bool)
}

// SetNextAsyncBehavior 为接下来到达的 202 触发设置一次性回调/心跳行为。
func (g *controlledGateway) SetNextAsyncBehavior(behavior callbackBehavior) {
	g.mu.Lock()
	defer g.mu.Unlock()
	copied := behavior
	g.nextBehavior = &copied
}

// SkipCallbackForRun 标记指定 run_id 在 202 受理后不发送任何回调或心跳，
// 用于演练下游假死与晚到回调场景。
func (g *controlledGateway) SkipCallbackForRun(runID string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.noCallbackRunIDs[runID] = true
}

// ReceivedCount 返回指定 idempotency_key 的精确收包次数。
func (g *controlledGateway) ReceivedCount(idempotencyKey string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.perKeyCounts[idempotencyKey]
}

// TotalReceived 返回网关累计收到的验签通过触发次数。
func (g *controlledGateway) TotalReceived() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.receivedTotal
}

// TraceIDForIdempotencyKey 返回指定幂等键最后一次触发携带的 X-Trace-ID。
func (g *controlledGateway) TraceIDForIdempotencyKey(idempotencyKey string) string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.seenTraceIDs[idempotencyKey]
}

// ReplayFlagForIdempotencyKey 返回指定幂等键最后一次触发的 X-Replay 标记。
func (g *controlledGateway) ReplayFlagForIdempotencyKey(idempotencyKey string) (replay, ok bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	replay, ok = g.seenReplay[idempotencyKey]
	return replay, ok
}

// ResetCounters 清空幂等键收包计数与 TraceID 记录，用于单个演练开始前的基线重置。
func (g *controlledGateway) ResetCounters() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.perKeyCounts = make(map[string]int)
	g.seenTraceIDs = make(map[string]string)
	g.seenReplay = make(map[string]bool)
	g.callbackTokens = make(map[string]string)
	g.heartbeatCounts = make(map[string]int)
	g.receivedTotal = 0
	g.nextBehavior = nil
	g.noCallbackRunIDs = make(map[string]bool)
}

// CallbackToken 返回触发时下发给网关的指定 run_id 回调令牌明文，仅用于演练内回放回调。
func (g *controlledGateway) CallbackToken(runID string) string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.callbackTokens[runID]
}

// HeartbeatCount 返回指定 run_id 成功续租的心跳次数。
func (g *controlledGateway) HeartbeatCount(runID string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.heartbeatCounts[runID]
}

func (g *controlledGateway) handleJob(w http.ResponseWriter, r *http.Request) {
	info, ok := jobsdk.TriggerFromContext(r.Context())
	if !ok {
		jobsdk.WriteError(w, http.StatusInternalServerError, contract.ErrorCodeInternalError, "missing trigger context")
		return
	}
	key := info.Request.IdempotencyKey
	runID := info.Request.RunID

	g.mu.Lock()
	g.receivedTotal++
	g.perKeyCounts[key]++
	g.seenTraceIDs[key] = info.TraceID
	g.seenReplay[key] = info.Replay
	if info.CallbackToken != "" {
		g.callbackTokens[runID] = info.CallbackToken
	}
	mode := g.mode
	behavior := g.behavior
	if g.nextBehavior != nil {
		behavior = *g.nextBehavior
		g.nextBehavior = nil
	}
	skipCallback := g.noCallbackRunIDs[runID]
	g.mu.Unlock()

	g.logger.InfoContext(r.Context(), "drill 可控网关收到触发",
		slog.String("trace_id", info.TraceID),
		slog.String("project_id", info.Request.ProjectID),
		slog.String("job_key", info.Request.JobKey),
		slog.String("run_id", runID),
		slog.Int("attempt", info.Request.Attempt),
		slog.String("idempotency_key", key),
		slog.Bool("replay", info.Replay),
		slog.String("mode", string(mode)),
	)

	switch mode {
	case gatewayModeError:
		jobsdk.WriteError(w, http.StatusInternalServerError, contract.ErrorCodeInternalError, "drill injected downstream 500")
		return
	case gatewayModeOK:
		jobsdk.WriteOK(w, "drill sync ok", map[string]any{
			"run_id":  runID,
			"attempt": info.Request.Attempt,
		})
		return
	case gatewayModeAsync:
		jobsdk.WriteAccepted(w, "drill accepted for async processing", map[string]any{
			"run_id":  runID,
			"attempt": info.Request.Attempt,
		})
		if !behavior.doCallback || skipCallback {
			return
		}
		g.scheduleAsyncDelivery(context.WithoutCancel(r.Context()), info, behavior)
		return
	default:
		jobsdk.WriteError(w, http.StatusInternalServerError, contract.ErrorCodeInternalError, "unknown drill gateway mode")
	}
}

// scheduleAsyncDelivery 在后台执行心跳续租与异步回调，确保不阻塞 202 响应返回。
func (g *controlledGateway) scheduleAsyncDelivery(baseCtx context.Context, info jobsdk.TriggerContext, behavior callbackBehavior) {
	g.wg.Add(1)
	go func() {
		defer g.wg.Done()
		// 将触发上下文写入后台协程 context，使 jobsdk 在 traceID 留空时自动回退透传原链路 TraceID。
		ctx := jobsdk.WithTriggerContext(baseCtx, info)

		for i := 0; i < behavior.heartbeatCount; i++ {
			if !g.sleepOrStop(ctx, behavior.heartbeatInterval) {
				return
			}
			if err := g.sendHeartbeat(ctx, info, behavior); err != nil {
				g.logger.WarnContext(ctx, "drill 网关心跳续租失败",
					slog.String("trace_id", info.TraceID),
					slog.String("run_id", info.Request.RunID),
					slog.Int("attempt", info.Request.Attempt),
					slog.String("error", err.Error()),
				)
			}
		}
		if warning := behavior.callbackDelay - time.Duration(behavior.heartbeatCount)*behavior.heartbeatInterval; warning > 0 {
			if !g.sleepOrStop(ctx, warning) {
				return
			}
		}
		g.sendCallback(ctx, info, behavior)
	}()
}

// sendHeartbeat 通过 pkg/jobsdk.CallbackClient.ExtendLease 发送一次心跳续租。
func (g *controlledGateway) sendHeartbeat(ctx context.Context, info jobsdk.TriggerContext, behavior callbackBehavior) error {
	req := contract.HeartbeatRequest{
		RunID:           info.Request.RunID,
		ProjectID:       info.Request.ProjectID,
		JobKey:          info.Request.JobKey,
		Attempt:         info.Request.Attempt,
		ProgressMessage: behavior.progressMessage,
	}
	resp, err := g.callback.ExtendLease(ctx, info.CallbackURL, info.Request.ProjectID, info.CallbackToken, req)
	if err != nil {
		return err
	}
	if resp.Result != "extended" {
		g.logger.WarnContext(ctx, "drill 网关心跳未被延长",
			slog.String("trace_id", info.TraceID),
			slog.String("run_id", info.Request.RunID),
			slog.Int("attempt", info.Request.Attempt),
			slog.String("result", resp.Result),
		)
		return nil
	}
	g.mu.Lock()
	g.heartbeatCounts[info.Request.RunID]++
	g.mu.Unlock()
	return nil
}

// sendCallback 通过 pkg/jobsdk.CallbackClient.Report 发送异步回调。
func (g *controlledGateway) sendCallback(ctx context.Context, info jobsdk.TriggerContext, behavior callbackBehavior) {
	attempt := info.Request.Attempt
	if behavior.callbackAttemptOverride > 0 {
		attempt = behavior.callbackAttemptOverride
	}
	status := behavior.callbackStatus
	if status == "" {
		status = contract.CallbackStatusSucceeded
	}
	req := contract.CallbackRequest{
		RunID:   info.Request.RunID,
		Attempt: attempt,
		Status:  status,
		Code:    contract.ResponseCodeOK,
		Message: "drill async job completed",
	}
	if reportErr := g.callback.Report(ctx, info.CallbackURL, info.Request.ProjectID, info.CallbackToken, info.TraceID, req); reportErr != nil {
		g.logger.WarnContext(ctx, "drill 网关异步回调发送失败",
			slog.String("trace_id", info.TraceID),
			slog.String("run_id", info.Request.RunID),
			slog.Int("attempt", attempt),
			slog.String("error", reportErr.Error()),
		)
		return
	}
	g.logger.InfoContext(ctx, "drill 网关异步回调已发送",
		slog.String("trace_id", info.TraceID),
		slog.String("run_id", info.Request.RunID),
		slog.Int("attempt", attempt),
		slog.String("status", status),
	)
}

// sleepOrStop 等待指定时长；若收到停止信号或 context 取消则返回 false，保证后台协程有明确退出路径。
func (g *controlledGateway) sleepOrStop(ctx context.Context, delay time.Duration) bool {
	if delay <= 0 {
		select {
		case <-ctx.Done():
			return false
		case <-g.stopCh:
			return false
		default:
			return true
		}
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	case <-g.stopCh:
		return false
	}
}
