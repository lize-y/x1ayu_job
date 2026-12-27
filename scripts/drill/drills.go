package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lize-y/x1ayu_job/internal/domain/alert"
	"github.com/lize-y/x1ayu_job/internal/domain/scheduler"
	"github.com/lize-y/x1ayu_job/internal/platform/metrics"
)

// drillAMetrics 汇总演练 A（基准并发吞吐与零双发）的实测指标。
type drillAMetrics struct {
	TaskCount        int
	TotalDuration    time.Duration
	QPS              float64
	P50              time.Duration
	P95              time.Duration
	P99              time.Duration
	DuplicateCount   int
	GatewayTotal     int
	DispatchMetricOK bool
	DurationMetricOK bool
	TraceMatched     int
	MetricsExcerpt   string
}

// drillBMetrics 汇总演练 B（长任务心跳续租、DEAD 超时策略、租约回收与乱序回调拦截）的实测结果。
type drillBMetrics struct {
	B1Status         string
	B1Attempt        int
	B1Heartbeats     int
	B1Elapsed        time.Duration
	B2Status         string
	B2Attempt        int
	B2RiverAlerts    int
	B2LateCallback   string
	B2MetricsHit     bool
	B2ReclaimElapsed time.Duration
	B3Status         string
	B3StaleCallback  string
	B3ReclaimElapsed time.Duration
	B3FinalStatus    string
	B3FinalAttempt   int
	TraceMatched     int
	MetricsExcerpt   string
}

// drillCMetrics 汇总演练 C（下游雪崩、退避死信、River 事务告警与批量重放闭环）的实测结果。
type drillCMetrics struct {
	TaskCount       int
	RetryAttempts   int
	DeadCount       int
	RiverAlerts     int
	ReplayedCount   int
	ReplayedPending int
	ReplayedFinal   int
	OriginalMutated int
	DeadDuration    time.Duration
	ReplayDuration  time.Duration
	TraceMatched    int
	MetricsExcerpt  string
}

// drillBConfig 为演练 B 的子场景步进配置。
type drillBConfig struct {
	dispatchLease   time.Duration
	reclaimInterval time.Duration
}

// defaultDrillBConfig 返回加速演练用的短租约与短回收间隔配置。
func defaultDrillBConfig() drillBConfig {
	return drillBConfig{
		dispatchLease:   10 * time.Second,
		reclaimInterval: 200 * time.Millisecond,
	}
}

// drillCConfig 为演练 C 的退避与并发配置。
type drillCConfig struct {
	taskCount       int
	maxRetries      int
	backoffBase     time.Duration
	backoffMax      time.Duration
	dispatchLease   time.Duration
	pollInterval    time.Duration
	claimBatchSize  int
	concurrency     int
	deadWaitTimeout time.Duration
}

// defaultDrillCConfig 返回演练 C 默认配置：短退避策略加快演练，同时保持真实抢占与退避链路。
func defaultDrillCConfig() drillCConfig {
	return drillCConfig{
		taskCount:       10,
		maxRetries:      2,
		backoffBase:     250 * time.Millisecond,
		backoffMax:      2 * time.Second,
		dispatchLease:   10 * time.Second,
		pollInterval:    100 * time.Millisecond,
		claimBatchSize:  10,
		concurrency:     10,
		deadWaitTimeout: 30 * time.Second,
	}
}

// runDrillA 执行演练 A：创建 count 条 PENDING 执行记录，启动 2 个并发 scheduler.Runner
// 共同抢占下发（下游返回 200），统计总耗时、实际 QPS、P50/P95/P99、重复下发数与 /metrics。
func runDrillA(ctx context.Context, env drillEnv, count int) (drillAMetrics, error) {
	fmt.Println()
	fmt.Printf("=== 演练 A：基准并发吞吐与零双发（count=%d，2 个并发 scheduler.Runner，下游 200）===\n", count)

	env.gateway.ResetCounters()
	env.gateway.SetMode(gatewayModeOK)

	const jobKey = "drill-a-bench"
	if _, err := env.store.CreateJobDefinition(ctx, scheduler.CreateJobDefinitionParams{
		ProjectID:           env.projectID,
		JobKey:              jobKey,
		Name:                "演练 A 基准吞吐任务",
		TargetPath:          "/jobs",
		HTTPMethod:          scheduler.HTTPMethodPost,
		ScheduleType:        scheduler.ScheduleTypeManual,
		Payload:             []byte(`{"drill":"A"}`),
		MaxRetries:          1,
		AllowAsync:          false,
		DispatchLeaseTTLSec: 10,
	}); err != nil {
		return drillAMetrics{}, fmt.Errorf("drill A: 创建任务定义失败: %w", err)
	}

	past := time.Now().UTC().Add(-time.Second)
	idempotencyKeys := make([]string, 0, count)
	runIDs := make([]string, 0, count)
	traceIDByKey := make(map[string]string, count)
	for i := 0; i < count; i++ {
		traceID := fmt.Sprintf("%s-a-%04d", env.projectID, i)
		idempotencyKey := fmt.Sprintf("%s:%s:bench:%04d", env.projectID, jobKey, i)
		run, err := env.store.CreateManualRun(ctx, scheduler.CreateManualRunParams{
			ProjectID:      env.projectID,
			JobKey:         jobKey,
			IdempotencyKey: idempotencyKey,
			TraceID:        traceID,
			ScheduledAt:    past,
		})
		if err != nil {
			return drillAMetrics{}, fmt.Errorf("drill A: 创建第 %d 条 PENDING 执行记录失败: %w", i, err)
		}
		idempotencyKeys = append(idempotencyKeys, idempotencyKey)
		traceIDByKey[idempotencyKey] = traceID
		runIDs = append(runIDs, run.RunID)
	}

	recorder := newCountingMetrics(env.recorder)
	env.store.SetMetricsRecorder(recorder)
	defer env.store.SetMetricsRecorder(env.recorder)

	dispatcher, err := scheduler.NewDispatcher(scheduler.DispatcherConfig{
		Store:           env.store,
		Logger:          env.logger,
		CallbackBaseURL: env.callback.baseURL(),
		Metrics:         recorder,
	})
	if err != nil {
		return drillAMetrics{}, fmt.Errorf("drill A: 创建 Dispatcher 失败: %w", err)
	}

	runners, runCancel, err := startRunners(ctx, env, 2, dispatcher, runnerConfig{
		planInterval:     time.Hour,
		pollInterval:     25 * time.Millisecond,
		planBatchSize:    1,
		claimBatchSize:   25,
		reclaimInterval:  time.Hour,
		reclaimBatchSize: 10,
		concurrency:      25,
		dispatchLeaseTTL: 10 * time.Second,
	})
	if err != nil {
		return drillAMetrics{}, err
	}

	startedAt := time.Now()
	waitErr := waitForStatuses(ctx, env.store, env.projectID, jobKey, runIDs, scheduler.RunStatusSucceeded, 60*time.Second, 25*time.Millisecond)
	elapsed := time.Since(startedAt)
	runCancel()
	runners.stop()
	if waitErr != nil {
		return drillAMetrics{}, fmt.Errorf("drill A: %w", waitErr)
	}

	duplicateCount := 0
	allOnce := true
	for _, key := range idempotencyKeys {
		got := env.gateway.ReceivedCount(key)
		if got != 1 {
			allOnce = false
		}
		if got > 1 {
			duplicateCount += got - 1
		}
	}
	if duplicateCount != 0 {
		return drillAMetrics{}, fmt.Errorf("drill A: 检测到 %d 次重复下发，违反零双发不变量", duplicateCount)
	}
	if !allOnce {
		return drillAMetrics{}, fmt.Errorf("drill A: 存在幂等键收包次数不等于 1（期望 %d 个各 1 次，网关实际总收包 %d 次）",
			count, env.gateway.TotalReceived())
	}

	durations, durationErr := queryAttemptDurations(ctx, env.pool, env.projectID, jobKey)
	if durationErr != nil {
		return drillAMetrics{}, fmt.Errorf("drill A: %w", durationErr)
	}
	p50, p95, p99 := percentiles(durations)

	excerpt, metricsErr := fetchMetrics(ctx, env.callback.metricsURL())
	if metricsErr != nil {
		return drillAMetrics{}, fmt.Errorf("drill A: 抓取 /metrics 失败: %w", metricsErr)
	}
	dispatchOK := metricsLineValue(metricLine(excerpt, metrics.MetricDispatchTotal,
		`status="SUCCEEDED"`, `http_code="200"`)) >= float64(count)
	durationOK := metricsLineValue(metricLine(excerpt, metrics.MetricDispatchDurationSeconds+"_count",
		`status="SUCCEEDED"`, `http_code="200"`)) >= float64(count)

	traceMatched := 0
	for _, key := range idempotencyKeys {
		if env.gateway.TraceIDForIdempotencyKey(key) == traceIDByKey[key] {
			traceMatched++
		}
	}

	result := drillAMetrics{
		TaskCount:        count,
		TotalDuration:    elapsed,
		QPS:              float64(count) / elapsed.Seconds(),
		P50:              p50,
		P95:              p95,
		P99:              p99,
		DuplicateCount:   duplicateCount,
		GatewayTotal:     env.gateway.TotalReceived(),
		DispatchMetricOK: dispatchOK,
		DurationMetricOK: durationOK,
		TraceMatched:     traceMatched,
		MetricsExcerpt:   metricExcerptLines(excerpt, metrics.MetricDispatchTotal, metrics.MetricDispatchDurationSeconds+"_bucket", metrics.MetricDispatchDurationSeconds+"_count", metrics.MetricRunsBacklog),
	}
	if !dispatchOK {
		return result, fmt.Errorf("drill A: /metrics 中 %s{status=\"SUCCEEDED\",http_code=\"200\"} 计数未达到 %d",
			metrics.MetricDispatchTotal, count)
	}
	if !durationOK {
		return result, fmt.Errorf("drill A: /metrics 中 %s_count{status=\"SUCCEEDED\",http_code=\"200\"} 样本数未达到 %d",
			metrics.MetricDispatchDurationSeconds, count)
	}
	if traceMatched != count {
		return result, fmt.Errorf("drill A: TraceID 贯通不一致，期望 %d 条一致，实际 %d 条", count, traceMatched)
	}

	printDrillA(result)
	return result, nil
}

// runDrillB 执行演练 B 的三个子场景：
//   - B1：202 异步受理（短租约 2s）+ 心跳续租跨越初始租约后回调 SUCCEEDED；
//   - B2：202 异步受理（accepted_expire_policy=DEAD，短租约 1s）下游延迟不回调 → 直接 DEAD、
//     River 告警同事务入队、晚到回调幂等且原 DEAD 不变、/metrics 记录 ACCEPTED->DEAD；
//   - B3：DISPATCHING 租约过期回收 → RETRY_WAIT → attempt=2 ACCEPTED，旧 attempt=1 迟到回调被拦截，
//     attempt=2 回调收敛 SUCCEEDED。
func runDrillB(ctx context.Context, env drillEnv) (drillBMetrics, error) {
	fmt.Println()
	fmt.Println("=== 演练 B：长任务心跳续租、DEAD 超时策略、强杀租约回收与乱序回调拦截 ===")

	env.gateway.ResetCounters()
	cfg := defaultDrillBConfig()
	recorder := newCountingMetrics(env.recorder)
	env.store.SetMetricsRecorder(recorder)
	defer env.store.SetMetricsRecorder(env.recorder)

	dispatcher, err := scheduler.NewDispatcher(scheduler.DispatcherConfig{
		Store:           env.store,
		Logger:          env.logger,
		CallbackBaseURL: env.callback.baseURL(),
		Metrics:         recorder,
	})
	if err != nil {
		return drillBMetrics{}, fmt.Errorf("drill B: 创建 Dispatcher 失败: %w", err)
	}

	reclaimer, reclaimerCancel, err := startReclaimerLoop(ctx, env.store, cfg.reclaimInterval, 10)
	if err != nil {
		return drillBMetrics{}, err
	}
	defer func() {
		reclaimerCancel()
		reclaimer.stop()
	}()

	var result drillBMetrics
	if err := runDrillB1(ctx, env, dispatcher, cfg, &result); err != nil {
		return result, err
	}
	if err := runDrillB2(ctx, env, dispatcher, cfg, &result); err != nil {
		return result, err
	}
	if err := runDrillB3(ctx, env, dispatcher, cfg, &result); err != nil {
		return result, err
	}

	for _, item := range []struct {
		name string
		got  string
		want string
	}{
		{"B1 终态", result.B1Status, scheduler.RunStatusSucceeded},
		{"B2 终态", result.B2Status, scheduler.RunStatusDead},
		{"B2 晚到回调结果", result.B2LateCallback, scheduler.CallbackResultAlreadyFinalized},
		{"B3 旧 attempt 回调结果", result.B3StaleCallback, scheduler.CallbackResultIgnoredStale},
		{"B3 终态", result.B3FinalStatus, scheduler.RunStatusSucceeded},
	} {
		if item.got != item.want {
			return result, fmt.Errorf("drill B: %s = %q，期望 %q", item.name, item.got, item.want)
		}
	}
	if result.B1Attempt != 1 || result.B2Attempt != 1 || result.B3FinalAttempt != 2 {
		return result, fmt.Errorf("drill B: attempt 断言失败（B1=%d, B2=%d, B3 终态=%d）",
			result.B1Attempt, result.B2Attempt, result.B3FinalAttempt)
	}
	if result.B2RiverAlerts < 1 {
		return result, fmt.Errorf("drill B: B2 进入 DEAD 后未发现同事务入队的 River 告警任务")
	}
	if result.B1Heartbeats < 1 {
		return result, fmt.Errorf("drill B: B1 未记录到有效心跳续租")
	}

	excerpt, metricsErr := fetchMetrics(ctx, env.callback.metricsURL())
	if metricsErr != nil {
		return result, fmt.Errorf("drill B: 抓取 /metrics 失败: %w", metricsErr)
	}
	acceptedDeadLine := metricLine(excerpt, metrics.MetricLeaseReclaimedTotal,
		`stage="ACCEPTED"`, `action="DEAD"`)
	if metricsLineValue(acceptedDeadLine) < 1 {
		return result, fmt.Errorf("drill B: /metrics 未记录 %s{stage=\"ACCEPTED\",action=\"DEAD\"}（实际：%q）",
			metrics.MetricLeaseReclaimedTotal, acceptedDeadLine)
	}
	result.B2MetricsHit = true
	result.MetricsExcerpt = metricExcerptLines(excerpt, metrics.MetricLeaseReclaimedTotal)

	printDrillB(result)
	return result, nil
}

// runDrillB1 执行 B1：心跳续租跨越初始租约后回调成功。
func runDrillB1(ctx context.Context, env drillEnv, dispatcher *scheduler.Dispatcher, cfg drillBConfig, result *drillBMetrics) error {
	const (
		jobKey          = "drill-b1-heartbeat"
		acceptedLease   = 2 * time.Second
		heartbeatCount  = 3
		heartbeatPeriod = 500 * time.Millisecond
		callbackDelay   = 2400 * time.Millisecond
	)
	if _, err := env.store.CreateJobDefinition(ctx, scheduler.CreateJobDefinitionParams{
		ProjectID:            env.projectID,
		JobKey:               jobKey,
		Name:                 "演练 B1 心跳续租任务",
		TargetPath:           "/jobs",
		HTTPMethod:           scheduler.HTTPMethodPost,
		ScheduleType:         scheduler.ScheduleTypeManual,
		MaxRetries:           1,
		AllowAsync:           true,
		DispatchLeaseTTLSec:  int(cfg.dispatchLease / time.Second),
		AcceptedLeaseTTLSec:  int(acceptedLease / time.Second),
		AcceptedExpirePolicy: scheduler.AcceptedExpirePolicyDead,
	}); err != nil {
		return fmt.Errorf("drill B1: 创建任务定义失败: %w", err)
	}
	run, err := createManualRunForDrill(ctx, env, jobKey, "b1", fmt.Sprintf("%s-b1-0001", env.projectID))
	if err != nil {
		return fmt.Errorf("drill B1: %w", err)
	}

	env.gateway.SetMode(gatewayModeAsync)
	env.gateway.SetNextAsyncBehavior(callbackBehavior{
		doCallback:        true,
		callbackDelay:     callbackDelay,
		callbackStatus:    "SUCCEEDED",
		heartbeatCount:    heartbeatCount,
		heartbeatInterval: heartbeatPeriod,
		progressMessage:   "drill B1 心跳续租中",
	})
	startedAt := time.Now()
	if err := dispatchClaimedRun(ctx, env.store, dispatcher, run.RunID, cfg.dispatchLease); err != nil {
		return fmt.Errorf("drill B1: 抢占下发失败: %w", err)
	}
	if err := waitForStatuses(ctx, env.store, env.projectID, jobKey, []string{run.RunID}, scheduler.RunStatusSucceeded, 15*time.Second, 50*time.Millisecond); err != nil {
		return fmt.Errorf("drill B1: %w", err)
	}
	elapsed := time.Since(startedAt)

	detail, getErr := env.store.GetRunByRunID(ctx, run.RunID)
	if getErr != nil {
		return fmt.Errorf("drill B1: 查询执行记录失败: %w", getErr)
	}
	attempts, listErr := env.store.ListAttemptsByRunID(ctx, run.RunID)
	if listErr != nil {
		return fmt.Errorf("drill B1: 查询投递明细失败: %w", listErr)
	}
	if len(attempts) != 1 || attempts[0].Outcome != scheduler.AttemptOutcomeSucceeded {
		return fmt.Errorf("drill B1: 投递明细异常（期望单次 SUCCEEDED，实际 %+v）", attempts)
	}
	if detail.Attempt != 1 {
		return fmt.Errorf("drill B1: 心跳续租保活期间不应被回收重试，实际 attempt=%d", detail.Attempt)
	}
	if elapsed < acceptedLease {
		return fmt.Errorf("drill B1: 回调在 %s 内完成，未实际跨越 %s 初始租约", elapsed.Round(time.Millisecond), acceptedLease)
	}

	result.B1Status = detail.Status
	result.B1Attempt = detail.Attempt
	result.B1Heartbeats = env.gateway.HeartbeatCount(run.RunID)
	result.B1Elapsed = elapsed
	if result.B1Heartbeats != heartbeatCount {
		return fmt.Errorf("drill B1: 期望 %d 次心跳续租成功，实际 %d 次", heartbeatCount, result.B1Heartbeats)
	}

	fmt.Printf("  ✓ B1 心跳续租保活：初始租约 %s，%d 次心跳续租成功、任务耗时 %s 跨越租约，终态=%s attempt=%d\n",
		acceptedLease, result.B1Heartbeats, elapsed.Round(time.Millisecond), detail.Status, detail.Attempt)
	return nil
}

// runDrillB2 执行 B2：ACCEPTED 超时默认 DEAD 策略、River 告警、晚到回调与指标验证。
func runDrillB2(ctx context.Context, env drillEnv, dispatcher *scheduler.Dispatcher, cfg drillBConfig, result *drillBMetrics) error {
	const (
		jobKey        = "drill-b2-accepted-dead"
		acceptedLease = 1 * time.Second
	)
	if _, err := env.store.CreateJobDefinition(ctx, scheduler.CreateJobDefinitionParams{
		ProjectID:            env.projectID,
		JobKey:               jobKey,
		Name:                 "演练 B2 ACCEPTED 超时 DEAD 任务",
		TargetPath:           "/jobs",
		HTTPMethod:           scheduler.HTTPMethodPost,
		ScheduleType:         scheduler.ScheduleTypeManual,
		MaxRetries:           3,
		AllowAsync:           true,
		DispatchLeaseTTLSec:  int(cfg.dispatchLease / time.Second),
		AcceptedLeaseTTLSec:  int(acceptedLease / time.Second),
		AcceptedExpirePolicy: scheduler.AcceptedExpirePolicyDead,
	}); err != nil {
		return fmt.Errorf("drill B2: 创建任务定义失败: %w", err)
	}
	run, err := createManualRunForDrill(ctx, env, jobKey, "b2", fmt.Sprintf("%s-b2-0001", env.projectID))
	if err != nil {
		return fmt.Errorf("drill B2: %w", err)
	}

	// 下游 202 受理后不发送回调（模拟长任务假死/延迟 1.5s），使租约 1s 到期后巡检器直接回收为 DEAD。
	env.gateway.SetMode(gatewayModeAsync)
	env.gateway.SetNextAsyncBehavior(callbackBehavior{
		doCallback:     false,
		callbackDelay:  1500 * time.Millisecond,
		callbackStatus: "SUCCEEDED",
	})
	if err := dispatchClaimedRun(ctx, env.store, dispatcher, run.RunID, cfg.dispatchLease); err != nil {
		return fmt.Errorf("drill B2: 抢占下发失败: %w", err)
	}
	waitStart := time.Now()
	if err := waitForStatuses(ctx, env.store, env.projectID, jobKey, []string{run.RunID}, scheduler.RunStatusDead, 15*time.Second, 50*time.Millisecond); err != nil {
		return fmt.Errorf("drill B2: %w", err)
	}
	reclaimElapsed := time.Since(waitStart)
	if reclaimElapsed < acceptedLease {
		return fmt.Errorf("drill B2: 回收耗时 %s 小于 accepted 租约 %s，未真实经过租约到期", reclaimElapsed.Round(time.Millisecond), acceptedLease)
	}

	afterDead, getErr := env.store.GetRunByRunID(ctx, run.RunID)
	if getErr != nil {
		return fmt.Errorf("drill B2: 查询执行记录失败: %w", getErr)
	}
	if afterDead.Attempt != 1 {
		return fmt.Errorf("drill B2: ACCEPTED DEAD 策略下不应自动起新 attempt，实际 attempt=%d", afterDead.Attempt)
	}

	alertCount, queryErr := countRiverAlerts(ctx, env.pool, env.projectID, run.RunID)
	if queryErr != nil {
		return fmt.Errorf("drill B2: %w", queryErr)
	}

	// 等模拟的晚到回调（1.5s 延迟）尚未到达时，主动以原 token、attempt=1 发起晚到回调；
	// 原记录已 DEAD，必须幂等返回 already_finalized 且不改终态。
	lateResult, lateErr := invokeCallback(ctx, env, run.RunID, 1, "SUCCEEDED")
	if lateErr != nil {
		return fmt.Errorf("drill B2: 晚到回调请求失败: %w", lateErr)
	}
	final, getErr := env.store.GetRunByRunID(ctx, run.RunID)
	if getErr != nil {
		return fmt.Errorf("drill B2: 查询最终执行记录失败: %w", getErr)
	}
	if final.Status != scheduler.RunStatusDead {
		return fmt.Errorf("drill B2: 晚到回调不应修改 DEAD 终态，实际状态=%s", final.Status)
	}

	attempts, listErr := env.store.ListAttemptsByRunID(ctx, run.RunID)
	if listErr != nil {
		return fmt.Errorf("drill B2: 查询投递明细失败: %w", listErr)
	}
	if len(attempts) != 1 || attempts[0].Outcome != scheduler.AttemptOutcomeLeaseExpired {
		return fmt.Errorf("drill B2: 投递明细应记为 LEASE_EXPIRED（期望 1 条且 outcome=LEASE_EXPIRED，实际 %+v）", attempts)
	}

	result.B2Status = afterDead.Status
	result.B2Attempt = afterDead.Attempt
	result.B2RiverAlerts = alertCount
	result.B2LateCallback = lateResult
	result.B2ReclaimElapsed = reclaimElapsed

	fmt.Printf("  ✓ B2 ACCEPTED 超时 DEAD 策略：租约 1s 到期后直接 DEAD（attempt=%d 不重跑），回收耗时=%s，River 告警=%d 条，晚到回调=%s 且保持 DEAD\n",
		afterDead.Attempt, reclaimElapsed.Round(time.Millisecond), alertCount, lateResult)
	return nil
}

// runDrillB3 执行 B3：DISPATCHING 租约回收与旧 attempt 迟到回调拦截。
func runDrillB3(ctx context.Context, env drillEnv, dispatcher *scheduler.Dispatcher, cfg drillBConfig, result *drillBMetrics) error {
	const (
		jobKey     = "drill-b3-dispatching-reclaim"
		firstLease = 1
		maxRetries = 2
	)
	if _, err := env.store.CreateJobDefinition(ctx, scheduler.CreateJobDefinitionParams{
		ProjectID:            env.projectID,
		JobKey:               jobKey,
		Name:                 "演练 B3 调度器强杀租约回收任务",
		TargetPath:           "/jobs",
		HTTPMethod:           scheduler.HTTPMethodPost,
		ScheduleType:         scheduler.ScheduleTypeManual,
		MaxRetries:           maxRetries,
		AllowAsync:           true,
		DispatchLeaseTTLSec:  firstLease,
		AcceptedLeaseTTLSec:  int(cfg.dispatchLease / time.Second),
		AcceptedExpirePolicy: scheduler.AcceptedExpirePolicyDead,
	}); err != nil {
		return fmt.Errorf("drill B3: 创建任务定义失败: %w", err)
	}
	run, err := createManualRunForDrill(ctx, env, jobKey, "b3", fmt.Sprintf("%s-b3-0001", env.projectID))
	if err != nil {
		return fmt.Errorf("drill B3: %w", err)
	}

	// 第一次抢占模拟调度器强杀：只抢占为 DISPATCHING（attempt=1、1s 租约），不调用 Dispatcher。
	claimed, claimErr := env.store.ClaimDueRuns(ctx, 10, time.Duration(firstLease)*time.Second)
	if claimErr != nil {
		return fmt.Errorf("drill B3: 首次抢占失败: %w", claimErr)
	}
	firstAttempt := 0
	for i := range claimed {
		if claimed[i].RunID == run.RunID {
			firstAttempt = claimed[i].Attempt
		}
	}
	if firstAttempt != 1 {
		return fmt.Errorf("drill B3: 首次抢占 attempt=%d，期望 1（本批抢占 %d 条）", firstAttempt, len(claimed))
	}

	// 等待租约巡检器在 1s 租约到期后将 DISPATCHING 回收为 RETRY_WAIT（短退避策略加速）。
	waitStart := time.Now()
	if err := waitForStatuses(ctx, env.store, env.projectID, jobKey, []string{run.RunID}, scheduler.RunStatusRetryWait, 15*time.Second, 50*time.Millisecond); err != nil {
		return fmt.Errorf("drill B3: %w", err)
	}
	reclaimElapsed := time.Since(waitStart)
	if reclaimElapsed < time.Second {
		return fmt.Errorf("drill B3: 回收耗时 %s 小于 1s 租约，未真实经过租约到期", reclaimElapsed.Round(time.Millisecond))
	}

	// 第二次抢占（attempt=2）并用长租约下发，模拟二次尝试进入 ACCEPTED（网关本次不回调）。
	// RETRY_WAIT 的 next_run_at 带退避/抖动，需要等待其到期后再抢占。
	env.gateway.SetMode(gatewayModeAsync)
	env.gateway.SetNextAsyncBehavior(callbackBehavior{doCallback: false})
	second, claimErr := claimRunWithRetry(ctx, env.store, run.RunID, cfg.dispatchLease, 15*time.Second)
	if claimErr != nil {
		return fmt.Errorf("drill B3: 二次抢占失败: %w", claimErr)
	}
	if second.Attempt != 2 {
		return fmt.Errorf("drill B3: 二次抢占 attempt=%d，期望 2", second.Attempt)
	}
	if err := dispatcher.Dispatch(ctx, *second); err != nil {
		return fmt.Errorf("drill B3: 第二次下发失败: %w", err)
	}
	if err := waitForStatuses(ctx, env.store, env.projectID, jobKey, []string{run.RunID}, scheduler.RunStatusAccepted, 5*time.Second, 25*time.Millisecond); err != nil {
		return fmt.Errorf("drill B3: %w", err)
	}

	// 旧 attempt=1 迟到回调：回调入口幂等返回 200 ignored_stale_attempt，且不得覆盖 attempt=2。
	staleResult, staleErr := invokeCallback(ctx, env, run.RunID, 1, "FAILED")
	if staleErr != nil {
		return fmt.Errorf("drill B3: 旧 attempt 迟到回调请求失败: %w", staleErr)
	}
	afterStale, getErr := env.store.GetRunByRunID(ctx, run.RunID)
	if getErr != nil {
		return fmt.Errorf("drill B3: 查询旧回调后执行记录失败: %w", getErr)
	}
	if afterStale.Status != scheduler.RunStatusAccepted || afterStale.Attempt != 2 {
		return fmt.Errorf("drill B3: 旧 attempt=1 回调不应覆盖新状态，实际 status=%s attempt=%d",
			afterStale.Status, afterStale.Attempt)
	}

	// attempt=2 正常回调成功，最终收敛 SUCCEEDED。
	okResult, okErr := invokeCallback(ctx, env, run.RunID, 2, "SUCCEEDED")
	if okErr != nil {
		return fmt.Errorf("drill B3: attempt=2 回调请求失败: %w", okErr)
	}
	if okResult != scheduler.CallbackResultSucceeded {
		return fmt.Errorf("drill B3: attempt=2 回调结果=%q，期望 succeeded", okResult)
	}
	final, getErr := env.store.GetRunByRunID(ctx, run.RunID)
	if getErr != nil {
		return fmt.Errorf("drill B3: 查询最终执行记录失败: %w", getErr)
	}
	if final.Status != scheduler.RunStatusSucceeded || final.Attempt != 2 {
		return fmt.Errorf("drill B3: 最终状态=%s attempt=%d，期望 SUCCEEDED attempt=2", final.Status, final.Attempt)
	}

	attempts, listErr := env.store.ListAttemptsByRunID(ctx, run.RunID)
	if listErr != nil {
		return fmt.Errorf("drill B3: 查询投递明细失败: %w", listErr)
	}
	if len(attempts) < 2 || attempts[len(attempts)-1].Attempt != 2 || attempts[len(attempts)-1].Outcome != scheduler.AttemptOutcomeSucceeded {
		return fmt.Errorf("drill B3: attempt=2 投递明细异常：%+v", attempts)
	}

	result.B3Status = scheduler.RunStatusRetryWait
	result.B3StaleCallback = staleResult
	result.B3FinalStatus = final.Status
	result.B3FinalAttempt = final.Attempt
	result.B3ReclaimElapsed = reclaimElapsed

	fmt.Printf("  ✓ B3 强杀租约回收与乱序拦截：DISPATCHING 1s 租约过期回收 RETRY_WAIT（耗时=%s）→ attempt=2 ACCEPTED，旧 attempt=1 迟到回调=%s，attempt=2 回调终态=%s\n",
		reclaimElapsed.Round(time.Millisecond), staleResult, final.Status)
	return nil
}

// runDrillC 执行演练 C：下游雪崩（500）→ 退避重试 → 全部进入 DEAD → River 事务告警校验 →
// 下游恢复 200 → Store.ReplayDeadRunsBatch 批量重放 → 新建 10 条 PENDING 全部收敛 SUCCEEDED，
// 且原 10 条 DEAD 现场完全不可变。
func runDrillC(ctx context.Context, env drillEnv) (drillCMetrics, error) {
	fmt.Println()
	fmt.Println("=== 演练 C：下游雪崩、退避死信、River 事务告警与批量重放闭环 ===")

	env.gateway.ResetCounters()
	cfg := defaultDrillCConfig()
	const jobKey = "drill-c-dead-replay"

	if _, err := env.store.CreateJobDefinition(ctx, scheduler.CreateJobDefinitionParams{
		ProjectID:           env.projectID,
		JobKey:              jobKey,
		Name:                "演练 C 雪崩死信重放任务",
		TargetPath:          "/jobs",
		HTTPMethod:          scheduler.HTTPMethodPost,
		ScheduleType:        scheduler.ScheduleTypeManual,
		Payload:             []byte(`{"drill":"C"}`),
		MaxRetries:          cfg.maxRetries,
		AllowAsync:          false,
		DispatchLeaseTTLSec: int(cfg.dispatchLease / time.Second),
	}); err != nil {
		return drillCMetrics{}, fmt.Errorf("drill C: 创建任务定义失败: %w", err)
	}

	// 下游持续返回 500：每次失败按短退避策略（指数退避 + Jitter）重试，达到 max_retries 后全部 DEAD。
	env.gateway.SetMode(gatewayModeError)
	past := time.Now().UTC().Add(-time.Second)
	runIDs := make([]string, 0, cfg.taskCount)
	traceIDByRunID := make(map[string]string, cfg.taskCount)
	for i := 0; i < cfg.taskCount; i++ {
		traceID := fmt.Sprintf("%s-c-%04d", env.projectID, i)
		run, err := env.store.CreateManualRun(ctx, scheduler.CreateManualRunParams{
			ProjectID:      env.projectID,
			JobKey:         jobKey,
			IdempotencyKey: fmt.Sprintf("%s:%s:dead:%04d", env.projectID, jobKey, i),
			TraceID:        traceID,
			ScheduledAt:    past,
		})
		if err != nil {
			return drillCMetrics{}, fmt.Errorf("drill C: 创建第 %d 条执行记录失败: %w", i, err)
		}
		runIDs = append(runIDs, run.RunID)
		traceIDByRunID[run.RunID] = traceID
	}

	recorder := newCountingMetrics(env.recorder)
	env.store.SetMetricsRecorder(recorder)
	defer env.store.SetMetricsRecorder(env.recorder)

	dispatcher, err := scheduler.NewDispatcher(scheduler.DispatcherConfig{
		Store:           env.store,
		Logger:          env.logger,
		CallbackBaseURL: env.callback.baseURL(),
		Backoff: scheduler.BackoffPolicy{
			Base:        cfg.backoffBase,
			Max:         cfg.backoffMax,
			JitterRatio: 0.2,
		},
		Metrics: recorder,
	})
	if err != nil {
		return drillCMetrics{}, fmt.Errorf("drill C: 创建 Dispatcher 失败: %w", err)
	}

	runners, runCancel, err := startRunners(ctx, env, 1, dispatcher, runnerConfig{
		planInterval:     time.Hour,
		pollInterval:     cfg.pollInterval,
		planBatchSize:    1,
		claimBatchSize:   cfg.claimBatchSize,
		reclaimInterval:  time.Hour,
		reclaimBatchSize: 10,
		concurrency:      cfg.concurrency,
		dispatchLeaseTTL: cfg.dispatchLease,
	})
	if err != nil {
		return drillCMetrics{}, err
	}

	deadStart := time.Now()
	waitDeadErr := waitForStatuses(ctx, env.store, env.projectID, jobKey, runIDs, scheduler.RunStatusDead, cfg.deadWaitTimeout, 100*time.Millisecond)
	deadDuration := time.Since(deadStart)

	fail := func(err error) (drillCMetrics, error) {
		runCancel()
		runners.stop()
		return drillCMetrics{}, err
	}
	if waitDeadErr != nil {
		return fail(fmt.Errorf("drill C: %w", waitDeadErr))
	}

	// 校验 10 条 DEAD 的 attempts：每条恰有 max_retries 次投递（attempt 从 1 递增到 max_retries，全部失败收口）。
	retryAttempts, maxAttemptErr := maxAttemptsCount(ctx, env.pool, runIDs)
	if maxAttemptErr != nil {
		return fail(fmt.Errorf("drill C: %w", maxAttemptErr))
	}
	if retryAttempts != cfg.maxRetries {
		return fail(fmt.Errorf("drill C: 期望每条失败 %d 次（attempt 达 max_retries）后转入 DEAD，实际 attempts=%d",
			cfg.maxRetries, retryAttempts))
	}

	// 校验 river_job 中对应 10 条 scheduler.alert 同事务入队记录。
	riverAlerts, alertErr := countRiverAlerts(ctx, env.pool, env.projectID, runIDs...)
	if alertErr != nil {
		return fail(fmt.Errorf("drill C: %w", alertErr))
	}
	if riverAlerts != len(runIDs) {
		return fail(fmt.Errorf("drill C: River 告警任务数=%d，期望与 DEAD 数量一致（%d）", riverAlerts, len(runIDs)))
	}

	// 记录原 DEAD 现场快照，用于校验批量重放后原记录完全不可变。
	beforeSnapshots, snapErr := snapshotRuns(ctx, env.pool, runIDs)
	if snapErr != nil {
		return fail(fmt.Errorf("drill C: %w", snapErr))
	}

	// 下游恢复 200，执行批量重放。
	env.gateway.SetMode(gatewayModeOK)
	replayStart := time.Now()
	replayResult, replayErr := env.store.ReplayDeadRunsBatch(ctx, runIDs)
	if replayErr != nil {
		return fail(fmt.Errorf("drill C: 批量重放失败: %w", replayErr))
	}
	if len(replayResult.Replayed) != len(runIDs) || len(replayResult.Skipped) != 0 {
		return fail(fmt.Errorf("drill C: 批量重放异常：replayed=%d skipped=%d",
			len(replayResult.Replayed), len(replayResult.Skipped)))
	}
	replayedRunIDs := make([]string, 0, len(replayResult.Replayed))
	replayedByOriginal := make(map[string]scheduler.JobRun, len(replayResult.Replayed))
	for i := range replayResult.Replayed {
		item := replayResult.Replayed[i]
		if !item.IsReplay || item.Status != scheduler.RunStatusPending {
			return fail(fmt.Errorf("drill C: 重放记录 %s 应为 PENDING 且 is_replay=true（实际 status=%s is_replay=%v）",
				item.RunID, item.Status, item.IsReplay))
		}
		if item.ParentRunID == nil {
			return fail(fmt.Errorf("drill C: 重放记录 %s 缺少 parent_run_id", item.RunID))
		}
		replayedRunIDs = append(replayedRunIDs, item.RunID)
		replayedByOriginal[*item.ParentRunID] = item
	}
	if len(replayedByOriginal) != len(runIDs) {
		return fail(fmt.Errorf("drill C: 重放记录 parent_run_id 未完整覆盖原 %d 条 DEAD", len(runIDs)))
	}

	// 重放创建后立即统计 PENDING 数量，确认新建的 10 条在调度器抢占前均处于 PENDING。
	replayedPending, pendingErr := countStatuses(ctx, env.pool, replayedRunIDs, scheduler.RunStatusPending)
	if pendingErr != nil {
		return fail(fmt.Errorf("drill C: %w", pendingErr))
	}

	if waitErr := waitForStatuses(ctx, env.store, env.projectID, jobKey, replayedRunIDs, scheduler.RunStatusSucceeded, 20*time.Second, 100*time.Millisecond); waitErr != nil {
		return fail(fmt.Errorf("drill C: %w", waitErr))
	}
	replayDuration := time.Since(replayStart)
	runCancel()
	runners.stop()

	// 校验原 10 条 DEAD 现场完全不可变。
	afterSnapshots, snapErr := snapshotRuns(ctx, env.pool, runIDs)
	if snapErr != nil {
		return drillCMetrics{}, fmt.Errorf("drill C: %w", snapErr)
	}
	mutated := 0
	for _, runID := range runIDs {
		if beforeSnapshots[runID] != afterSnapshots[runID] {
			mutated++
		}
	}
	if mutated != 0 {
		return drillCMetrics{}, fmt.Errorf("drill C: 检测到 %d 条原 DEAD 现场被修改，违反原记录不可变不变量", mutated)
	}

	// 校验重放记录每条仅被下发 1 次，且网关收到 X-Replay=true；原 DEAD 记录收包次数停留在 max_retries+1 次。
	replayedFinal, finalErr := countStatuses(ctx, env.pool, replayedRunIDs, scheduler.RunStatusSucceeded)
	if finalErr != nil {
		return drillCMetrics{}, fmt.Errorf("drill C: %w", finalErr)
	}
	replayFlagOK := 0
	for _, runID := range replayedRunIDs {
		replayedRun, err := env.store.GetRunByRunID(ctx, runID)
		if err != nil {
			return drillCMetrics{}, fmt.Errorf("drill C: 查询重放记录 %s 失败: %w", runID, err)
		}
		if got := env.gateway.ReceivedCount(replayedRun.IdempotencyKey); got != 1 {
			return drillCMetrics{}, fmt.Errorf("drill C: 重放记录 %s 网关收包次数=%d，期望 1", runID, got)
		}
		if replay, ok := env.gateway.ReplayFlagForIdempotencyKey(replayedRun.IdempotencyKey); ok && replay {
			replayFlagOK++
		}
	}
	if replayFlagOK != len(runIDs) {
		return drillCMetrics{}, fmt.Errorf("drill C: 期望 %d 条重放请求透传 X-Replay=true，实际 %d 条", len(runIDs), replayFlagOK)
	}
	for _, runID := range runIDs {
		original, err := env.store.GetRunByRunID(ctx, runID)
		if err != nil {
			return drillCMetrics{}, fmt.Errorf("drill C: 查询原记录 %s 失败: %w", runID, err)
		}
		if got := env.gateway.ReceivedCount(original.IdempotencyKey); got != cfg.maxRetries {
			return drillCMetrics{}, fmt.Errorf("drill C: 原 DEAD 记录 %s 重放后收到额外下发（收包 %d 次，期望 %d）",
				runID, got, cfg.maxRetries)
		}
	}

	// 校验 TraceID 贯通：原记录与 River 告警任务携带同一 TraceID。
	traceMatched, traceErr := countMatchedAlertTraces(ctx, env.pool, env.projectID, traceIDByRunID)
	if traceErr != nil {
		return drillCMetrics{}, fmt.Errorf("drill C: %w", traceErr)
	}
	if traceMatched != len(runIDs) {
		return drillCMetrics{}, fmt.Errorf("drill C: TraceID 贯通期望 %d 条，实际 %d 条", len(runIDs), traceMatched)
	}

	excerpt, metricsErr := fetchMetrics(ctx, env.callback.metricsURL())
	if metricsErr != nil {
		return drillCMetrics{}, fmt.Errorf("drill C: 抓取 /metrics 失败: %w", metricsErr)
	}

	result := drillCMetrics{
		TaskCount:       len(runIDs),
		RetryAttempts:   retryAttempts,
		DeadCount:       len(runIDs),
		RiverAlerts:     riverAlerts,
		ReplayedCount:   len(replayResult.Replayed),
		ReplayedPending: replayedPending,
		ReplayedFinal:   replayedFinal,
		OriginalMutated: mutated,
		DeadDuration:    deadDuration,
		ReplayDuration:  replayDuration,
		TraceMatched:    traceMatched,
		MetricsExcerpt:  metricExcerptLines(excerpt, metrics.MetricRunsBacklog, metrics.MetricRiverJobsPending, metrics.MetricDispatchTotal),
	}

	printDrillC(result)
	return result, nil
}

// runnerConfig 表示启动 scheduler.Runner 所需的循环参数。
type runnerConfig struct {
	planInterval     time.Duration
	pollInterval     time.Duration
	planBatchSize    int
	claimBatchSize   int
	reclaimInterval  time.Duration
	reclaimBatchSize int
	concurrency      int
	dispatchLeaseTTL time.Duration
}

// runningRunners 管理一组并发 scheduler.Runner 的生命周期。
type runningRunners struct {
	wg sync.WaitGroup
}

// stop 等待全部 Runner 循环优雅退出。
func (r *runningRunners) stop() {
	if r == nil {
		return
	}
	r.wg.Wait()
}

// startRunners 启动 count 个并发 scheduler.Runner；返回的 cancel 用于通知 Runner 优雅停机。
func startRunners(ctx context.Context, env drillEnv, count int, dispatcher *scheduler.Dispatcher, rc runnerConfig) (*runningRunners, context.CancelFunc, error) {
	if count <= 0 {
		return nil, nil, errors.New("drill: Runner 数量必须大于 0")
	}
	runCtx, cancel := context.WithCancel(ctx)
	handle := &runningRunners{}
	for i := 0; i < count; i++ {
		runner, err := scheduler.NewRunner(scheduler.RunnerConfig{
			Store:            env.store,
			Dispatcher:       dispatcher,
			PlanInterval:     rc.planInterval,
			PollInterval:     rc.pollInterval,
			PlanBatchSize:    rc.planBatchSize,
			ClaimBatchSize:   rc.claimBatchSize,
			ReclaimInterval:  rc.reclaimInterval,
			ReclaimBatchSize: rc.reclaimBatchSize,
			Concurrency:      rc.concurrency,
			DispatchLeaseTTL: rc.dispatchLeaseTTL,
			Logger:           env.logger,
		})
		if err != nil {
			cancel()
			return nil, nil, fmt.Errorf("drill: 创建第 %d 个 Runner 失败: %w", i+1, err)
		}
		handle.wg.Add(1)
		go func(idx int) {
			defer handle.wg.Done()
			if runErr := runner.Run(runCtx); runErr != nil && runCtx.Err() == nil {
				env.logger.WarnContext(runCtx, "drill Runner 异常退出",
					slog.Int("runner_index", idx), slog.String("error", runErr.Error()))
			}
		}(i)
	}
	return handle, cancel, nil
}

// startReclaimerLoop 启动仅执行租约回收扫描的后台循环（模拟持续存活的调度器节点）。
func startReclaimerLoop(ctx context.Context, store *scheduler.Store, interval time.Duration, batchSize int) (*runningRunners, context.CancelFunc, error) {
	if store == nil {
		return nil, nil, errors.New("drill: 租约回收循环缺少 Store")
	}
	runCtx, cancel := context.WithCancel(ctx)
	handle := &runningRunners{}
	handle.wg.Add(1)
	go func() {
		defer handle.wg.Done()
		policy := scheduler.BackoffPolicy{Base: 200 * time.Millisecond, Max: 2 * time.Second, JitterRatio: 0.2}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			if _, err := store.ReclaimExpiredLeasesWithPolicy(runCtx, batchSize, policy); err != nil && runCtx.Err() == nil {
				slog.Default().WarnContext(runCtx, "drill 租约回收周期失败", slog.String("error", err.Error()))
			}
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return handle, cancel, nil
}

// claimRunWithRetry 轮询抢占指定 run：RETRY_WAIT 的 next_run_at 带指数退避与抖动，
// 需等待其到期后才能被再次抢占。
func claimRunWithRetry(ctx context.Context, store *scheduler.Store, runID string, lease, timeout time.Duration) (*scheduler.ClaimedRun, error) {
	deadline := time.Now().Add(timeout)
	for {
		claimed, err := store.ClaimDueRuns(ctx, 10, lease)
		if err != nil {
			return nil, fmt.Errorf("抢占失败: %w", err)
		}
		for i := range claimed {
			if claimed[i].RunID == runID {
				return &claimed[i], nil
			}
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("等待执行记录 %s 到期可抢占超时", runID)
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("等待抢占被中断: %w", ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// dispatchClaimedRun 走真实的 ClaimDueRuns + Dispatcher.Dispatch 链路下发指定 run。
func dispatchClaimedRun(ctx context.Context, store *scheduler.Store, dispatcher *scheduler.Dispatcher, runID string, lease time.Duration) error {
	claimed, err := store.ClaimDueRuns(ctx, 10, lease)
	if err != nil {
		return fmt.Errorf("抢占失败: %w", err)
	}
	for i := range claimed {
		if claimed[i].RunID == runID {
			return dispatcher.Dispatch(ctx, claimed[i])
		}
	}
	return fmt.Errorf("未抢占到目标执行记录 %s（本批抢占 %d 条）", runID, len(claimed))
}

// createManualRunForDrill 在指定任务定义下创建一个到期的 PENDING 执行记录。
func createManualRunForDrill(ctx context.Context, env drillEnv, jobKey, suffix, traceID string) (scheduler.JobRun, error) {
	return env.store.CreateManualRun(ctx, scheduler.CreateManualRunParams{
		ProjectID:      env.projectID,
		JobKey:         jobKey,
		IdempotencyKey: fmt.Sprintf("%s:%s:%s:%d", env.projectID, jobKey, suffix, time.Now().UnixNano()),
		TraceID:        traceID,
		ScheduledAt:    time.Now().UTC().Add(-time.Second),
	})
}

// invokeCallback 通过真实 httpcallback 入口发起一次回调（携带触发时下发的 callback token），
// 并解析响应体中的 result 字段（succeeded / already_finalized / ignored_stale_attempt 等）。
func invokeCallback(ctx context.Context, env drillEnv, runID string, attempt int, status string) (result string, err error) {
	run, getErr := env.store.GetRunByRunID(ctx, runID)
	if getErr != nil {
		return "", getErr
	}
	callbackToken := env.gateway.CallbackToken(run.RunID)
	if callbackToken == "" {
		return "", fmt.Errorf("drill: 未记录 run %s 的回调令牌", runID)
	}
	body := fmt.Sprintf(`{"run_id":%q,"attempt":%d,"status":%q,"code":"OK","message":"drill callback","finished_at":%q}`,
		runID, attempt, status, time.Now().UTC().Format(time.RFC3339Nano))
	req, reqErr := http.NewRequestWithContext(ctx, http.MethodPost,
		env.callback.baseURL()+"/"+runID, strings.NewReader(body))
	if reqErr != nil {
		return "", reqErr
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	req.Header.Set("X-Project-ID", run.ProjectID)
	req.Header.Set("X-Callback-Token", callbackToken)
	req.Header.Set("X-Trace-ID", run.TraceID)
	resp, doErr := http.DefaultClient.Do(req)
	if doErr != nil {
		return "", doErr
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	respBody, readErr := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	if readErr != nil {
		return "", readErr
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("回调入口返回 %d: %s", resp.StatusCode, string(respBody))
	}
	return parseResultField(respBody), nil
}

// parseResultField 从回调入口响应 JSON 中提取 data.result 字段。
func parseResultField(body []byte) string {
	const marker = `"result":`
	text := string(body)
	idx := strings.Index(text, marker)
	if idx < 0 {
		return strings.TrimSpace(text)
	}
	rest := strings.TrimSpace(text[idx+len(marker):])
	if strings.HasPrefix(rest, `"`) {
		rest = rest[1:]
		if end := strings.IndexByte(rest, '"'); end >= 0 {
			return rest[:end]
		}
	}
	return strings.TrimSpace(text)
}

// countingMetrics 包装真实 metrics.Recorder，将调度领域的投递与租约回收观测
// 转发至真实 Recorder（供 /metrics 抓取），保证演练指标与生产口径一致。
type countingMetrics struct {
	*metrics.Recorder
	mu sync.Mutex
}

// newCountingMetrics 创建包装真实 Recorder 的观测适配器。
func newCountingMetrics(recorder *metrics.Recorder) *countingMetrics {
	return &countingMetrics{Recorder: recorder}
}

// IncLeaseReclaimed 递增真实指标并同步本地计数（互斥保护，便于并发演练安全调用）。
func (c *countingMetrics) IncLeaseReclaimed(stage, action string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.Recorder != nil {
		c.Recorder.IncLeaseReclaimed(stage, action)
	}
}

// percentiles 将延迟样本排序后计算 P50 / P95 / P99 百分位。
func percentiles(durations []time.Duration) (p50, p95, p99 time.Duration) {
	if len(durations) == 0 {
		return 0, 0, 0
	}
	sorted := make([]time.Duration, len(durations))
	copy(sorted, durations)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	return percentileOf(sorted, 0.50), percentileOf(sorted, 0.95), percentileOf(sorted, 0.99)
}

// percentileOf 计算已排序样本的最近秩百分位。
func percentileOf(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// queryAttemptDurations 查询指定项目/任务下全部投递耗时（duration_ms）。
func queryAttemptDurations(ctx context.Context, pool *pgxpool.Pool, projectID, jobKey string) ([]time.Duration, error) {
	rows, err := pool.Query(ctx, `
SELECT a.duration_ms
FROM job_attempts a
JOIN job_runs r ON r.run_id = a.run_id
WHERE r.project_id = $1 AND r.job_key = $2
ORDER BY a.id ASC
`, projectID, jobKey)
	if err != nil {
		return nil, fmt.Errorf("查询投递耗时失败: %w", err)
	}
	defer rows.Close()
	durations := make([]time.Duration, 0)
	for rows.Next() {
		var ms int64
		if scanErr := rows.Scan(&ms); scanErr != nil {
			return nil, fmt.Errorf("扫描投递耗时失败: %w", scanErr)
		}
		durations = append(durations, time.Duration(ms)*time.Millisecond)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("遍历投递耗时失败: %w", err)
	}
	return durations, nil
}

// maxAttemptsCount 返回指定记录中最高的 attempt 值。
func maxAttemptsCount(ctx context.Context, pool *pgxpool.Pool, runIDs []string) (int, error) {
	var maxAttempt int
	err := pool.QueryRow(ctx, `
SELECT COALESCE(MAX(attempt), 0)
FROM job_runs
WHERE run_id = ANY($1::text[])
`, runIDs).Scan(&maxAttempt)
	if err != nil {
		return 0, fmt.Errorf("统计最大 attempt 失败: %w", err)
	}
	return maxAttempt, nil
}

// countStatuses 统计给定 run_id 中处于指定状态的条数。
func countStatuses(ctx context.Context, pool *pgxpool.Pool, runIDs []string, status string) (int, error) {
	var count int
	err := pool.QueryRow(ctx, `
SELECT COUNT(*)
FROM job_runs
WHERE run_id = ANY($1::text[]) AND status = $2
`, runIDs, status).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("统计状态 %s 失败: %w", status, err)
	}
	return count, nil
}

// waitForStatuses 轮询等待所有指定 run 进入目标状态；超时返回包含当前分布的错误。
func waitForStatuses(ctx context.Context, store *scheduler.Store, projectID, jobKey string, runIDs []string, want string, timeout, interval time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("等待状态 %s 被中断: %w", want, err)
		}
		runs, err := store.ListJobRuns(ctx, scheduler.JobRunFilter{
			ProjectID: projectID,
			JobKey:    jobKey,
			Limit:     200,
		})
		if err != nil {
			return fmt.Errorf("查询执行记录失败: %w", err)
		}
		wantSet := make(map[string]bool, len(runIDs))
		for _, id := range runIDs {
			wantSet[id] = true
		}
		matched := 0
		counts := make(map[string]int)
		for i := range runs {
			if !wantSet[runs[i].RunID] {
				continue
			}
			counts[runs[i].Status]++
			if runs[i].Status == want {
				matched++
			}
		}
		if matched == len(runIDs) && len(runIDs) > 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("等待 %d 条记录进入 %s 超时（当前分布：%s）", len(runIDs), want, formatStatusCounts(counts))
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("等待状态 %s 被中断: %w", want, ctx.Err())
		case <-time.After(interval):
		}
	}
}

// formatStatusCounts 将状态分布格式化为稳定的可读文本。
func formatStatusCounts(counts map[string]int) string {
	if len(counts) == 0 {
		return "{}"
	}
	statuses := make([]string, 0, len(counts))
	for status := range counts {
		statuses = append(statuses, status)
	}
	sort.Strings(statuses)
	parts := make([]string, 0, len(statuses))
	for _, status := range statuses {
		parts = append(parts, fmt.Sprintf("%s=%d", status, counts[status]))
	}
	return strings.Join(parts, ",")
}

// countRiverAlerts 统计指定 run_id 对应的 River scheduler.alert 任务数。
func countRiverAlerts(ctx context.Context, pool *pgxpool.Pool, projectID string, runIDs ...string) (int, error) {
	var count int
	err := pool.QueryRow(ctx, `
SELECT COUNT(*)
FROM river_job
WHERE kind = $1
  AND args->>'project_id' = $2
  AND args->>'run_id' = ANY($3::text[])
`, alert.JobKind, projectID, runIDs).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("统计 River 告警任务失败: %w", err)
	}
	return count, nil
}

// countMatchedAlertTraces 统计原记录与其 River 告警任务 TraceID 一致的条数。
func countMatchedAlertTraces(ctx context.Context, pool *pgxpool.Pool, projectID string, traceByRunID map[string]string) (int, error) {
	matched := 0
	for runID, traceID := range traceByRunID {
		var alertTrace string
		err := pool.QueryRow(ctx, `
SELECT COALESCE((
  SELECT args->>'trace_id'
  FROM river_job
  WHERE kind = $1
    AND args->>'project_id' = $2
    AND args->>'run_id' = $3
  ORDER BY id DESC
  LIMIT 1
), '')
`, alert.JobKind, projectID, runID).Scan(&alertTrace)
		if err != nil {
			return 0, fmt.Errorf("查询告警 TraceID 失败: %w", err)
		}
		if alertTrace == traceID {
			matched++
		}
	}
	return matched, nil
}

// snapshotRuns 为指定 run_id 生成用于不可变性比对的快照文本（含状态、attempt、错误、完成时间等关键字段）。
func snapshotRuns(ctx context.Context, pool *pgxpool.Pool, runIDs []string) (map[string]string, error) {
	rows, err := pool.Query(ctx, `
SELECT run_id, status, attempt, COALESCE(last_http_status, 0), last_error,
  COALESCE(to_char(finished_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US'), ''),
  COALESCE(parent_run_id, ''), is_replay, lease_until IS NULL,
  to_char(updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US')
FROM job_runs
WHERE run_id = ANY($1::text[])
ORDER BY run_id ASC
`, runIDs)
	if err != nil {
		return nil, fmt.Errorf("查询 DEAD 现场快照失败: %w", err)
	}
	defer rows.Close()
	snapshots := make(map[string]string, len(runIDs))
	for rows.Next() {
		var (
			runID, status, lastError, finishedAt, parentRun, updatedAt string
			attempt, httpStatus                                        int
			isReplay, leaseIsNull                                      bool
		)
		if scanErr := rows.Scan(&runID, &status, &attempt, &httpStatus, &lastError,
			&finishedAt, &parentRun, &isReplay, &leaseIsNull, &updatedAt); scanErr != nil {
			return nil, fmt.Errorf("扫描 DEAD 现场快照失败: %w", scanErr)
		}
		snapshots[runID] = fmt.Sprintf("%s|%d|%d|%s|%s|%s|%v|%v|%s",
			status, attempt, httpStatus, lastError, finishedAt, parentRun, isReplay, leaseIsNull, updatedAt)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("遍历 DEAD 现场快照失败: %w", err)
	}
	return snapshots, nil
}

// fetchMetrics 抓取本地 /metrics 文本。
func fetchMetrics(parentCtx context.Context, metricsURL string) (string, error) {
	ctx, cancel := context.WithTimeout(parentCtx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, metricsURL, http.NoBody)
	if err != nil {
		return "", err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("/metrics 返回状态码 %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", err
	}
	return string(body), nil
}

// metricLine 在 Prometheus 文本中查找包含全部标签片段且非注释的指定指标行。
func metricLine(excerpt, metricName string, mustContain ...string) string {
	for _, line := range strings.Split(excerpt, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		if !strings.HasPrefix(trimmed, metricName+"{") && trimmed != metricName {
			continue
		}
		all := true
		for _, fragment := range mustContain {
			if !strings.Contains(trimmed, fragment) {
				all = false
				break
			}
		}
		if all {
			return trimmed
		}
	}
	return ""
}

// metricsLineValue 解析 Prometheus 文本行末尾的数值。
func metricsLineValue(line string) float64 {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return 0
	}
	idx := strings.LastIndexAny(trimmed, " \t")
	if idx < 0 {
		return 0
	}
	value, err := strconv.ParseFloat(strings.TrimSpace(trimmed[idx+1:]), 64)
	if err != nil {
		return 0
	}
	return value
}

// metricExcerptLines 抽取指定指标前缀（含直方图分桶与 _total/_count 后缀）的非注释行，用于报告摘录。
func metricExcerptLines(excerpt string, metricPrefixes ...string) string {
	lines := make([]string, 0, 40)
	for _, line := range strings.Split(excerpt, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		for _, prefix := range metricPrefixes {
			if strings.HasPrefix(trimmed, prefix) {
				lines = append(lines, trimmed)
				break
			}
		}
	}
	return strings.Join(lines, "\n")
}
