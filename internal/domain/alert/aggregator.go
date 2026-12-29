package alert

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lize-y/x1ayu_job/internal/platform/notify"
	"github.com/lize-y/x1ayu_job/internal/platform/observability"
)

const (
	maxTrackedJobKeys      = 20
	maxSampleRuns          = 5
	maxFlushFailures       = 3
	rateLimitMinSnooze     = 60 * time.Second
	normalRetryDelay       = 15 * time.Second
	backgroundFlushTimeout = 10 * time.Second
)

// PolicyProvider 提供带内存兜底的动态告警策略读取能力。
type PolicyProvider interface {
	GetCachedPolicy(ctx context.Context) Policy
}

// MetricsRecorder 抽象告警聚合器的可观测指标记录接口（在消费端定义最小接口）。
type MetricsRecorder interface {
	IncAlertReceived(eventType string)
	IncAlertSent(eventType string, aggregated bool)
	AddAlertSuppressed(eventType string, count int)
}

// Target 表示单次钉钉发送的目标机器人凭证。
type Target struct {
	WebhookURL string
	Secret     string
}

// Event 表示进入告警聚合引擎的一条标准化告警事件。
type Event struct {
	TraceID      string
	EventType    string
	ProjectID    string
	JobKey       string
	RunID        string
	Attempt      int
	ErrorMessage string
	OccurredAt   time.Time
}

// AggregatorConfig 表示内存告警聚合与退避引擎的构造配置。
type AggregatorConfig struct {
	// Policies 为可选动态策略读取器；为空时使用 DefaultPolicy()。
	Policies PolicyProvider
	// DefaultWebhookURL 为环境变量注入的全局默认钉钉机器人 Webhook（用于 DB_ERROR 直发）。
	DefaultWebhookURL string
	// DefaultSecret 为环境变量注入的全局默认钉钉机器人加签密钥。
	DefaultSecret string
	// NotifierFactory 为可选钉钉发送器工厂，便于单元测试注入替身。
	NotifierFactory NotifierFactory
	// Metrics 为可选 Prometheus 指标记录器。
	Metrics MetricsRecorder
	// Logger 为结构化日志器，为 nil 时使用 slog.Default()。
	Logger *slog.Logger
	// AppEnv 为告警消息中的运行环境标识。
	AppEnv string
	// Timeout 为单次钉钉请求超时，<=0 时使用默认 5 秒。
	Timeout time.Duration
	// Now 为时间基准函数，为 nil 时使用 time.Now。
	Now func() time.Time
}

type aggKey struct {
	projectID string
	eventType string
}

type sampleRun struct {
	runID        string
	jobKey       string
	attempt      int
	traceID      string
	errorMessage string
	occurredAt   time.Time
}

type aggBucket struct {
	target              Target
	pendingCount        int
	firstOccurredAt     time.Time
	lastOccurredAt      time.Time
	jobCounts           map[string]int
	samples             []sampleRun
	backoffLevel        int
	lastSentAt          time.Time
	nextAllowedAt       time.Time
	consecutiveFailures int
	timer               *time.Timer
}

type flushSnapshot struct {
	key             aggKey
	target          Target
	count           int
	firstOccurredAt time.Time
	lastOccurredAt  time.Time
	jobCounts       map[string]int
	samples         []sampleRun
	backoffLevel    int
}

// Aggregator 实现基于内存的同接入点同类型告警窗口聚合与指数退避抑制，
// 零数据库写依赖，并在进程优雅停机时冲刷所有待发聚合桶。
type Aggregator struct {
	policies        PolicyProvider
	defaultTarget   Target
	notifierFactory NotifierFactory
	metrics         MetricsRecorder
	logger          *slog.Logger
	appEnv          string
	timeout         time.Duration
	now             func() time.Time

	mu      sync.Mutex
	buckets map[aggKey]*aggBucket
	closed  bool
	wg      sync.WaitGroup
}

// NewAggregator 创建内存告警聚合与退避引擎。
func NewAggregator(cfg AggregatorConfig) *Aggregator {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = notify.DefaultDingTalkTimeout
	}
	factory := cfg.NotifierFactory
	if factory == nil {
		factory = defaultNotifierFactory
	}
	appEnv := strings.TrimSpace(cfg.AppEnv)
	if appEnv == "" {
		appEnv = "dev"
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Aggregator{
		policies: cfg.Policies,
		defaultTarget: Target{
			WebhookURL: strings.TrimSpace(cfg.DefaultWebhookURL),
			Secret:     strings.TrimSpace(cfg.DefaultSecret),
		},
		notifierFactory: factory,
		metrics:         cfg.Metrics,
		logger:          logger,
		appEnv:          appEnv,
		timeout:         timeout,
		now:             nowFn,
		buckets:         make(map[aggKey]*aggBucket),
	}
}

// SetMetricsRecorder 注入告警收敛指标记录器；可在初始化阶段装配。
func (a *Aggregator) SetMetricsRecorder(recorder MetricsRecorder) {
	if a == nil {
		return
	}
	a.mu.Lock()
	a.metrics = recorder
	a.mu.Unlock()
}

func (a *Aggregator) currentPolicy(ctx context.Context) Policy {
	if a == nil || a.policies == nil {
		return DefaultPolicy()
	}
	return a.policies.GetCachedPolicy(ctx)
}

// Submit 提交一条告警事件到聚合引擎。
// 当聚合关闭时同步直发并返回错误；当聚合开启时按窗口与指数退避策略缓冲并异步外发。
func (a *Aggregator) Submit(ctx context.Context, target Target, event Event) error {
	if a == nil {
		return errors.New("alert: 告警聚合器未初始化")
	}
	target.WebhookURL = strings.TrimSpace(target.WebhookURL)
	if target.WebhookURL == "" {
		return nil
	}
	if event.OccurredAt.IsZero() {
		event.OccurredAt = a.now().UTC()
	} else {
		event.OccurredAt = event.OccurredAt.UTC()
	}
	if a.metrics != nil {
		a.metrics.IncAlertReceived(event.EventType)
	}

	policy := a.currentPolicy(ctx)
	if !policy.AggEnabled {
		if err := a.sendSingle(ctx, target, event); err != nil {
			return err
		}
		if a.metrics != nil {
			a.metrics.IncAlertSent(event.EventType, false)
		}
		return nil
	}

	key := aggKey{
		projectID: event.ProjectID,
		eventType: event.EventType,
	}
	now := a.now().UTC()
	resetAfter := time.Duration(policy.BackoffResetSec) * time.Second
	window := time.Duration(policy.AggWindowSec) * time.Second

	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return a.sendSingle(ctx, target, event)
	}
	bucket := a.buckets[key]
	if bucket == nil {
		bucket = &aggBucket{}
		a.buckets[key] = bucket
	}
	if bucket.pendingCount == 0 && !bucket.lastSentAt.IsZero() && now.Sub(bucket.lastSentAt) >= resetAfter {
		bucket.backoffLevel = 0
		bucket.nextAllowedAt = time.Time{}
		bucket.consecutiveFailures = 0
	}
	bucket.target = target
	appendEventToBucket(bucket, event)

	// 若窗口为 0 且处于冷启动首条，则立即摘出快照同步发送并进入第 1 阶退避。
	if window == 0 && bucket.backoffLevel == 0 && bucket.pendingCount == 1 && !now.Before(bucket.nextAllowedAt) {
		snap := detachSnapshot(key, bucket)
		a.mu.Unlock()
		a.deliverSnapshot(ctx, snap, policy, false)
		return nil
	}

	if bucket.timer == nil {
		fireAt := now.Add(window)
		if now.Before(bucket.nextAllowedAt) {
			fireAt = bucket.nextAllowedAt
		}
		delay := max(fireAt.Sub(now), time.Millisecond)
		a.scheduleTimerLocked(context.WithoutCancel(ctx), key, bucket, delay)
	}
	a.mu.Unlock()
	return nil
}

// ReportDBError 上报数据库连接或执行异常，绕过 River 队列与数据库直接走环境变量全局机器人聚合外发。
func (a *Aggregator) ReportDBError(ctx context.Context, component string, err error) {
	if a == nil || err == nil {
		return
	}
	if a.defaultTarget.WebhookURL == "" {
		return
	}
	policy := a.currentPolicy(ctx)
	if !policy.Enabled || !policy.NotifyOnDBError {
		return
	}
	comp := strings.TrimSpace(component)
	if comp == "" {
		comp = "database"
	}
	event := Event{
		TraceID:      observability.TraceIDFromContext(ctx),
		EventType:    EventTypeDBError,
		ProjectID:    "system",
		JobKey:       comp,
		RunID:        "db-error",
		Attempt:      0,
		ErrorMessage: err.Error(),
		OccurredAt:   a.now().UTC(),
	}
	if submitErr := a.Submit(ctx, a.defaultTarget, event); submitErr != nil {
		a.logger.WarnContext(ctx, "发送数据库异常告警失败",
			slog.String("component", comp),
			slog.String("error", submitErr.Error()),
		)
	}
}

// Close 在进程优雅停机时停止所有待触发定时器，并尽力将内存中尚未发出的聚合桶冲刷至钉钉。
func (a *Aggregator) Close(ctx context.Context) error {
	if a == nil {
		return nil
	}
	if ctx == nil {
		return errors.New("alert: Close 需要非空 context")
	}

	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return nil
	}
	a.closed = true
	pending := make([]flushSnapshot, 0, len(a.buckets))
	for key, bucket := range a.buckets {
		if bucket.timer != nil {
			bucket.timer.Stop()
			bucket.timer = nil
		}
		if bucket.pendingCount > 0 {
			pending = append(pending, detachSnapshot(key, bucket))
		}
	}
	a.mu.Unlock()

	// 等待在途的定时器回调结束。
	done := make(chan struct{})
	go func() {
		a.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		return ctx.Err()
	}

	policy := a.currentPolicy(ctx)
	for i := range pending {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		a.deliverSnapshot(ctx, pending[i], policy, true)
	}
	return nil
}

func (a *Aggregator) scheduleTimerLocked(baseCtx context.Context, key aggKey, bucket *aggBucket, delay time.Duration) {
	bucket.timer = time.AfterFunc(delay, func() {
		a.flushKey(baseCtx, key)
	})
}

func (a *Aggregator) flushKey(baseCtx context.Context, key aggKey) {
	a.wg.Add(1)
	defer a.wg.Done()

	ctx, cancel := context.WithTimeout(baseCtx, backgroundFlushTimeout)
	defer cancel()

	now := a.now().UTC()
	a.mu.Lock()
	bucket := a.buckets[key]
	if bucket == nil || bucket.pendingCount == 0 {
		if bucket != nil {
			bucket.timer = nil
		}
		a.mu.Unlock()
		return
	}
	bucket.timer = nil
	if !a.closed && now.Before(bucket.nextAllowedAt) {
		a.scheduleTimerLocked(baseCtx, key, bucket, max(bucket.nextAllowedAt.Sub(now), time.Millisecond))
		a.mu.Unlock()
		return
	}
	snap := detachSnapshot(key, bucket)
	a.mu.Unlock()

	policy := a.currentPolicy(ctx)
	a.deliverSnapshot(ctx, snap, policy, false)
}

func (a *Aggregator) deliverSnapshot(ctx context.Context, snap flushSnapshot, policy Policy, shuttingDown bool) {
	if snap.count <= 0 || snap.target.WebhookURL == "" {
		return
	}

	nextLevel := snap.backoffLevel + 1
	nextCooldown := computeBackoffDuration(policy.BackoffBaseSec, policy.BackoffMaxSec, nextLevel)
	now := a.now().UTC()

	var err error
	if snap.count == 1 && len(snap.samples) == 1 {
		s := snap.samples[0]
		err = a.sendSingle(ctx, snap.target, Event{
			TraceID:      s.traceID,
			EventType:    snap.key.eventType,
			ProjectID:    snap.key.projectID,
			JobKey:       s.jobKey,
			RunID:        s.runID,
			Attempt:      s.attempt,
			ErrorMessage: s.errorMessage,
			OccurredAt:   s.occurredAt,
		})
	} else {
		err = a.sendAggregated(ctx, snap, nextLevel, now.Add(nextCooldown))
	}

	if err == nil {
		if a.metrics != nil {
			a.metrics.IncAlertSent(snap.key.eventType, snap.count > 1)
			if snap.count > 1 {
				a.metrics.AddAlertSuppressed(snap.key.eventType, snap.count-1)
			}
		}
		a.logger.InfoContext(ctx, "钉钉告警发送成功",
			slog.String("project_id", snap.key.projectID),
			slog.String("event_type", snap.key.eventType),
			slog.Int("count", snap.count),
			slog.Int("backoff_level", nextLevel),
		)

		a.mu.Lock()
		bucket := a.buckets[snap.key]
		if bucket != nil {
			bucket.backoffLevel = nextLevel
			bucket.lastSentAt = now
			bucket.nextAllowedAt = now.Add(nextCooldown)
			bucket.consecutiveFailures = 0
			if !a.closed && bucket.pendingCount > 0 && bucket.timer == nil {
				a.scheduleTimerLocked(context.WithoutCancel(ctx), snap.key, bucket, max(bucket.nextAllowedAt.Sub(now), time.Millisecond))
			}
		}
		a.mu.Unlock()
		return
	}

	a.logger.WarnContext(ctx, "发送聚合钉钉告警失败",
		slog.String("project_id", snap.key.projectID),
		slog.String("event_type", snap.key.eventType),
		slog.Int("count", snap.count),
		slog.Bool("rate_limited", errors.Is(err, notify.ErrRateLimited)),
		slog.String("error", err.Error()),
	)
	if shuttingDown {
		return
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return
	}
	bucket := a.buckets[snap.key]
	if bucket == nil {
		bucket = &aggBucket{target: snap.target}
		a.buckets[snap.key] = bucket
	}
	if errors.Is(err, notify.ErrRateLimited) {
		mergeSnapshotBack(bucket, snap)
		snooze := max(rateLimitMinSnooze, nextCooldown)
		bucket.nextAllowedAt = now.Add(snooze)
		if bucket.timer == nil {
			a.scheduleTimerLocked(context.WithoutCancel(ctx), snap.key, bucket, snooze)
		}
		return
	}

	bucket.consecutiveFailures++
	if bucket.consecutiveFailures <= maxFlushFailures {
		mergeSnapshotBack(bucket, snap)
		if bucket.timer == nil {
			a.scheduleTimerLocked(context.WithoutCancel(ctx), snap.key, bucket, normalRetryDelay)
		}
	}
}

func (a *Aggregator) sendSingle(ctx context.Context, target Target, event Event) error {
	notifier, err := a.notifierFactory(target.WebhookURL, target.Secret, a.timeout)
	if err != nil {
		return errors.New("alert: 初始化钉钉告警发送器失败")
	}
	title, level := alertTitleAndLevel(event.EventType)
	occurredAt := event.OccurredAt
	if occurredAt.IsZero() {
		occurredAt = a.now().UTC()
	}
	msg := notify.Alert{
		Title:      title,
		Level:      level,
		Env:        a.appEnv,
		ProjectID:  event.ProjectID,
		JobKey:     event.JobKey,
		RunID:      event.RunID,
		Attempt:    event.Attempt,
		TraceID:    event.TraceID,
		Summary:    event.ErrorMessage,
		OccurredAt: occurredAt,
	}
	if err := notifier.Send(ctx, msg); err != nil {
		return fmt.Errorf("alert: 发送钉钉告警失败: %w", err)
	}
	return nil
}

func (a *Aggregator) sendAggregated(ctx context.Context, snap flushSnapshot, nextLevel int, nextAllowedAt time.Time) error {
	notifier, err := a.notifierFactory(snap.target.WebhookURL, snap.target.Secret, a.timeout)
	if err != nil {
		return errors.New("alert: 初始化钉钉告警发送器失败")
	}
	baseTitle, level := alertTitleAndLevel(snap.key.eventType)
	title := fmt.Sprintf("[聚合 x%d] %s", snap.count, baseTitle)
	body := buildAggregatedMarkdown(title, level, a.appEnv, snap, nextLevel, nextAllowedAt)
	msg := notify.Alert{
		Title:        title,
		Level:        level,
		Env:          a.appEnv,
		ProjectID:    snap.key.projectID,
		OccurredAt:   snap.lastOccurredAt,
		MarkdownBody: body,
	}
	if err := notifier.Send(ctx, msg); err != nil {
		return fmt.Errorf("alert: 发送聚合钉钉告警失败: %w", err)
	}
	return nil
}

func alertTitleAndLevel(eventType string) (title, level string) {
	switch eventType {
	case EventTypeLeaseExpired:
		return "任务租约超时（LEASE_EXPIRED）", "warn"
	case EventTypeDBError:
		return "数据库异常（DB_ERROR）", "error"
	default:
		return "任务进入死信（DEAD）", "error"
	}
}

// computeBackoffDuration 按指数退避公式 base * 2^(level-1) 计算静默时长并封顶在 maxSec。
func computeBackoffDuration(baseSec, maxSec, level int) time.Duration {
	if baseSec <= 0 {
		baseSec = 60
	}
	if maxSec < baseSec {
		maxSec = baseSec
	}
	if level <= 1 {
		return time.Duration(baseSec) * time.Second
	}
	seconds := int64(baseSec)
	limit := int64(maxSec)
	for i := 1; i < level && seconds < limit; i++ {
		if seconds > limit/2 {
			seconds = limit
			break
		}
		seconds *= 2
	}
	if seconds > limit {
		seconds = limit
	}
	return time.Duration(seconds) * time.Second
}

func appendEventToBucket(bucket *aggBucket, event Event) {
	bucket.pendingCount++
	if bucket.firstOccurredAt.IsZero() || event.OccurredAt.Before(bucket.firstOccurredAt) {
		bucket.firstOccurredAt = event.OccurredAt
	}
	if event.OccurredAt.After(bucket.lastOccurredAt) {
		bucket.lastOccurredAt = event.OccurredAt
	}
	if jobKey := strings.TrimSpace(event.JobKey); jobKey != "" {
		if bucket.jobCounts == nil {
			bucket.jobCounts = make(map[string]int)
		}
		if _, exists := bucket.jobCounts[jobKey]; exists || len(bucket.jobCounts) < maxTrackedJobKeys {
			bucket.jobCounts[jobKey]++
		}
	}
	sample := sampleRun{
		runID:        event.RunID,
		jobKey:       event.JobKey,
		attempt:      event.Attempt,
		traceID:      event.TraceID,
		errorMessage: notify.SanitizeSummary(event.ErrorMessage, 160),
		occurredAt:   event.OccurredAt,
	}
	if len(bucket.samples) < maxSampleRuns {
		bucket.samples = append(bucket.samples, sample)
	} else {
		// 保留最新样例，覆盖最旧一条。
		copy(bucket.samples, bucket.samples[1:])
		bucket.samples[maxSampleRuns-1] = sample
	}
}

func detachSnapshot(key aggKey, bucket *aggBucket) flushSnapshot {
	snap := flushSnapshot{
		key:             key,
		target:          bucket.target,
		count:           bucket.pendingCount,
		firstOccurredAt: bucket.firstOccurredAt,
		lastOccurredAt:  bucket.lastOccurredAt,
		jobCounts:       bucket.jobCounts,
		samples:         bucket.samples,
		backoffLevel:    bucket.backoffLevel,
	}
	bucket.pendingCount = 0
	bucket.firstOccurredAt = time.Time{}
	bucket.lastOccurredAt = time.Time{}
	bucket.jobCounts = nil
	bucket.samples = nil
	return snap
}

func mergeSnapshotBack(bucket *aggBucket, snap flushSnapshot) {
	bucket.pendingCount += snap.count
	if bucket.firstOccurredAt.IsZero() || (!snap.firstOccurredAt.IsZero() && snap.firstOccurredAt.Before(bucket.firstOccurredAt)) {
		bucket.firstOccurredAt = snap.firstOccurredAt
	}
	if snap.lastOccurredAt.After(bucket.lastOccurredAt) {
		bucket.lastOccurredAt = snap.lastOccurredAt
	}
	if len(snap.jobCounts) > 0 {
		if bucket.jobCounts == nil {
			bucket.jobCounts = make(map[string]int, len(snap.jobCounts))
		}
		for k, v := range snap.jobCounts {
			if _, exists := bucket.jobCounts[k]; exists || len(bucket.jobCounts) < maxTrackedJobKeys {
				bucket.jobCounts[k] += v
			}
		}
	}
	if len(bucket.samples) < maxSampleRuns && len(snap.samples) > 0 {
		need := maxSampleRuns - len(bucket.samples)
		start := max(len(snap.samples)-need, 0)
		bucket.samples = append(snap.samples[start:], bucket.samples...)
	}
}

func buildAggregatedMarkdown(title, level, env string, snap flushSnapshot, nextLevel int, nextAllowedAt time.Time) string {
	lines := []string{
		"### " + title,
		"- **环境**: " + notify.SanitizeSummary(env, 32),
		"- **级别**: " + notify.SanitizeSummary(level, 32),
		"- **项目**: " + notify.SanitizeSummary(snap.key.projectID, 128),
		fmt.Sprintf("- **触发次数**: %d 次（%s ~ %s）",
			snap.count,
			snap.firstOccurredAt.UTC().Format(time.RFC3339),
			snap.lastOccurredAt.UTC().Format(time.RFC3339),
		),
	}

	if topJobs := formatTopJobKeys(snap.jobCounts, 5); topJobs != "" {
		lines = append(lines, "- **影响任务**: "+topJobs)
	}

	if len(snap.samples) > 0 {
		lines = append(lines, "- **最新样例**:")
		for _, s := range snap.samples {
			errText := s.errorMessage
			if errText == "" {
				errText = "无补充摘要"
			}
			lines = append(lines, fmt.Sprintf("  - `%s` / `%s` (attempt=%d, trace=`%s`): %s",
				notify.SanitizeSummary(s.runID, 64),
				notify.SanitizeSummary(s.jobKey, 64),
				s.attempt,
				notify.SanitizeSummary(s.traceID, 64),
				errText,
			))
		}
	}

	lines = append(lines, fmt.Sprintf("- **退避状态**: 第 %d 阶静默（下次最早发送：%s，期间同类告警将继续聚合）",
		nextLevel, nextAllowedAt.UTC().Format(time.RFC3339)))

	return strings.Join(lines, "\n")
}

func formatTopJobKeys(counts map[string]int, limit int) string {
	if len(counts) == 0 {
		return ""
	}
	type pair struct {
		key   string
		count int
	}
	list := make([]pair, 0, len(counts))
	for k, v := range counts {
		list = append(list, pair{key: k, count: v})
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].count != list[j].count {
			return list[i].count > list[j].count
		}
		return list[i].key < list[j].key
	})
	if len(list) > limit {
		list = list[:limit]
	}
	parts := make([]string, 0, len(list))
	for _, item := range list {
		parts = append(parts, "`"+notify.SanitizeSummary(item.key, 64)+"` ("+strconv.Itoa(item.count)+")")
	}
	return strings.Join(parts, ", ")
}
