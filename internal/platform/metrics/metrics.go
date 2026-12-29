// Package metrics 提供隔离的 Prometheus 指标注册、采集与导出能力。
//
// 本包独占 github.com/prometheus/client_golang 依赖：使用独立的 *prometheus.Registry
// 而非全局 DefaultRegisterer，避免测试或多次构造时产生重复注册冲突；同时遵守
// internal/platform 单向依赖边界，严禁 import internal/domain 或 internal/transport。
package metrics

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// 5 项核心指标名称，与 docs/roadmap.md 对齐。
const (
	// MetricRunsBacklog 为待调度积压数指标名称，标签 status（PENDING / RETRY_WAIT）。
	MetricRunsBacklog = "x1ayu_job_runs_backlog"
	// MetricDispatchDurationSeconds 为单次 HTTP 投递耗时直方图指标名称，标签 status、http_code。
	MetricDispatchDurationSeconds = "x1ayu_job_dispatch_duration_seconds"
	// MetricDispatchTotal 为 HTTP 投递总计数指标名称，标签 status、http_code。
	MetricDispatchTotal = "x1ayu_job_dispatch_total"
	// MetricLeaseReclaimedTotal 为两阶段租约回收计数指标名称，标签 stage、action。
	MetricLeaseReclaimedTotal = "x1ayu_job_lease_reclaimed_total"
	// MetricRiverJobsPending 为 River 异步队列待处理任务积压数指标名称。
	MetricRiverJobsPending = "x1ayu_job_river_jobs_pending"
	// MetricAlertsReceivedTotal 为告警聚合器接收到的原始告警事件总数。
	MetricAlertsReceivedTotal = "x1ayu_job_alerts_received_total"
	// MetricAlertsSentTotal 为实际外发钉钉的告警消息总数（按事件类型与是否聚合区分）。
	MetricAlertsSentTotal = "x1ayu_job_alerts_sent_total"
	// MetricAlertsSuppressedTotal 为因窗口聚合或退避静默被合并抑制的告警事件总数。
	MetricAlertsSuppressedTotal = "x1ayu_job_alerts_suppressed_total"
)

// 指标标签键常量，统一收敛避免调用方拼写错误。
const (
	// LabelStatus 为执行状态或投递结果标签键。
	LabelStatus = "status"
	// LabelHTTPCode 为下游 HTTP 状态码标签键。
	LabelHTTPCode = "http_code"
	// LabelStage 为租约回收阶段标签键（DISPATCHING / ACCEPTED）。
	LabelStage = "stage"
	// LabelAction 为租约回收目标动作标签键（RETRY_WAIT / DEAD）。
	LabelAction = "action"
	// LabelEventType 为告警事件类型标签键（DEAD / LEASE_EXPIRED / DB_ERROR）。
	LabelEventType = "event_type"
	// LabelAggregated 为外发告警是否为聚合汇总消息标签键（true / false）。
	LabelAggregated = "aggregated"
)

// 标签取值常量，与调度领域状态机枚举保持一致，避免 platform 反向依赖 domain。
const (
	// StatusPending 表示待调度状态。
	StatusPending = "PENDING"
	// StatusRetryWait 表示等待退避重试状态。
	StatusRetryWait = "RETRY_WAIT"
	// StatusSucceeded 表示同步投递成功状态。
	StatusSucceeded = "SUCCEEDED"
	// StatusAccepted 表示异步受理状态。
	StatusAccepted = "ACCEPTED"
	// StatusDead 表示死信终态。
	StatusDead = "DEAD"
	// StageDispatching 表示 DISPATCHING 阶段租约回收。
	StageDispatching = "DISPATCHING"
	// StageAccepted 表示 ACCEPTED 阶段租约回收。
	StageAccepted = "ACCEPTED"
	// ActionRetryWait 表示租约回收后流转到 RETRY_WAIT。
	ActionRetryWait = "RETRY_WAIT"
	// ActionDead 表示租约回收后流转到 DEAD。
	ActionDead = "DEAD"
)

// defaultBacklogTimeout 为指标抓取时执行积压查询的默认超时，避免慢查询拖垮 /metrics。
const defaultBacklogTimeout = 2 * time.Second

// BacklogSnapshot 表示一次实时采集到的待调度与 River 队列积压快照。
type BacklogSnapshot struct {
	// PendingRuns 为 job_runs 中 PENDING 状态的记录数。
	PendingRuns int64
	// RetryWaitRuns 为 job_runs 中 RETRY_WAIT 状态的记录数。
	RetryWaitRuns int64
	// RiverJobsPending 为 river_job 中待处理任务数。
	RiverJobsPending int64
}

// BacklogSnapshotProvider 由调用方注入的实时积压查询函数，抓取 /metrics 时被触发。
type BacklogSnapshotProvider func(ctx context.Context) (BacklogSnapshot, error)

// Config 表示指标采集器构造配置。
type Config struct {
	// BacklogProvider 为可选积压快照查询函数；为空时积压指标默认上报 0。
	BacklogProvider BacklogSnapshotProvider
	// BacklogTimeout 为单次积压查询超时，<=0 时使用默认 2 秒。
	BacklogTimeout time.Duration
	// Logger 为结构化日志器，为 nil 时使用 slog.Default()。
	Logger *slog.Logger
}

// Recorder 封装独立 Registry 上的全部核心指标，并提供 nil 安全的观测方法。
type Recorder struct {
	registry         *prometheus.Registry
	backlogCollector *backlogCollector
	dispatchDuration *prometheus.HistogramVec
	dispatchTotal    *prometheus.CounterVec
	leaseReclaimed   *prometheus.CounterVec
	alertsReceived   *prometheus.CounterVec
	alertsSent       *prometheus.CounterVec
	alertsSuppressed *prometheus.CounterVec
	backlogProvider  BacklogSnapshotProvider
	backlogTimeout   time.Duration
	logger           *slog.Logger
}

// dispatchDurationBuckets 为投递耗时直方图分桶（秒），覆盖 5ms ~ 10s，便于计算 P50/P95/P99。
var dispatchDurationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// NewRecorder 创建使用独立 Registry 的指标采集器并注册全部 5 项核心指标。
//
// 每次构造都创建新的 prometheus.NewRegistry()，不污染全局 DefaultRegisterer；
// 积压指标由轻量 Collector 在 /metrics 抓取时实时查询，无需额外后台轮询循环。
func NewRecorder(cfg Config) *Recorder {
	registry := prometheus.NewRegistry()
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	timeout := cfg.BacklogTimeout
	if timeout <= 0 {
		timeout = defaultBacklogTimeout
	}

	recorder := &Recorder{
		registry: registry,
		dispatchDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    MetricDispatchDurationSeconds,
			Help:    "单次 HTTP 投递耗时分布（秒），用于计算 P50/P95/P99。",
			Buckets: dispatchDurationBuckets,
		}, []string{LabelStatus, LabelHTTPCode}),
		dispatchTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricDispatchTotal,
			Help: "HTTP 投递总次数（按最终状态与 HTTP 状态码区分）。",
		}, []string{LabelStatus, LabelHTTPCode}),
		leaseReclaimed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricLeaseReclaimedTotal,
			Help: "两阶段租约回收次数（按回收阶段与目标动作区分）。",
		}, []string{LabelStage, LabelAction}),
		alertsReceived: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricAlertsReceivedTotal,
			Help: "告警聚合器接收到的原始告警事件总数（按事件类型区分）。",
		}, []string{LabelEventType}),
		alertsSent: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricAlertsSentTotal,
			Help: "实际外发钉钉的告警消息总数（按事件类型与是否聚合区分）。",
		}, []string{LabelEventType, LabelAggregated}),
		alertsSuppressed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricAlertsSuppressedTotal,
			Help: "被窗口聚合或退避静默合并抑制的告警事件总数。",
		}, []string{LabelEventType}),
		backlogProvider: cfg.BacklogProvider,
		backlogTimeout:  timeout,
		logger:          logger,
	}
	recorder.backlogCollector = &backlogCollector{recorder: recorder}

	// backlogCollector 唯一输出 x1ayu_job_runs_backlog 与 x1ayu_job_river_jobs_pending
	// 两个积压指标；其余指标直接由本包注册到独立 Registry。
	for _, collector := range []prometheus.Collector{
		recorder.backlogCollector,
		recorder.dispatchDuration,
		recorder.dispatchTotal,
		recorder.leaseReclaimed,
		recorder.alertsReceived,
		recorder.alertsSent,
		recorder.alertsSuppressed,
	} {
		registry.MustRegister(collector)
	}
	return recorder
}

// Handler 返回导出 Prometheus 文本格式指标的 HTTP 处理器，基于 promhttp.HandlerFor 实现。
// 对 nil 接收者安全：返回 503 而非 panic，便于在未启用指标时安全降级。
func (r *Recorder) Handler() http.Handler {
	if r == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "metrics recorder unavailable", http.StatusServiceUnavailable)
		})
	}
	return promhttp.HandlerFor(r.registry, promhttp.HandlerOpts{
		ErrorHandling: promhttp.ContinueOnError,
		Registry:      r.registry,
	})
}

// ObserveDispatch 记录一次 HTTP 投递的耗时、最终状态与 HTTP 状态码；对 nil 接收者安全。
func (r *Recorder) ObserveDispatch(status string, httpStatus int, duration time.Duration) {
	if r == nil {
		return
	}
	code := statusCodeLabel(httpStatus)
	if duration < 0 {
		duration = 0
	}
	r.dispatchDuration.WithLabelValues(status, code).Observe(duration.Seconds())
	r.dispatchTotal.WithLabelValues(status, code).Inc()
}

// IncLeaseReclaimed 递增一次租约回收计数，按阶段与目标动作区分；对 nil 接收者安全。
func (r *Recorder) IncLeaseReclaimed(stage, action string) {
	if r == nil {
		return
	}
	r.leaseReclaimed.WithLabelValues(stage, action).Inc()
}

// IncAlertReceived 记录一次进入告警聚合器的原始告警事件；对 nil 接收者安全。
func (r *Recorder) IncAlertReceived(eventType string) {
	if r == nil {
		return
	}
	r.alertsReceived.WithLabelValues(eventType).Inc()
}

// IncAlertSent 记录一次实际发往钉钉的告警消息；对 nil 接收者安全。
func (r *Recorder) IncAlertSent(eventType string, aggregated bool) {
	if r == nil {
		return
	}
	r.alertsSent.WithLabelValues(eventType, strconv.FormatBool(aggregated)).Inc()
}

// AddAlertSuppressed 累加因窗口聚合或退避静默合并掉的事件数量；对 nil 接收者安全。
func (r *Recorder) AddAlertSuppressed(eventType string, count int) {
	if r == nil || count <= 0 {
		return
	}
	r.alertsSuppressed.WithLabelValues(eventType).Add(float64(count))
}

// statusCodeLabel 将 HTTP 状态码格式化为标签值；<=0 表示网络错误等未收到响应的情况，统一记为 "0"。
func statusCodeLabel(httpStatus int) string {
	if httpStatus <= 0 {
		return "0"
	}
	return strconv.Itoa(httpStatus)
}

// backlogCollector 为轻量 prometheus.Collector：仅在抓取 /metrics 时实时查询积压数据。
//
// 由于指标名由本 Collector 独占输出，Describe 返回空集合表示非检查型 Collector，
// 由 Registry 在 Gather 时直接调用 Collect 输出两个积压指标。
type backlogCollector struct {
	recorder *Recorder
	mu       sync.Mutex
	last     BacklogSnapshot
}

// Describe 声明为非检查型 Collector，指标描述符在 Collect 阶段直接下发。
func (c *backlogCollector) Describe(_ chan<- *prometheus.Desc) {}

// Collect 在抓取时触发积压查询并输出最新 Gauge 值；查询失败或超时时记录降级日志并保留上次值。
func (c *backlogCollector) Collect(ch chan<- prometheus.Metric) {
	rec := c.recorder
	if rec == nil {
		return
	}

	c.mu.Lock()
	snapshot := c.last
	if rec.backlogProvider != nil {
		// 抓取阶段与请求上下文解耦，使用带 2 秒默认超时的独立 context 控制查询预算。
		queryCtx, cancel := context.WithTimeout(context.Background(), rec.backlogTimeout)
		got, err := rec.backlogProvider(queryCtx)
		cancel()
		if err != nil {
			rec.logger.Warn("采集积压指标失败，已降级保留上次值",
				slog.String("error", err.Error()),
				slog.Duration("timeout", rec.backlogTimeout),
			)
		} else {
			snapshot = got
			c.last = got
		}
	}
	c.mu.Unlock()

	ch <- prometheus.MustNewConstMetric(
		prometheus.NewDesc(MetricRunsBacklog, "当前待调度积压数（按 status 区分 PENDING / RETRY_WAIT）。",
			[]string{LabelStatus}, nil),
		prometheus.GaugeValue, nonNegativeFloat(snapshot.PendingRuns), StatusPending,
	)
	ch <- prometheus.MustNewConstMetric(
		prometheus.NewDesc(MetricRunsBacklog, "当前待调度积压数（按 status 区分 PENDING / RETRY_WAIT）。",
			[]string{LabelStatus}, nil),
		prometheus.GaugeValue, nonNegativeFloat(snapshot.RetryWaitRuns), StatusRetryWait,
	)
	ch <- prometheus.MustNewConstMetric(
		prometheus.NewDesc(MetricRiverJobsPending, "River 异步队列待处理任务积压数（available / retryable / scheduled）。",
			nil, nil),
		prometheus.GaugeValue, nonNegativeFloat(snapshot.RiverJobsPending),
	)
}

func nonNegativeFloat(v int64) float64 {
	if v < 0 {
		return 0
	}
	return float64(v)
}
