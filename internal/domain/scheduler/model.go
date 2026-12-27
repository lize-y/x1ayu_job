// Package scheduler 实现 x1ayu_job 调度核心：Cron 到期规划、PostgreSQL SKIP LOCKED 抢占、
// job_runs 显式状态机、指数退避重试与基于契约 HMAC-SHA256 的 HTTP 下发器。
package scheduler

import (
	"errors"
	"time"

	"github.com/lize-y/x1ayu_job/internal/platform/notify"
)

// job_runs 状态机枚举，与 migrations/00002_init_scheduler_tables.sql 的 CHECK 约束一致。
const (
	RunStatusPending     = "PENDING"
	RunStatusRetryWait   = "RETRY_WAIT"
	RunStatusDispatching = "DISPATCHING"
	RunStatusAccepted    = "ACCEPTED"
	RunStatusSucceeded   = "SUCCEEDED"
	RunStatusDead        = "DEAD"
	RunStatusCanceled    = "CANCELED"
)

// 异步回调处理结果枚举，用于返回给 HTTP 回调入口记录与响应。
const (
	CallbackResultSucceeded        = "succeeded"
	CallbackResultRetryScheduled   = "retry_scheduled"
	CallbackResultDead             = "dead"
	CallbackResultIgnoredStale     = "ignored_stale_attempt"
	CallbackResultAlreadyFinalized = "already_finalized"
)

// job_attempts 投递结果枚举，与 migrations/00002_init_scheduler_tables.sql 的 CHECK 约束一致。
const (
	AttemptOutcomeSent         = "SENT"
	AttemptOutcomeAccepted202  = "ACCEPTED_202"
	AttemptOutcomeSucceeded    = "SUCCEEDED"
	AttemptOutcomeRetryableErr = "RETRYABLE_ERR"
	AttemptOutcomePermanentErr = "PERMANENT_ERR"
	AttemptOutcomeLeaseExpired = "LEASE_EXPIRED"
)

// 接入点、任务定义与请求方法枚举。
const (
	EndpointStatusActive   = "ACTIVE"
	EndpointStatusDisabled = "DISABLED"
	JobStatusEnabled       = "ENABLED"
	JobStatusDisabled      = "DISABLED"
	ScheduleTypeCron       = "CRON"
	ScheduleTypeManual     = "MANUAL"
	HTTPMethodPost         = "POST"
	HTTPMethodPut          = "PUT"
)

// 接入点级告警模式常量复用 platform/notify 的公共常量，避免调度领域与告警领域相互 import。
const (
	// AlertModeGlobal 跟随全局钉钉告警配置。
	AlertModeGlobal = notify.AlertModeGlobal
	// AlertModeCustom 使用接入点专属钉钉机器人配置。
	AlertModeCustom = notify.AlertModeCustom
	// AlertModeDisabled 关闭该接入点的异步告警。
	AlertModeDisabled = notify.AlertModeDisabled
)

// 异步告警事件类型枚举，复用 platform/notify 的公共告警事件常量。
const (
	// AlertEventDead 表示执行记录进入 DEAD 终态。
	AlertEventDead = notify.AlertEventDead
	// AlertEventLeaseExpired 表示租约过期被回收。
	AlertEventLeaseExpired = notify.AlertEventLeaseExpired
)

// 异步回调超时策略枚举，与 migrations/00005_async_lease_policy.sql 的 CHECK 约束一致。
const (
	// AcceptedExpirePolicyDead 表示 ACCEPTED 租约超时后直接转入 DEAD 并告警，不自动起新 attempt。
	AcceptedExpirePolicyDead = "DEAD"
	// AcceptedExpirePolicyRetry 表示 ACCEPTED 租约超时后按 attempt < max_retries 退回 RETRY_WAIT。
	AcceptedExpirePolicyRetry = "RETRY"
)

// 心跳续租结果枚举，用于返回给 HTTP 心跳入口记录与响应。
const (
	// LeaseExtendResultExtended 表示本次心跳成功延长了 ACCEPTED 租约。
	LeaseExtendResultExtended = "extended"
	// LeaseExtendResultIgnoredStale 表示旧 attempt 或非 ACCEPTED 状态的心跳被幂等忽略。
	LeaseExtendResultIgnoredStale = "ignored_stale"
)

// 调度器默认租约与超时预算常量。
const (
	DefaultDispatchLeaseTTL = 60 * time.Second
	DefaultAcceptedLeaseTTL = 300 * time.Second
	DefaultHTTPTimeout      = 5 * time.Second
	DefaultHTTPTimeoutMS    = 5000
	MaxErrorBytes           = 1024
	MaxResponseSummaryBytes = 4096
	// MaxReplayBatchSize 表示单次批量死信重放允许的最大去重后条数。
	MaxReplayBatchSize = 50
	// AcceptedLeaseMaxLifetimeFloor 表示 ACCEPTED 心跳续租总存活时长下限（1 小时）。
	AcceptedLeaseMaxLifetimeFloor = 3600 * time.Second
	// AcceptedLeaseMaxLifetimeTTLFactor 表示总存活时长上限相对于任务 accepted_lease_ttl_sec 的倍率。
	AcceptedLeaseMaxLifetimeTTLFactor = 6
	// MaxHeartbeatProgressBytes 表示心跳 progress_message 落库的最大字节数。
	MaxHeartbeatProgressBytes = 1024
)

// 调度存储与状态机哨兵错误。
var (
	// ErrNotFound 表示目标执行记录、接入点或任务定义不存在。
	ErrNotFound = errors.New("scheduler: 记录不存在")
	// ErrDuplicate 表示唯一约束冲突。
	ErrDuplicate = errors.New("scheduler: 记录已存在")
	// ErrStateConflict 表示当前状态或 attempt 不满足条件更新要求。
	ErrStateConflict = errors.New("scheduler: 执行记录状态或尝试序号不匹配")
	// ErrUnauthorized 表示回调令牌与落库哈希不匹配。
	ErrUnauthorized = errors.New("scheduler: 回调令牌无效")
	// ErrForbidden 表示回调声明的项目归属与执行记录不一致。
	ErrForbidden = errors.New("scheduler: 回调项目归属不匹配")
)

// ProjectEndpoint 表示接入项目及其双 Key HMAC 签名配置。
type ProjectEndpoint struct {
	ID              int64
	ProjectID       string
	Name            string
	BaseURL         string
	ActiveKeyID     string
	ActiveSecret    string
	SecondaryKeyID  string
	SecondarySecret string
	HTTPTimeoutMS   int
	Status          string
	AlertMode       string
	AlertWebhookURL string
	AlertSecret     string
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// JobDefinition 表示任务的调度定义与重试策略。
type JobDefinition struct {
	ID                   int64
	ProjectID            string
	JobKey               string
	Name                 string
	TargetPath           string
	HTTPMethod           string
	ScheduleType         string
	CronExpr             string
	Timezone             string
	Payload              []byte
	MaxRetries           int
	AllowAsync           bool
	DispatchLeaseTTLSec  int
	AcceptedLeaseTTLSec  int
	AcceptedExpirePolicy string
	Status               string
	NextTriggerAt        *time.Time
	CreatedAt            time.Time
	UpdatedAt            time.Time
}

// JobRun 表示一次任务执行实例及其状态机字段。
type JobRun struct {
	ID                   int64
	RunID                string
	ParentRunID          *string
	ProjectID            string
	JobKey               string
	IdempotencyKey       string
	Status               string
	Attempt              int
	MaxRetries           int
	ScheduledAt          time.Time
	NextRunAt            time.Time
	LeaseUntil           *time.Time
	CallbackTokenHash    string
	Payload              []byte
	TraceID              string
	IsReplay             bool
	LastHTTPStatus       *int
	LastError            string
	FinishedAt           *time.Time
	AcceptedExpirePolicy string
	AcceptedAt           *time.Time
	CreatedAt            time.Time
	UpdatedAt            time.Time
}

// JobRunFilter 表示管理台查询执行记录的筛选条件。
type JobRunFilter struct {
	// ProjectID 为项目标识筛选条件，为空表示不过滤。
	ProjectID string
	// JobKey 为任务键筛选条件，为空表示不过滤。
	JobKey string
	// Status 为执行状态筛选条件，为空表示不过滤。
	Status string
	// Limit 为返回条数上限，默认 50、最大 200。
	Limit int
}

// ClaimedRun 表示一次原子抢占成功的执行实例及本次投递租约时长。
type ClaimedRun struct {
	JobRun
	DispatchLeaseTTL time.Duration
}

// AttemptRecord 表示一次 HTTP 投递的落库留痕内容。
type AttemptRecord struct {
	RunID           string
	Attempt         int
	Outcome         string
	HTTPStatus      int
	DurationMS      int64
	ResponseSummary string
	ErrorMessage    string
	DispatchedAt    time.Time
	CallbackAt      *time.Time
}

// CallbackParams 表示异步回调入口提交的一次执行结果回报。
type CallbackParams struct {
	RunID         string
	ProjectID     string
	CallbackToken string
	Attempt       int
	Status        string
	Code          string
	Message       string
	Retryable     *bool
	FinishedAt    time.Time
	// Backoff 为失败回调触发重试时使用的退避策略，零值使用默认策略。
	Backoff BackoffPolicy
}

// CallbackResult 表示一次异步回调的处理结果与关联上下文。
type CallbackResult struct {
	Outcome        string
	RunID          string
	ProjectID      string
	JobKey         string
	TraceID        string
	Attempt        int
	CurrentAttempt int
	RunStatus      string
}

// ExtendLeaseParams 表示异步任务心跳续租入口提交的一次续租请求。
type ExtendLeaseParams struct {
	RunID           string
	ProjectID       string
	CallbackToken   string
	Attempt         int
	ExtendSeconds   int
	ProgressMessage string
}

// ExtendLeaseResult 表示一次心跳续租的处理结果与关联上下文。
type ExtendLeaseResult struct {
	Outcome        string
	RunID          string
	ProjectID      string
	JobKey         string
	TraceID        string
	Attempt        int
	CurrentAttempt int
	RunStatus      string
	LeaseUntil     *time.Time
}

// CreateEndpointParams 表示创建接入点的输入参数。
type CreateEndpointParams struct {
	ProjectID       string
	Name            string
	BaseURL         string
	ActiveKeyID     string
	ActiveSecret    string
	SecondaryKeyID  string
	SecondarySecret string
	HTTPTimeoutMS   int
	Status          string
	AlertMode       string
	AlertWebhookURL string
	AlertSecret     string
}

// UpdateEndpointParams 表示更新接入点配置的输入参数。
// 除 ProjectID 外留空的字段在更新时保留原值，用于避免页面回显密钥后误清空。
type UpdateEndpointParams struct {
	ProjectID       string
	Name            string
	BaseURL         string
	ActiveKeyID     string
	ActiveSecret    string
	SecondaryKeyID  string
	SecondarySecret string
	HTTPTimeoutMS   int
	Status          string
	AlertMode       string
	AlertWebhookURL string
	AlertSecret     string
}

// CreateJobDefinitionParams 表示创建或更新任务定义的输入参数。
type CreateJobDefinitionParams struct {
	ProjectID            string
	JobKey               string
	Name                 string
	TargetPath           string
	HTTPMethod           string
	ScheduleType         string
	CronExpr             string
	Timezone             string
	Payload              []byte
	MaxRetries           int
	AllowAsync           bool
	DispatchLeaseTTLSec  int
	AcceptedLeaseTTLSec  int
	AcceptedExpirePolicy string
	Status               string
	NextTriggerAt        *time.Time
}

// UpdateJobDefinitionParams 表示更新任务定义的输入参数。
// 除 ProjectID 与 JobKey 外，留空字段在更新时保留原值，避免误清空已有配置。
type UpdateJobDefinitionParams struct {
	ProjectID            string
	JobKey               string
	Name                 string
	TargetPath           string
	HTTPMethod           string
	ScheduleType         string
	CronExpr             string
	Timezone             string
	Payload              []byte
	MaxRetries           *int
	AllowAsync           *bool
	DispatchLeaseTTLSec  int
	AcceptedLeaseTTLSec  int
	AcceptedExpirePolicy string
	Status               string
}

// CreateManualRunParams 表示手动触发或死信重放创建 job_runs 的输入参数。
type CreateManualRunParams struct {
	ProjectID      string
	JobKey         string
	IdempotencyKey string
	Payload        []byte
	TraceID        string
	ParentRunID    *string
	IsReplay       bool
	ScheduledAt    time.Time
}

// ReplaySkip 表示批量死信重放中被跳过或失败的执行记录及原因。
type ReplaySkip struct {
	RunID  string
	Reason string
}

// BatchReplayResult 表示一次批量死信重放的处理结果。
type BatchReplayResult struct {
	// Requested 为去重后的待重放记录数量。
	Requested int
	// Replayed 为成功新建的重放执行记录列表。
	Replayed []JobRun
	// Skipped 为未重放记录及原因列表。
	Skipped []ReplaySkip
}

// BacklogCounts 表示 /metrics 实时采集所需的待调度积压计数。
type BacklogCounts struct {
	// Pending 为 job_runs 中 PENDING 状态记录数。
	Pending int64
	// RetryWait 为 job_runs 中 RETRY_WAIT 状态记录数。
	RetryWait int64
}

// MetricsRecorder 为调度领域按消费端定义的最小指标记录接口。
// 生产环境由 internal/platform/metrics.Recorder 实现，单测可注入替身或传 nil 表示不采集。
type MetricsRecorder interface {
	// ObserveDispatch 记录一次 HTTP 投递的最终状态、HTTP 状态码与耗时。
	ObserveDispatch(status string, httpStatus int, duration time.Duration)
	// IncLeaseReclaimed 记录一次租约回收的原始阶段与目标动作。
	IncLeaseReclaimed(stage, action string)
}
