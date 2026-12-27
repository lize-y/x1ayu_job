package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lize-y/x1ayu_job/internal/platform/notify"
	"github.com/lize-y/x1ayu_job/internal/platform/observability"
)

// AlertEvent 为公共告警事件模型的类型别名，完整定义位于 internal/platform/notify，
// 供既有调用方继续按 scheduler.AlertEvent 引用。
type AlertEvent = notify.AlertEvent

// AlertEnqueuer 抽象在状态流转事务内原子入队告警事件的队列能力。
// 该接口按消费端最小依赖定义，生产环境由 internal/domain/alert.Enqueuer 实现。
type AlertEnqueuer interface {
	EnqueueAlertTx(ctx context.Context, tx pgx.Tx, event AlertEvent) error
}

// NoopAlertEnqueuer 为空操作告警入队器：仅在明确不验证告警行为的单元测试中显式注入，
// 生产环境与集成测试必须注入真实入队器，防止配置遗漏导致静默丢告警。
type NoopAlertEnqueuer struct{}

// EnqueueAlertTx 丢弃告警事件并返回 nil，仅供显式选择不测告警的单元测试使用。
func (NoopAlertEnqueuer) EnqueueAlertTx(_ context.Context, _ pgx.Tx, _ AlertEvent) error {
	return nil
}

// Store 是基于 pgxpool 的调度核心 PostgreSQL 持久化实现，所有 SQL 均显式手写并参数化。
//
// 按实体拆分在同包多个文件中：store.go（结构、构造、事务与通用工具）、store_endpoint.go
// （接入点）、store_job.go（任务定义与到期规划）、store_run.go（执行实例状态机与查询）。
type Store struct {
	pool          *pgxpool.Pool
	alertEnqueuer AlertEnqueuer
	metrics       MetricsRecorder
	now           func() time.Time
}

// NewStore 基于连接池创建调度存储，默认注入 NoopAlertEnqueuer 以满足显式必填约束。
// 生产环境务必使用 NewStoreWithAlertEnqueuer 注入真实事务入队器。
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool, alertEnqueuer: NoopAlertEnqueuer{}, now: time.Now}
}

// NewStoreWithAlertEnqueuer 创建同时注入事务入队器的调度存储；enqueuer 为 nil 时返回错误，
// 强制调用方显式选择真实入队器或 NoopAlertEnqueuer，杜绝静默丢告警。
func NewStoreWithAlertEnqueuer(pool *pgxpool.Pool, enqueuer AlertEnqueuer) (*Store, error) {
	if enqueuer == nil {
		return nil, errors.New("scheduler: 必须显式提供 AlertEnqueuer（单测可传入 NoopAlertEnqueuer{}）")
	}
	return &Store{pool: pool, alertEnqueuer: enqueuer, now: time.Now}, nil
}

// SetMetricsRecorder 注入可选的指标采集器；传 nil 或未注入时所有指标观测自动降级为空操作。
func (s *Store) SetMetricsRecorder(recorder MetricsRecorder) {
	if s == nil {
		return
	}
	s.metrics = recorder
}

// recordLeaseReclaimed 在成功回收租约后递增对应 stage 与 action 的指标计数。
func (s *Store) recordLeaseReclaimed(stage, action string) {
	if s == nil || s.metrics == nil {
		return
	}
	s.metrics.IncLeaseReclaimed(stage, action)
}

// currentTime 返回 Store 当前时间基准，未注入时钟时回退到 time.Now。
func (s *Store) currentTime() time.Time {
	if s != nil && s.now != nil {
		return s.now().UTC()
	}
	return time.Now().UTC()
}

func (s *Store) enqueueAlertTx(ctx context.Context, tx pgx.Tx, event AlertEvent) error {
	if s == nil || s.alertEnqueuer == nil {
		return errors.New("scheduler: 未配置 AlertEnqueuer，拒绝静默丢弃告警事件")
	}
	if event.OccurredAt.IsZero() {
		event.OccurredAt = s.currentTime()
	} else {
		event.OccurredAt = event.OccurredAt.UTC()
	}
	if strings.TrimSpace(event.TraceID) == "" {
		event.TraceID = observability.TraceIDFromContext(ctx)
	}
	if strings.TrimSpace(event.TraceID) == "" {
		event.TraceID = observability.NewTraceID()
	}
	if err := s.alertEnqueuer.EnqueueAlertTx(ctx, tx, event); err != nil {
		return fmt.Errorf("scheduler: 事务内入队告警事件失败: %w", err)
	}
	return nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanJobRun(scanner rowScanner) (JobRun, error) {
	var (
		run         JobRun
		payloadText string
	)
	if err := scanner.Scan(
		&run.ID,
		&run.RunID,
		&run.ParentRunID,
		&run.ProjectID,
		&run.JobKey,
		&run.IdempotencyKey,
		&run.Status,
		&run.Attempt,
		&run.MaxRetries,
		&run.ScheduledAt,
		&run.NextRunAt,
		&run.LeaseUntil,
		&run.CallbackTokenHash,
		&payloadText,
		&run.TraceID,
		&run.IsReplay,
		&run.LastHTTPStatus,
		&run.LastError,
		&run.FinishedAt,
		&run.AcceptedExpirePolicy,
		&run.AcceptedAt,
		&run.CreatedAt,
		&run.UpdatedAt,
	); err != nil {
		return JobRun{}, err
	}
	run.Payload = []byte(payloadText)
	return run, nil
}

func scanClaimedRun(scanner rowScanner) (ClaimedRun, error) {
	var (
		run          JobRun
		payloadText  string
		leaseSeconds int
	)
	if err := scanner.Scan(
		&run.ID,
		&run.RunID,
		&run.ParentRunID,
		&run.ProjectID,
		&run.JobKey,
		&run.IdempotencyKey,
		&run.Status,
		&run.Attempt,
		&run.MaxRetries,
		&run.ScheduledAt,
		&run.NextRunAt,
		&run.LeaseUntil,
		&run.CallbackTokenHash,
		&payloadText,
		&run.TraceID,
		&run.IsReplay,
		&run.LastHTTPStatus,
		&run.LastError,
		&run.FinishedAt,
		&run.AcceptedExpirePolicy,
		&run.AcceptedAt,
		&run.CreatedAt,
		&run.UpdatedAt,
		&leaseSeconds,
	); err != nil {
		return ClaimedRun{}, err
	}
	run.Payload = []byte(payloadText)
	if leaseSeconds <= 0 {
		leaseSeconds = int(DefaultDispatchLeaseTTL / time.Second)
	}
	return ClaimedRun{JobRun: run, DispatchLeaseTTL: time.Duration(leaseSeconds) * time.Second}, nil
}

func scanEndpoint(scanner rowScanner) (ProjectEndpoint, error) {
	var ep ProjectEndpoint
	if err := scanner.Scan(
		&ep.ID,
		&ep.ProjectID,
		&ep.Name,
		&ep.BaseURL,
		&ep.ActiveKeyID,
		&ep.ActiveSecret,
		&ep.SecondaryKeyID,
		&ep.SecondarySecret,
		&ep.HTTPTimeoutMS,
		&ep.Status,
		&ep.AlertMode,
		&ep.AlertWebhookURL,
		&ep.AlertSecret,
		&ep.CreatedAt,
		&ep.UpdatedAt,
	); err != nil {
		return ProjectEndpoint{}, err
	}
	return ep, nil
}

func scanJobDefinition(scanner rowScanner) (JobDefinition, error) {
	var (
		def         JobDefinition
		payloadText string
	)
	if err := scanner.Scan(
		&def.ID,
		&def.ProjectID,
		&def.JobKey,
		&def.Name,
		&def.TargetPath,
		&def.HTTPMethod,
		&def.ScheduleType,
		&def.CronExpr,
		&def.Timezone,
		&payloadText,
		&def.MaxRetries,
		&def.AllowAsync,
		&def.DispatchLeaseTTLSec,
		&def.AcceptedLeaseTTLSec,
		&def.AcceptedExpirePolicy,
		&def.Status,
		&def.NextTriggerAt,
		&def.CreatedAt,
		&def.UpdatedAt,
	); err != nil {
		return JobDefinition{}, err
	}
	def.Payload = []byte(payloadText)
	return def, nil
}

// normalizeAcceptedExpirePolicy 校验并归一化异步回调超时策略，空值默认 DEAD，非法值返回错误。
func normalizeAcceptedExpirePolicy(raw string) (string, error) {
	policy := strings.ToUpper(strings.TrimSpace(raw))
	if policy == "" {
		return AcceptedExpirePolicyDead, nil
	}
	switch policy {
	case AcceptedExpirePolicyDead, AcceptedExpirePolicyRetry:
		return policy, nil
	default:
		return "", errors.New("scheduler: accepted_expire_policy 仅支持 DEAD 或 RETRY")
	}
}

func (s *Store) withTx(ctx context.Context, fn func(tx pgx.Tx) error) error {
	if s == nil || s.pool == nil {
		return errors.New("scheduler: 存储未初始化")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("scheduler: 开启事务失败: %w", err)
	}
	defer func() {
		if rollbackErr := tx.Rollback(ctx); rollbackErr != nil && !errors.Is(rollbackErr, pgx.ErrTxClosed) {
			slog.Default().WarnContext(ctx, "回滚调度事务失败", slog.String("error", rollbackErr.Error()))
		}
	}()
	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("scheduler: 提交事务失败: %w", err)
	}
	return nil
}

func mapWriteError(prefix string, err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return fmt.Errorf("%s: %w", prefix, ErrDuplicate)
	}
	return fmt.Errorf("%s: %w", prefix, err)
}

func ensureStateUpdated(tag pgconn.CommandTag, err error, operation string) error {
	if err != nil {
		return fmt.Errorf("scheduler: %s失败: %w", operation, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("scheduler: %s失败: %w", operation, ErrStateConflict)
	}
	return nil
}

func timePtrArg(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UTC()
}

func stringPtrArg(s *string) any {
	if s == nil {
		return nil
	}
	return *s
}

func firstNonEmpty(primary, fallback string) string {
	if strings.TrimSpace(primary) != "" {
		return strings.TrimSpace(primary)
	}
	return fallback
}
