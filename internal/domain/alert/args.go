// Package alert 承载 x1ayu_job 的告警业务领域：全局钉钉告警配置存储与脱敏、
// 告警任务参数与事务内入队器、以及按接入点告警模式路由的 River 告警 Worker。
// 所有告警任务均通过 InsertTx 与业务状态变更同事务原子入队。
package alert

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"github.com/lize-y/x1ayu_job/internal/platform/notify"
)

// JobKind 为 River 告警任务类型标识，必须与 Worker 注册的 JobArgs.Kind() 一致。
const JobKind = "scheduler.alert"

// 告警任务事件类型常量，复用 platform/notify 的公共告警事件常量以解耦调度领域。
const (
	// EventTypeDead 表示执行记录进入 DEAD 终态。
	EventTypeDead = notify.AlertEventDead
	// EventTypeLeaseExpired 表示租约超时被回收。
	EventTypeLeaseExpired = notify.AlertEventLeaseExpired
)

// JobArgs 为 River 异步告警任务参数，完整透传任务执行链路关联字段。
type JobArgs struct {
	TraceID      string    `json:"trace_id"`
	EventType    string    `json:"event_type"`
	ProjectID    string    `json:"project_id"`
	JobKey       string    `json:"job_key"`
	RunID        string    `json:"run_id"`
	Attempt      int       `json:"attempt"`
	ErrorMessage string    `json:"error_message"`
	OccurredAt   time.Time `json:"occurred_at"`
}

// Kind 返回 River 任务类型标识。
func (JobArgs) Kind() string {
	return JobKind
}

// InsertOpts 为告警任务提供默认入队选项：限制最大尝试次数，避免告警不可达时无限重试。
func (JobArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{
		MaxAttempts: 5,
	}
}

// Enqueuer 封装 River Client 的事务内入队能力，确保告警任务与状态变更同事务提交或回滚。
type Enqueuer struct {
	client *river.Client[pgx.Tx]
}

// NewEnqueuer 基于 River Client 创建事务内入队器。
func NewEnqueuer(client *river.Client[pgx.Tx]) *Enqueuer {
	return &Enqueuer{client: client}
}

// InsertTx 直接封装 river.Client.InsertTx(ctx, tx, args, opts)。
func (e *Enqueuer) InsertTx(ctx context.Context, tx pgx.Tx, args JobArgs, opts *river.InsertOpts) (*rivertype.JobInsertResult, error) {
	if e == nil || e.client == nil {
		return nil, errors.New("alert: River 客户端未初始化")
	}
	if tx == nil {
		return nil, errors.New("alert: 事务不能为空")
	}
	if args.EventType == "" {
		return nil, errors.New("alert: 告警事件类型不能为空")
	}
	if args.OccurredAt.IsZero() {
		args.OccurredAt = time.Now().UTC()
	} else {
		args.OccurredAt = args.OccurredAt.UTC()
	}
	result, err := e.client.InsertTx(ctx, tx, args, opts)
	if err != nil {
		return nil, errors.New("alert: 事务内入队告警任务失败")
	}
	return result, nil
}

// EnqueueTx 在调用方事务内入队告警任务，仅返回错误供状态机事务判断是否回滚。
func (e *Enqueuer) EnqueueTx(ctx context.Context, tx pgx.Tx, args JobArgs, opts *river.InsertOpts) error {
	_, err := e.InsertTx(ctx, tx, args, opts)
	return err
}

// EnqueueAlertTx 将公共告警事件转换为 JobArgs 并在同一事务内入队。
func (e *Enqueuer) EnqueueAlertTx(ctx context.Context, tx pgx.Tx, event notify.AlertEvent) error {
	if event.EventType == "" {
		return errors.New("alert: 告警事件类型不能为空")
	}
	occurredAt := event.OccurredAt
	if occurredAt.IsZero() {
		occurredAt = time.Now().UTC()
	} else {
		occurredAt = occurredAt.UTC()
	}
	return e.EnqueueTx(ctx, tx, JobArgs{
		TraceID:      event.TraceID,
		EventType:    event.EventType,
		ProjectID:    event.ProjectID,
		JobKey:       event.JobKey,
		RunID:        event.RunID,
		Attempt:      event.Attempt,
		ErrorMessage: event.ErrorMessage,
		OccurredAt:   occurredAt,
	}, nil)
}
