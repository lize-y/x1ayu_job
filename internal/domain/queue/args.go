// Package queue 封装 x1ayu_job 基于 River 的事务型异步队列、全局与接入点告警配置及
// 钉钉告警 Worker。所有告警任务均通过 InsertTx 与业务状态变更同事务原子入队。
package queue

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"
	"github.com/riverqueue/river/rivertype"

	"github.com/lize-y/x1ayu_job/internal/domain/scheduler"
)

// AlertJobKind 为 River 告警任务类型标识，必须与 Worker 注册的 JobArgs.Kind() 一致。
const AlertJobKind = "scheduler.alert"

// 告警任务事件类型常量，与调度状态机事件一一对应。
const (
	// EventTypeDead 表示执行记录进入 DEAD 终态。
	EventTypeDead = scheduler.AlertEventDead
	// EventTypeLeaseExpired 表示租约超时被回收。
	EventTypeLeaseExpired = scheduler.AlertEventLeaseExpired
)

// AlertJobArgs 为 River 异步告警任务参数，完整透传任务执行链路关联字段。
type AlertJobArgs struct {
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
func (AlertJobArgs) Kind() string {
	return AlertJobKind
}

// InsertOpts 为告警任务提供默认入队选项：限制最大尝试次数，避免告警不可达时无限重试。
func (AlertJobArgs) InsertOpts() river.InsertOpts {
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
func (e *Enqueuer) InsertTx(ctx context.Context, tx pgx.Tx, args AlertJobArgs, opts *river.InsertOpts) (*rivertype.JobInsertResult, error) {
	if e == nil || e.client == nil {
		return nil, errors.New("queue: River 客户端未初始化")
	}
	if tx == nil {
		return nil, errors.New("queue: 事务不能为空")
	}
	if args.EventType == "" {
		return nil, errors.New("queue: 告警事件类型不能为空")
	}
	if args.OccurredAt.IsZero() {
		args.OccurredAt = time.Now().UTC()
	} else {
		args.OccurredAt = args.OccurredAt.UTC()
	}
	result, err := e.client.InsertTx(ctx, tx, args, opts)
	if err != nil {
		return nil, errors.New("queue: 事务内入队告警任务失败")
	}
	return result, nil
}

// EnqueueTx 在调用方事务内入队告警任务，仅返回错误供状态机事务判断是否回滚。
func (e *Enqueuer) EnqueueTx(ctx context.Context, tx pgx.Tx, args AlertJobArgs, opts *river.InsertOpts) error {
	_, err := e.InsertTx(ctx, tx, args, opts)
	return err
}

// EnqueueAlertTx 将调度领域告警事件转换为 AlertJobArgs 并在同一事务内入队。
func (e *Enqueuer) EnqueueAlertTx(ctx context.Context, tx pgx.Tx, event scheduler.AlertEvent) error {
	if event.EventType == "" {
		return errors.New("queue: 告警事件类型不能为空")
	}
	occurredAt := event.OccurredAt
	if occurredAt.IsZero() {
		occurredAt = time.Now().UTC()
	} else {
		occurredAt = occurredAt.UTC()
	}
	return e.EnqueueTx(ctx, tx, AlertJobArgs{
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

// RunMigrations 使用 rivermigrate 执行 River 内部队列所需表结构的全部 Up 迁移。
func RunMigrations(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return errors.New("queue: 数据库连接池不能为空")
	}
	migrator, err := rivermigrate.New(riverpgxv5.New(pool), nil)
	if err != nil {
		return errors.New("queue: 初始化 River 迁移器失败")
	}
	if _, err := migrator.Migrate(ctx, rivermigrate.DirectionUp, nil); err != nil {
		return errors.New("queue: 执行 River 数据库迁移失败")
	}
	return nil
}
