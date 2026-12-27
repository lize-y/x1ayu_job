// Package queue 封装 x1ayu_job 基于 River 的纯基础设施能力：River 内部表迁移与
// 通用 River Client 构造辅助。本包严禁依赖任何 internal/domain 或 internal/transport 包。
package queue

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"
)

// Config 表示创建通用 River Client 的基础配置。
type Config struct {
	// Logger 为 River 运行日志器，可为空（使用 River 默认日志器）。
	Logger *slog.Logger
	// Workers 为已注册的 River Worker 集合，可为空（表示仅入队不消费）。
	Workers *river.Workers
	// MaxAttempts 为默认最大尝试次数，<=0 时使用 River 默认值 25。
	MaxAttempts int
	// SoftStopTimeout 为优雅停机软超时，<=0 时使用 River 默认值。
	SoftStopTimeout time.Duration
	// Queues 为队列并发配置，仅消费角色需要设置；为空时不启用消费。
	Queues map[string]river.QueueConfig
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

// NewClient 按给定配置创建可选择性消费的通用 River Client。
// Queues 为空时创建的 Client 仅支持 InsertTx 等入队能力，不启动 Worker 消费。
func NewClient(pool *pgxpool.Pool, cfg Config) (*river.Client[pgx.Tx], error) {
	if pool == nil {
		return nil, errors.New("queue: 数据库连接池不能为空")
	}
	riverConfig := &river.Config{
		Logger:          cfg.Logger,
		Workers:         cfg.Workers,
		MaxAttempts:     cfg.MaxAttempts,
		SoftStopTimeout: cfg.SoftStopTimeout,
		Queues:          cfg.Queues,
	}
	client, err := river.NewClient(riverpgxv5.New(pool), riverConfig)
	if err != nil {
		return nil, errors.New("queue: 初始化 River 客户端失败")
	}
	return client, nil
}

// NewInsertOnlyClient 创建仅用于事务内入队（InsertTx）的 River Client，不启用队列消费。
func NewInsertOnlyClient(pool *pgxpool.Pool, logger *slog.Logger) (*river.Client[pgx.Tx], error) {
	return NewClient(pool, Config{Logger: logger})
}

// CountPendingJobs 统计 river_job 表中待处理状态（available / retryable / scheduled）的任务积压数。
//
// 仅用于 /metrics 抓取时的实时观测，调用方负责通过 context 控制查询超时。
func CountPendingJobs(ctx context.Context, pool *pgxpool.Pool) (int64, error) {
	if pool == nil {
		return 0, errors.New("queue: 数据库连接池不能为空")
	}
	var count int64
	err := pool.QueryRow(ctx, `
SELECT COUNT(*)
FROM river_job
WHERE state IN ('available', 'retryable', 'scheduled')
`).Scan(&count)
	if err != nil {
		return 0, errors.New("queue: 统计 River 待处理任务积压失败")
	}
	return count, nil
}
