package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/lize-y/x1ayu_job/internal/platform/observability"
)

// RunnerStore 为后台 Runner 依赖的定时规划、任务抢占与租约回收存储接口。
type RunnerStore interface {
	PlanDueJobs(ctx context.Context, now time.Time, limit int) (int, error)
	ClaimDueRuns(ctx context.Context, limit int, defaultDispatchLease time.Duration) ([]ClaimedRun, error)
	ReclaimExpiredLeases(ctx context.Context, limit int) (int, error)
}

// RunnerDispatcher 为后台 Runner 依赖的单条任务下发接口。
type RunnerDispatcher interface {
	Dispatch(ctx context.Context, run ClaimedRun) error
}

// SystemErrorReporter 抽象基础设施/数据库异常直报接口，由调用方注入告警聚合器实现。
type SystemErrorReporter interface {
	ReportDBError(ctx context.Context, component string, err error)
}

// RunnerConfig 表示调度器后台循环 Runner 的构造配置。
type RunnerConfig struct {
	// Store 为必填的定时规划与抢占存储实现。
	Store RunnerStore
	// Dispatcher 为必填的单条任务下发器。
	Dispatcher RunnerDispatcher
	// ErrorReporter 为可选数据库异常直报器，用于绕过数据库/River 直接发送 DB_ERROR 告警。
	ErrorReporter SystemErrorReporter
	// PlanInterval 为规划循环间隔，默认 1 秒。
	PlanInterval time.Duration
	// PollInterval 为抢占下发循环间隔，默认 500 毫秒。
	PollInterval time.Duration
	// PlanBatchSize 为单次规划上限，默认 50。
	PlanBatchSize int
	// ClaimBatchSize 为单次抢占上限，默认 20。
	ClaimBatchSize int
	// Concurrency 为并发下发池上限，默认 8。
	Concurrency int
	// ReclaimInterval 为租约过期回收循环间隔，默认 5 秒。
	ReclaimInterval time.Duration
	// ReclaimBatchSize 为单次租约回收上限，默认 20。
	ReclaimBatchSize int
	// DispatchLeaseTTL 为抢占任务时使用的默认投递租约时长。
	DispatchLeaseTTL time.Duration
	// Logger 为结构化日志器，为 nil 时使用 slog.Default()。
	Logger *slog.Logger
	// Now 为时间基准函数，为 nil 时使用 time.Now。
	Now func() time.Time
}

// Runner 管理规划、抢占下发与租约回收三个受 context 控制的后台循环，并保证优雅停机。
type Runner struct {
	store            RunnerStore
	dispatcher       RunnerDispatcher
	errorReporter    SystemErrorReporter
	planInterval     time.Duration
	pollInterval     time.Duration
	reclaimInterval  time.Duration
	planBatchSize    int
	claimBatchSize   int
	reclaimBatchSize int
	concurrency      int
	dispatchLeaseTTL time.Duration
	logger           *slog.Logger
	now              func() time.Time
}

// NewRunner 校验配置并创建调度器后台循环 Runner。
func NewRunner(cfg RunnerConfig) (*Runner, error) {
	if cfg.Store == nil {
		return nil, errors.New("scheduler: Runner 缺少 Store")
	}
	if cfg.Dispatcher == nil {
		return nil, errors.New("scheduler: Runner 缺少 Dispatcher")
	}
	planInterval := cfg.PlanInterval
	if planInterval <= 0 {
		planInterval = time.Second
	}
	pollInterval := cfg.PollInterval
	if pollInterval <= 0 {
		pollInterval = 500 * time.Millisecond
	}
	planBatchSize := cfg.PlanBatchSize
	if planBatchSize <= 0 {
		planBatchSize = 50
	}
	claimBatchSize := cfg.ClaimBatchSize
	if claimBatchSize <= 0 {
		claimBatchSize = 20
	}
	concurrency := cfg.Concurrency
	if concurrency <= 0 {
		concurrency = 8
	}
	reclaimInterval := cfg.ReclaimInterval
	if reclaimInterval <= 0 {
		reclaimInterval = 5 * time.Second
	}
	reclaimBatchSize := cfg.ReclaimBatchSize
	if reclaimBatchSize <= 0 {
		reclaimBatchSize = 20
	}
	dispatchLeaseTTL := cfg.DispatchLeaseTTL
	if dispatchLeaseTTL <= 0 {
		dispatchLeaseTTL = DefaultDispatchLeaseTTL
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Runner{
		store:            cfg.Store,
		dispatcher:       cfg.Dispatcher,
		errorReporter:    cfg.ErrorReporter,
		planInterval:     planInterval,
		pollInterval:     pollInterval,
		reclaimInterval:  reclaimInterval,
		planBatchSize:    planBatchSize,
		claimBatchSize:   claimBatchSize,
		reclaimBatchSize: reclaimBatchSize,
		concurrency:      concurrency,
		dispatchLeaseTTL: dispatchLeaseTTL,
		logger:           logger,
		now:              nowFn,
	}, nil
}

// Run 同时启动规划、抢占下发与租约回收循环，收到 ctx 取消后停止抢占并等待在途任务退出。
func (r *Runner) Run(ctx context.Context) error {
	if r == nil {
		return errors.New("scheduler: Runner 未初始化")
	}
	if ctx == nil {
		return errors.New("scheduler: Runner 需要非空 context")
	}

	var loops sync.WaitGroup
	loops.Add(3)
	go func() {
		defer loops.Done()
		r.runPlanner(ctx)
	}()
	go func() {
		defer loops.Done()
		r.runDispatcher(ctx)
	}()
	go func() {
		defer loops.Done()
		r.runLeaseReclaimer(ctx)
	}()
	loops.Wait()
	return nil
}

func (r *Runner) runPlanner(ctx context.Context) {
	ticker := time.NewTicker(r.planInterval)
	defer ticker.Stop()

	for {
		r.planOnce(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (r *Runner) planOnce(ctx context.Context) {
	created, err := r.store.PlanDueJobs(ctx, r.now().UTC(), r.planBatchSize)
	if err != nil {
		if ctx.Err() != nil || errors.Is(err, context.Canceled) {
			return
		}
		r.logger.WarnContext(ctx, "调度器规划到期任务失败",
			slog.String("trace_id", observability.TraceIDFromContext(ctx)),
			slog.String("error", err.Error()),
		)
		r.reportDBError(ctx, "scheduler.plan", err)
		return
	}
	if created > 0 {
		r.logger.InfoContext(ctx, "调度器规划生成执行记录",
			slog.String("trace_id", observability.TraceIDFromContext(ctx)),
			slog.Int("created", created),
		)
	}
}

func (r *Runner) runLeaseReclaimer(ctx context.Context) {
	ticker := time.NewTicker(r.reclaimInterval)
	defer ticker.Stop()

	for {
		r.reclaimOnce(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (r *Runner) reclaimOnce(ctx context.Context) {
	reclaimed, err := r.store.ReclaimExpiredLeases(ctx, r.reclaimBatchSize)
	if err != nil {
		if ctx.Err() != nil || errors.Is(err, context.Canceled) {
			return
		}
		r.logger.WarnContext(ctx, "调度器回收过期租约失败",
			slog.String("trace_id", observability.TraceIDFromContext(ctx)),
			slog.String("error", err.Error()),
		)
		r.reportDBError(ctx, "scheduler.reclaim", err)
		return
	}
	if reclaimed > 0 {
		r.logger.InfoContext(ctx, "调度器回收过期租约",
			slog.String("trace_id", observability.TraceIDFromContext(ctx)),
			slog.Int("reclaimed", reclaimed),
		)
	}
}

func (r *Runner) runDispatcher(ctx context.Context) {
	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()

	sem := make(chan struct{}, r.concurrency)
	var tasks sync.WaitGroup

	for {
		if ctx.Err() != nil {
			tasks.Wait()
			return
		}
		r.claimAndDispatch(ctx, sem, &tasks)
		select {
		case <-ctx.Done():
			tasks.Wait()
			return
		case <-ticker.C:
		}
	}
}

func (r *Runner) claimAndDispatch(ctx context.Context, sem chan struct{}, tasks *sync.WaitGroup) {
	// 按可用并发槽位限量抢占，避免一次性把过多任务推进到 DISPATCHING 后囤积在内存中等待租约超时。
	free := cap(sem) - len(sem)
	if free <= 0 {
		return
	}
	claimLimit := r.claimBatchSize
	if free < claimLimit {
		claimLimit = free
	}
	runs, err := r.store.ClaimDueRuns(ctx, claimLimit, r.dispatchLeaseTTL)
	if err != nil {
		if ctx.Err() != nil || errors.Is(err, context.Canceled) {
			return
		}
		r.logger.WarnContext(ctx, "调度器抢占到期执行记录失败",
			slog.String("trace_id", observability.TraceIDFromContext(ctx)),
			slog.String("error", err.Error()),
		)
		r.reportDBError(ctx, "scheduler.claim", err)
		return
	}

	for i := range runs {
		if ctx.Err() != nil {
			return
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			return
		}

		run := runs[i]
		tasks.Add(1)
		go func() {
			defer tasks.Done()
			defer func() { <-sem }()
			if dispatchErr := r.dispatcher.Dispatch(ctx, run); dispatchErr != nil {
				if ctx.Err() != nil || errors.Is(dispatchErr, context.Canceled) {
					return
				}
				traceID := run.TraceID
				if traceID == "" {
					traceID = observability.TraceIDFromContext(ctx)
				}
				r.logger.WarnContext(ctx, "调度器下发任务失败",
					slog.String("trace_id", traceID),
					slog.String("project_id", run.ProjectID),
					slog.String("job_key", run.JobKey),
					slog.String("run_id", run.RunID),
					slog.Int("attempt", run.Attempt),
					slog.String("error", dispatchErr.Error()),
				)
			}
		}()
	}
}

func (r *Runner) reportDBError(ctx context.Context, component string, err error) {
	if r == nil || r.errorReporter == nil || err == nil {
		return
	}
	r.errorReporter.ReportDBError(ctx, component, err)
}
