package scheduler

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"
)

type fakeRunnerStore struct {
	mu sync.Mutex

	planCalls    int
	planLimit    int
	planNow      time.Time
	planCreated  int
	planErr      error
	claimCalls   int
	claimLimit   int
	claimLease   time.Duration
	claimBatches [][]ClaimedRun
	claimLimits  []int
	claimErr     error

	reclaimCalls int
	reclaimLimit int
	reclaimCount int
	reclaimErr   error
}

func (f *fakeRunnerStore) PlanDueJobs(_ context.Context, now time.Time, limit int) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.planCalls++
	f.planNow = now
	f.planLimit = limit
	if f.planErr != nil {
		return 0, f.planErr
	}
	return f.planCreated, nil
}

func (f *fakeRunnerStore) ClaimDueRuns(_ context.Context, limit int, defaultDispatchLease time.Duration) ([]ClaimedRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.claimCalls++
	f.claimLimit = limit
	f.claimLimits = append(f.claimLimits, limit)
	f.claimLease = defaultDispatchLease
	if f.claimErr != nil {
		return nil, f.claimErr
	}
	if len(f.claimBatches) == 0 {
		return nil, nil
	}
	batch := f.claimBatches[0]
	if limit > 0 && len(batch) > limit {
		taken := append([]ClaimedRun(nil), batch[:limit]...)
		f.claimBatches[0] = append([]ClaimedRun(nil), batch[limit:]...)
		return taken, nil
	}
	f.claimBatches = f.claimBatches[1:]
	return append([]ClaimedRun(nil), batch...), nil
}

func (f *fakeRunnerStore) ReclaimExpiredLeases(_ context.Context, limit int) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reclaimCalls++
	f.reclaimLimit = limit
	if f.reclaimErr != nil {
		return 0, f.reclaimErr
	}
	return f.reclaimCount, nil
}

func (f *fakeRunnerStore) planSnapshot() (calls, limit int, now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.planCalls, f.planLimit, f.planNow
}

func (f *fakeRunnerStore) claimSnapshot() (calls int, lease time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.claimCalls, f.claimLease
}

func (f *fakeRunnerStore) claimLimitsSnapshot() []int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int(nil), f.claimLimits...)
}

func (f *fakeRunnerStore) reclaimSnapshot() (calls, limit int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reclaimCalls, f.reclaimLimit
}

type fakeRunnerDispatcher struct {
	mu sync.Mutex

	active       int
	maxActive    int
	dispatched   []ClaimedRun
	startedCh    chan struct{}
	releaseCh    chan struct{}
	dispatchFunc func(ctx context.Context, run ClaimedRun) error
}

func (f *fakeRunnerDispatcher) Dispatch(ctx context.Context, run ClaimedRun) error {
	f.mu.Lock()
	f.active++
	if f.active > f.maxActive {
		f.maxActive = f.active
	}
	f.mu.Unlock()

	if f.startedCh != nil {
		f.startedCh <- struct{}{}
	}
	if f.releaseCh != nil {
		<-f.releaseCh
	}

	var err error
	if f.dispatchFunc != nil {
		err = f.dispatchFunc(ctx, run)
	}

	f.mu.Lock()
	f.active--
	f.dispatched = append(f.dispatched, run)
	f.mu.Unlock()
	return err
}

func (f *fakeRunnerDispatcher) snapshot() (active, maxActive int, dispatched []ClaimedRun) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.active, f.maxActive, append([]ClaimedRun(nil), f.dispatched...)
}

func newFakeClaimedRun(id string) ClaimedRun {
	return ClaimedRun{
		JobRun: JobRun{
			RunID:     id,
			ProjectID: "order-center",
			JobKey:    "close-order",
			TraceID:   "trace-" + id,
			Attempt:   1,
		},
		DispatchLeaseTTL: 5 * time.Second,
	}
}

func testRunnerLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

func waitForCondition(t *testing.T, timeout time.Duration, cond func() bool, message string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal(message)
}

func TestNewRunnerValidation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		cfg  RunnerConfig
	}{
		{name: "缺少 Store", cfg: RunnerConfig{Dispatcher: &fakeRunnerDispatcher{}}},
		{name: "缺少 Dispatcher", cfg: RunnerConfig{Store: &fakeRunnerStore{}}},
		{name: "全部缺失", cfg: RunnerConfig{}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if _, err := NewRunner(tc.cfg); err == nil {
				t.Fatal("期望返回配置校验错误")
			}
		})
	}
}

func TestRunnerPlansAndDispatchesWithBoundedConcurrency(t *testing.T) {
	t.Parallel()

	store := &fakeRunnerStore{
		planCreated: 2,
		claimBatches: [][]ClaimedRun{{
			newFakeClaimedRun("run-1"),
			newFakeClaimedRun("run-2"),
			newFakeClaimedRun("run-3"),
			newFakeClaimedRun("run-4"),
		}},
	}
	dispatcher := &fakeRunnerDispatcher{
		startedCh: make(chan struct{}, 8),
		releaseCh: make(chan struct{}),
	}
	runner, err := NewRunner(RunnerConfig{
		Store:            store,
		Dispatcher:       dispatcher,
		PlanInterval:     5 * time.Millisecond,
		PollInterval:     5 * time.Millisecond,
		PlanBatchSize:    7,
		ClaimBatchSize:   3,
		Concurrency:      2,
		DispatchLeaseTTL: 4 * time.Second,
		Logger:           testRunnerLogger(),
	})
	if err != nil {
		t.Fatalf("NewRunner() 返回错误: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- runner.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-runDone:
		case <-time.After(2 * time.Second):
			t.Error("测试清理时 Runner 未退出")
		}
	})

	for i := 0; i < 2; i++ {
		select {
		case <-dispatcher.startedCh:
		case <-time.After(2 * time.Second):
			t.Fatal("并发池未达到 2 个在途任务")
		}
	}
	select {
	case <-dispatcher.startedCh:
		t.Fatal("超过 Concurrency 上限仍启动了任务")
	case <-time.After(30 * time.Millisecond):
	}
	close(dispatcher.releaseCh)

	waitForCondition(t, 2*time.Second, func() bool {
		_, _, dispatched := dispatcher.snapshot()
		return len(dispatched) == 4
	}, "4 条执行记录未全部下发完成")
	waitForCondition(t, 2*time.Second, func() bool {
		calls, _, _ := store.planSnapshot()
		return calls >= 2
	}, "规划循环未按间隔重复执行")

	planCalls, planLimit, planNow := store.planSnapshot()
	if planCalls < 2 || planLimit != 7 || planNow.IsZero() || planNow.Location() != time.UTC {
		t.Fatalf("规划参数异常: calls=%d limit=%d now=%v", planCalls, planLimit, planNow)
	}
	claimCalls, claimLease := store.claimSnapshot()
	if claimCalls < 1 || claimLease != 4*time.Second {
		t.Fatalf("抢占参数异常: calls=%d lease=%v", claimCalls, claimLease)
	}
	for _, limit := range store.claimLimitsSnapshot() {
		if limit < 1 || limit > 2 {
			t.Fatalf("空闲槽位优化后单次抢占上限应在 1..2 之间，实际 %d", limit)
		}
	}
	active, maxActive, dispatched := dispatcher.snapshot()
	if active != 0 || maxActive != 2 {
		t.Fatalf("并发控制异常: active=%d maxActive=%d，期望 0/2", active, maxActive)
	}
	if len(dispatched) != 4 {
		t.Fatalf("下发数量 = %d，期望 4", len(dispatched))
	}
}

func TestRunnerGracefulShutdownWaitsForInFlightDispatch(t *testing.T) {
	t.Parallel()

	store := &fakeRunnerStore{
		claimBatches: [][]ClaimedRun{{newFakeClaimedRun("run-graceful")}},
	}
	dispatcher := &fakeRunnerDispatcher{
		startedCh: make(chan struct{}, 1),
		releaseCh: make(chan struct{}),
	}
	runner, err := NewRunner(RunnerConfig{
		Store:        store,
		Dispatcher:   dispatcher,
		PlanInterval: time.Hour,
		PollInterval: time.Hour,
		Logger:       testRunnerLogger(),
	})
	if err != nil {
		t.Fatalf("NewRunner() 返回错误: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- runner.Run(ctx)
	}()

	select {
	case <-dispatcher.startedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("在途任务未开始下发")
	}
	cancel()

	select {
	case err := <-runDone:
		t.Fatalf("在途任务未完成时 Runner 不应退出: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	claimCalls, _ := store.claimSnapshot()
	if claimCalls != 1 {
		t.Fatalf("context 取消后不应继续抢占，claimCalls=%d", claimCalls)
	}

	close(dispatcher.releaseCh)
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Runner 优雅停机返回错误: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("在途任务完成后 Runner 未退出")
	}
	active, _, dispatched := dispatcher.snapshot()
	if active != 0 || len(dispatched) != 1 || dispatched[0].RunID != "run-graceful" {
		t.Fatalf("优雅停机结果异常: active=%d dispatched=%+v", active, dispatched)
	}
}

func TestRunnerLeaseReclaimerLoopUsesConfiguredBatch(t *testing.T) {
	t.Parallel()

	store := &fakeRunnerStore{reclaimCount: 3}
	runner, err := NewRunner(RunnerConfig{
		Store:            store,
		Dispatcher:       &fakeRunnerDispatcher{},
		PlanInterval:     time.Hour,
		PollInterval:     time.Hour,
		ReclaimInterval:  5 * time.Millisecond,
		ReclaimBatchSize: 7,
		Logger:           testRunnerLogger(),
	})
	if err != nil {
		t.Fatalf("NewRunner() 返回错误: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- runner.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-runDone:
		case <-time.After(2 * time.Second):
			t.Error("测试清理时 Runner 未退出")
		}
	})

	waitForCondition(t, 2*time.Second, func() bool {
		calls, _ := store.reclaimSnapshot()
		return calls >= 2
	}, "租约回收循环未按 ReclaimInterval 重复执行")
	calls, limit := store.reclaimSnapshot()
	if calls < 2 || limit != 7 {
		t.Fatalf("租约回收调用异常: calls=%d limit=%d", calls, limit)
	}
}

func TestRunnerClaimAndDispatchRespectsFreeSlots(t *testing.T) {
	t.Parallel()

	store := &fakeRunnerStore{
		claimBatches: [][]ClaimedRun{{
			newFakeClaimedRun("run-free-1"),
			newFakeClaimedRun("run-free-2"),
		}},
	}
	dispatcher := &fakeRunnerDispatcher{}
	runner, err := NewRunner(RunnerConfig{
		Store:          store,
		Dispatcher:     dispatcher,
		ClaimBatchSize: 10,
		Concurrency:    3,
		Logger:         testRunnerLogger(),
	})
	if err != nil {
		t.Fatalf("NewRunner() 返回错误: %v", err)
	}

	sem := make(chan struct{}, 3)
	sem <- struct{}{}
	sem <- struct{}{}
	var tasks sync.WaitGroup
	runner.claimAndDispatch(context.Background(), sem, &tasks)
	tasks.Wait()

	limits := store.claimLimitsSnapshot()
	if len(limits) != 1 || limits[0] != 1 {
		t.Fatalf("空闲槽位为 1 时抢占上限应钳制为 1，实际 %v", limits)
	}
	_, _, dispatched := dispatcher.snapshot()
	if len(dispatched) != 1 {
		t.Fatalf("抢占返回数量异常: %d", len(dispatched))
	}

	sem <- struct{}{}
	claimCallsBefore, _ := store.claimSnapshot()
	runner.claimAndDispatch(context.Background(), sem, &tasks)
	tasks.Wait()
	claimCallsAfter, _ := store.claimSnapshot()
	if claimCallsAfter != claimCallsBefore {
		t.Fatalf("无空闲槽位时不应继续抢占: before=%d after=%d", claimCallsBefore, claimCallsAfter)
	}
}
