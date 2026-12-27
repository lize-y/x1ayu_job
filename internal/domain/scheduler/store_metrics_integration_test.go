package scheduler_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/lize-y/x1ayu_job/internal/domain/scheduler"
	platformqueue "github.com/lize-y/x1ayu_job/internal/platform/queue"
)

// leaseEvent 记录一次租约回收指标观测。
type leaseEvent struct {
	stage  string
	action string
}

// recordingMetrics 实现 scheduler.MetricsRecorder，用于集成测试断言真实回收链路。
type recordingMetrics struct {
	mu         sync.Mutex
	dispatches int
	leases     []leaseEvent
}

func (r *recordingMetrics) ObserveDispatch(_ string, _ int, _ time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.dispatches++
}

func (r *recordingMetrics) IncLeaseReclaimed(stage, action string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.leases = append(r.leases, leaseEvent{stage: stage, action: action})
}

func (r *recordingMetrics) leaseCounts() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	counts := make(map[string]int, len(r.leases))
	for _, event := range r.leases {
		counts[event.stage+"->"+event.action]++
	}
	return counts
}

func TestStoreIntegrationReclaimReportsMetricsByStageAndAction(t *testing.T) {
	pool := newAlertIntegrationPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	store, err := scheduler.NewStoreWithAlertEnqueuer(pool, scheduler.NoopAlertEnqueuer{})
	if err != nil {
		t.Fatalf("创建调度存储失败: %v", err)
	}
	recorder := &recordingMetrics{}
	store.SetMetricsRecorder(recorder)

	projectID := fmt.Sprintf("itest-reclaim-metrics-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		if _, execErr := pool.Exec(cleanupCtx, `DELETE FROM project_endpoints WHERE project_id = $1`, projectID); execErr != nil {
			t.Logf("清理接入点 %s 失败: %v", projectID, execErr)
		}
	})
	if _, execErr := store.CreateEndpoint(ctx, scheduler.CreateEndpointParams{
		ProjectID:     projectID,
		Name:          "租约回收指标测试接入点",
		BaseURL:       "http://127.0.0.1:18080",
		ActiveKeyID:   "k_active",
		ActiveSecret:  "secret-active",
		HTTPTimeoutMS: 500,
	}); execErr != nil {
		t.Fatalf("创建接入点失败: %v", execErr)
	}

	createDef := func(jobKey string, maxRetries int, expirePolicy string) {
		t.Helper()
		if _, defErr := store.CreateJobDefinition(ctx, scheduler.CreateJobDefinitionParams{
			ProjectID:            projectID,
			JobKey:               jobKey,
			Name:                 jobKey,
			TargetPath:           "/jobs/async",
			HTTPMethod:           scheduler.HTTPMethodPost,
			ScheduleType:         scheduler.ScheduleTypeManual,
			MaxRetries:           maxRetries,
			AllowAsync:           true,
			DispatchLeaseTTLSec:  10,
			AcceptedLeaseTTLSec:  60,
			AcceptedExpirePolicy: expirePolicy,
		}); defErr != nil {
			t.Fatalf("创建任务定义 %s 失败: %v", jobKey, defErr)
		}
	}
	createClaimedRun := func(jobKey string) scheduler.ClaimedRun {
		t.Helper()
		if _, runErr := store.CreateManualRun(ctx, scheduler.CreateManualRunParams{
			ProjectID:      projectID,
			JobKey:         jobKey,
			IdempotencyKey: fmt.Sprintf("%s:%s:%d", projectID, jobKey, time.Now().UnixNano()),
			ScheduledAt:    time.Now().UTC().Add(-time.Second),
		}); runErr != nil {
			t.Fatalf("创建执行记录失败: %v", runErr)
		}
		claimed, claimErr := store.ClaimDueRuns(ctx, 1, 5*time.Second)
		if claimErr != nil || len(claimed) != 1 {
			t.Fatalf("抢占执行记录失败: len=%d err=%v", len(claimed), claimErr)
		}
		return claimed[0]
	}
	expireLease := func(runID string) {
		t.Helper()
		if _, execErr := pool.Exec(ctx, `
UPDATE job_runs
SET lease_until = NOW() - INTERVAL '1 second'
WHERE run_id = $1
`, runID); execErr != nil {
			t.Fatalf("设置过期租约失败: %v", execErr)
		}
	}

	// DISPATCHING 过期：未超限退回 RETRY_WAIT。
	createDef("metrics-disp-retry", 3, "")
	dispRetry := createClaimedRun("metrics-disp-retry")
	expireLease(dispRetry.RunID)

	// DISPATCHING 过期：已达上限转 DEAD。
	createDef("metrics-disp-dead", 1, "")
	dispDead := createClaimedRun("metrics-disp-dead")
	expireLease(dispDead.RunID)

	// ACCEPTED 过期：显式 RETRY 策略退回 RETRY_WAIT。
	createDef("metrics-acc-retry", 3, scheduler.AcceptedExpirePolicyRetry)
	accRetry := createClaimedRun("metrics-acc-retry")
	if markErr := store.MarkAccepted(ctx, accRetry.RunID, accRetry.Attempt, 202,
		scheduler.HashCallbackToken("token-metrics-retry"), time.Minute); markErr != nil {
		t.Fatalf("推进 ACCEPTED 失败: %v", markErr)
	}
	expireLease(accRetry.RunID)

	// ACCEPTED 过期：默认 DEAD 策略直接转 DEAD。
	createDef("metrics-acc-dead", 3, "")
	accDead := createClaimedRun("metrics-acc-dead")
	if markErr := store.MarkAccepted(ctx, accDead.RunID, accDead.Attempt, 202,
		scheduler.HashCallbackToken("token-metrics-dead"), time.Minute); markErr != nil {
		t.Fatalf("推进 ACCEPTED 失败: %v", markErr)
	}
	expireLease(accDead.RunID)

	policy := scheduler.BackoffPolicy{Base: time.Minute, Max: 5 * time.Minute, JitterRatio: 0}
	reclaimed, err := store.ReclaimExpiredLeasesWithPolicy(ctx, 100, policy)
	if err != nil {
		t.Fatalf("ReclaimExpiredLeasesWithPolicy 失败: %v", err)
	}
	if reclaimed < 4 {
		t.Fatalf("回收数量 = %d，期望至少 4", reclaimed)
	}

	counts := recorder.leaseCounts()
	want := map[string]int{
		"DISPATCHING->RETRY_WAIT": 1,
		"DISPATCHING->DEAD":       1,
		"ACCEPTED->RETRY_WAIT":    1,
		"ACCEPTED->DEAD":          1,
	}
	for key, wantCount := range want {
		if counts[key] != wantCount {
			t.Fatalf("租约回收指标 %s = %d，期望 %d（完整计数 %v）", key, counts[key], wantCount, counts)
		}
	}
}

func TestStoreIntegrationReclaimMetricsNotIncrementedOnRollback(t *testing.T) {
	pool := newAlertIntegrationPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 注入必失败的告警入队器，使租约回收事务整体回滚。
	store, err := scheduler.NewStoreWithAlertEnqueuer(pool, failingAlertEnqueuer{})
	if err != nil {
		t.Fatalf("创建调度存储失败: %v", err)
	}
	recorder := &recordingMetrics{}
	store.SetMetricsRecorder(recorder)

	projectID := fmt.Sprintf("itest-reclaim-rollback-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		if _, execErr := pool.Exec(cleanupCtx, `DELETE FROM project_endpoints WHERE project_id = $1`, projectID); execErr != nil {
			t.Logf("清理接入点 %s 失败: %v", projectID, execErr)
		}
	})
	if _, execErr := store.CreateEndpoint(ctx, scheduler.CreateEndpointParams{
		ProjectID:     projectID,
		Name:          "租约回收回滚测试接入点",
		BaseURL:       "http://127.0.0.1:18080",
		ActiveKeyID:   "k_active",
		ActiveSecret:  "secret-active",
		HTTPTimeoutMS: 500,
	}); execErr != nil {
		t.Fatalf("创建接入点失败: %v", execErr)
	}
	if _, defErr := store.CreateJobDefinition(ctx, scheduler.CreateJobDefinitionParams{
		ProjectID:           projectID,
		JobKey:              "rollback-reclaim",
		Name:                "rollback-reclaim",
		TargetPath:          "/jobs/async",
		HTTPMethod:          scheduler.HTTPMethodPost,
		ScheduleType:        scheduler.ScheduleTypeManual,
		MaxRetries:          3,
		DispatchLeaseTTLSec: 10,
		AcceptedLeaseTTLSec: 60,
	}); defErr != nil {
		t.Fatalf("创建任务定义失败: %v", defErr)
	}
	if _, runErr := store.CreateManualRun(ctx, scheduler.CreateManualRunParams{
		ProjectID:      projectID,
		JobKey:         "rollback-reclaim",
		IdempotencyKey: fmt.Sprintf("%s:rollback:%d", projectID, time.Now().UnixNano()),
		ScheduledAt:    time.Now().UTC().Add(-time.Second),
	}); runErr != nil {
		t.Fatalf("创建执行记录失败: %v", runErr)
	}
	claimed, err := store.ClaimDueRuns(ctx, 1, 5*time.Second)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("抢占执行记录失败: len=%d err=%v", len(claimed), err)
	}
	if _, err := pool.Exec(ctx, `UPDATE job_runs SET lease_until = NOW() - INTERVAL '1 second' WHERE run_id = $1`, claimed[0].RunID); err != nil {
		t.Fatalf("设置过期租约失败: %v", err)
	}

	if _, err := store.ReclaimExpiredLeasesWithPolicy(ctx, 10, scheduler.DefaultBackoffPolicy()); err == nil {
		t.Fatal("告警入队失败时租约回收事务应回滚并返回错误")
	}
	if counts := recorder.leaseCounts(); len(counts) != 0 {
		t.Fatalf("事务回滚时不应递增租约回收指标: %v", counts)
	}
}

func TestStoreIntegrationCountBacklog(t *testing.T) {
	pool := newAlertIntegrationPool(t)
	store := scheduler.NewStore(pool)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 统计两个独立项目的差值，避免其他并行测试数据影响断言。
	projectA := fmt.Sprintf("itest-backlog-a-%d", time.Now().UnixNano())
	projectB := fmt.Sprintf("itest-backlog-b-%d", time.Now().UnixNano())
	for _, projectID := range []string{projectA, projectB} {
		t.Cleanup(func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cleanupCancel()
			if _, execErr := pool.Exec(cleanupCtx, `DELETE FROM project_endpoints WHERE project_id = $1`, projectID); execErr != nil {
				t.Logf("清理接入点 %s 失败: %v", projectID, execErr)
			}
		})
		if _, err := store.CreateEndpoint(ctx, scheduler.CreateEndpointParams{
			ProjectID:     projectID,
			Name:          "积压统计测试接入点",
			BaseURL:       "http://127.0.0.1:18080",
			ActiveKeyID:   "k_active",
			ActiveSecret:  "secret-active",
			HTTPTimeoutMS: 500,
		}); err != nil {
			t.Fatalf("创建接入点失败: %v", err)
		}
		if _, err := store.CreateJobDefinition(ctx, scheduler.CreateJobDefinitionParams{
			ProjectID:    projectID,
			JobKey:       "backlog-job",
			Name:         "backlog-job",
			TargetPath:   "/jobs/ok",
			HTTPMethod:   scheduler.HTTPMethodPost,
			ScheduleType: scheduler.ScheduleTypeManual,
			MaxRetries:   3,
		}); err != nil {
			t.Fatalf("创建任务定义失败: %v", err)
		}
	}

	before, err := store.CountBacklog(ctx)
	if err != nil {
		t.Fatalf("CountBacklog 失败: %v", err)
	}

	// projectA 新建 3 条 PENDING。
	future := time.Now().UTC().Add(time.Hour)
	pendingRunIDs := make([]string, 0, 3)
	for i := 0; i < 3; i++ {
		run, createErr := store.CreateManualRun(ctx, scheduler.CreateManualRunParams{
			ProjectID:      projectA,
			JobKey:         "backlog-job",
			IdempotencyKey: fmt.Sprintf("%s:pending:%d", projectA, i),
			ScheduledAt:    future,
		})
		if createErr != nil {
			t.Fatalf("创建 PENDING 执行记录失败: %v", createErr)
		}
		pendingRunIDs = append(pendingRunIDs, run.RunID)
	}
	// projectA 再抢占一条不影响统计的已到期记录并转入 RETRY_WAIT。
	retryRun, retryErr := store.CreateManualRun(ctx, scheduler.CreateManualRunParams{
		ProjectID:      projectA,
		JobKey:         "backlog-job",
		IdempotencyKey: fmt.Sprintf("%s:retry:%d", projectA, time.Now().UnixNano()),
		ScheduledAt:    time.Now().UTC().Add(-time.Second),
	})
	if retryErr != nil {
		t.Fatalf("创建待抢占执行记录失败: %v", retryErr)
	}
	// 通过直接 SQL 把该记录置为可被当前抢占批次唯一选中的状态：先清除其他到期记录的影响，
	// 只断言本记录自身状态变化带来的差值。
	if _, execErr := pool.Exec(ctx, `UPDATE job_runs SET status = 'RETRY_WAIT', next_run_at = NOW() - INTERVAL '1 second' WHERE run_id = $1`, retryRun.RunID); execErr != nil {
		t.Fatalf("模拟 RETRY_WAIT 失败: %v", execErr)
	}

	after, err := store.CountBacklog(ctx)
	if err != nil {
		t.Fatalf("CountBacklog 失败: %v", err)
	}
	if after.Pending-before.Pending < 3 {
		t.Fatalf("PENDING 增量 = %d，期望至少 3", after.Pending-before.Pending)
	}
	if after.RetryWait-before.RetryWait < 1 {
		t.Fatalf("RETRY_WAIT 增量 = %d，期望至少 1", after.RetryWait-before.RetryWait)
	}

	// 清理本测试新增的 3 条 PENDING 后，PENDING 数量应回落。
	if _, execErr := pool.Exec(ctx, `DELETE FROM job_runs WHERE run_id = ANY($1::text[])`, pendingRunIDs); execErr != nil {
		t.Fatalf("清理 PENDING 执行记录失败: %v", execErr)
	}
	cleaned, err := store.CountBacklog(ctx)
	if err != nil {
		t.Fatalf("CountBacklog 失败: %v", err)
	}
	if cleaned.Pending-before.Pending != 0 {
		t.Fatalf("清理后 PENDING 增量 = %d，期望 0", cleaned.Pending-before.Pending)
	}
}

func TestQueueCountPendingJobs(t *testing.T) {
	pool := newAlertIntegrationPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := platformqueue.RunMigrations(ctx, pool); err != nil {
		t.Fatalf("执行 River 迁移失败: %v", err)
	}

	before, err := platformqueue.CountPendingJobs(ctx, pool)
	if err != nil {
		t.Fatalf("CountPendingJobs 失败: %v", err)
	}

	// 插入 3 条待处理状态（available / retryable / scheduled）与 1 条 completed 记录。
	if _, insertErr := pool.Exec(ctx, `
INSERT INTO river_job (kind, args, state, max_attempts, priority, scheduled_at, attempted_at, finalized_at)
VALUES
  ('itest.metrics', '{}'::jsonb, 'available', 1, 1, NOW(), NOW(), NULL),
  ('itest.metrics', '{}'::jsonb, 'retryable', 1, 1, NOW(), NOW(), NULL),
  ('itest.metrics', '{}'::jsonb, 'scheduled', 1, 1, NOW() + INTERVAL '1 hour', NOW(), NULL),
  ('itest.metrics', '{}'::jsonb, 'completed', 1, 1, NOW(), NOW(), NOW())
`); insertErr != nil {
		t.Fatalf("插入 River 测试任务失败: %v", insertErr)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		if _, execErr := pool.Exec(cleanupCtx, `DELETE FROM river_job WHERE kind = 'itest.metrics'`); execErr != nil {
			t.Logf("清理 River 测试任务失败: %v", execErr)
		}
	})

	after, err := platformqueue.CountPendingJobs(ctx, pool)
	if err != nil {
		t.Fatalf("CountPendingJobs 失败: %v", err)
	}
	if after-before != 3 {
		t.Fatalf("River 待处理任务增量 = %d，期望 3", after-before)
	}

	if _, err := platformqueue.CountPendingJobs(ctx, nil); err == nil {
		t.Fatal("连接池为空时应返回错误")
	}
}
