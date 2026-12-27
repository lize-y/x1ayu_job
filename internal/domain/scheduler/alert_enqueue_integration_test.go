package scheduler_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	"github.com/lize-y/x1ayu_job/internal/domain/alert"
	"github.com/lize-y/x1ayu_job/internal/domain/scheduler"
	"github.com/lize-y/x1ayu_job/internal/platform/db"
	platformqueue "github.com/lize-y/x1ayu_job/internal/platform/queue"
	"github.com/lize-y/x1ayu_job/migrations"
)

func newAlertIntegrationPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := strings.TrimSpace(os.Getenv("TEST_DATABASE_URL"))
	if dsn == "" {
		t.Skip("未设置 TEST_DATABASE_URL，跳过 River 事务入队集成测试")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool, err := db.NewPool(ctx, dsn)
	if err != nil {
		t.Fatalf("创建集成测试连接池失败: %v", err)
	}
	t.Cleanup(pool.Close)
	if err := db.Migrate(ctx, pool, migrations.FS); err != nil {
		t.Fatalf("执行集成测试迁移失败: %v", err)
	}
	if err := platformqueue.RunMigrations(ctx, pool); err != nil {
		t.Fatalf("执行 River 迁移失败: %v", err)
	}
	return pool
}

func newAlertRiverEnqueuer(t *testing.T, pool *pgxpool.Pool) *alert.Enqueuer {
	t.Helper()
	client, err := river.NewClient(riverpgxv5.New(pool), &river.Config{
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("创建 River 客户端失败: %v", err)
	}
	return alert.NewEnqueuer(client)
}

type failingAlertEnqueuer struct {
	err error
}

func (f failingAlertEnqueuer) EnqueueAlertTx(_ context.Context, _ pgx.Tx, _ scheduler.AlertEvent) error {
	if f.err != nil {
		return f.err
	}
	return errors.New("模拟入队失败")
}

type alertIntegrationFixture struct {
	pool      *pgxpool.Pool
	store     *scheduler.Store
	projectID string
}

func newAlertIntegrationFixture(t *testing.T, withEnqueuer bool, enqueuer scheduler.AlertEnqueuer) alertIntegrationFixture {
	t.Helper()
	pool := newAlertIntegrationPool(t)
	if withEnqueuer && enqueuer == nil {
		enqueuer = newAlertRiverEnqueuer(t, pool)
	}
	store, err := scheduler.NewStoreWithAlertEnqueuer(pool, enqueuer)
	if err != nil {
		t.Fatalf("创建调度存储失败: %v", err)
	}
	projectID := fmt.Sprintf("itest-alert-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := pool.Exec(cleanupCtx, `DELETE FROM river_job WHERE kind = $1 AND args->>'project_id' = $2`,
			alert.JobKind, projectID); err != nil {
			t.Logf("清理 River 任务失败: %v", err)
		}
		if _, err := pool.Exec(cleanupCtx, `DELETE FROM project_endpoints WHERE project_id = $1`, projectID); err != nil {
			t.Logf("清理接入点失败: %v", err)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := store.CreateEndpoint(ctx, scheduler.CreateEndpointParams{
		ProjectID:     projectID,
		Name:          "告警入队测试接入点",
		BaseURL:       "http://127.0.0.1:18080",
		ActiveKeyID:   "k_active",
		ActiveSecret:  "secret-active",
		HTTPTimeoutMS: 500,
	}); err != nil {
		t.Fatalf("创建接入点失败: %v", err)
	}
	return alertIntegrationFixture{pool: pool, store: store, projectID: projectID}
}

func (f alertIntegrationFixture) createClaimedRun(t *testing.T, jobKey string, allowAsync bool, maxRetries int) scheduler.ClaimedRun {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := f.store.CreateJobDefinition(ctx, scheduler.CreateJobDefinitionParams{
		ProjectID:           f.projectID,
		JobKey:              jobKey,
		Name:                jobKey,
		TargetPath:          "/jobs/async",
		HTTPMethod:          scheduler.HTTPMethodPost,
		ScheduleType:        scheduler.ScheduleTypeManual,
		MaxRetries:          maxRetries,
		AllowAsync:          allowAsync,
		DispatchLeaseTTLSec: 10,
		AcceptedLeaseTTLSec: 60,
	}); err != nil {
		t.Fatalf("创建任务定义失败: %v", err)
	}
	if _, err := f.store.CreateManualRun(ctx, scheduler.CreateManualRunParams{
		ProjectID:      f.projectID,
		JobKey:         jobKey,
		IdempotencyKey: fmt.Sprintf("%s:%s:%d", f.projectID, jobKey, time.Now().UnixNano()),
		TraceID:        "trace-" + jobKey,
		ScheduledAt:    time.Now().UTC().Add(-time.Second),
	}); err != nil {
		t.Fatalf("创建执行记录失败: %v", err)
	}
	claimed, err := f.store.ClaimDueRuns(ctx, 20, 5*time.Second)
	if err != nil {
		t.Fatalf("抢占执行记录失败: %v", err)
	}
	for i := range claimed {
		run := claimed[i]
		if run.ProjectID == f.projectID && run.JobKey == jobKey {
			return run
		}
	}
	t.Fatalf("未抢占到目标执行记录 %s/%s", f.projectID, jobKey)
	return scheduler.ClaimedRun{}
}

func queryAlertJob(t *testing.T, pool *pgxpool.Pool, runID string) (eventType, traceID, jobKey string, attempt int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := pool.QueryRow(ctx, `
SELECT args->>'event_type', args->>'trace_id', args->>'job_key', (args->>'attempt')::int
FROM river_job
WHERE kind = $1 AND args->>'run_id' = $2
ORDER BY id DESC
LIMIT 1
`, alert.JobKind, runID).Scan(&eventType, &traceID, &jobKey, &attempt)
	if err != nil {
		t.Fatalf("查询 River 告警任务失败: %v", err)
	}
	return eventType, traceID, jobKey, attempt
}

func TestAlertEnqueueAtomicWithStateTransitions(t *testing.T) {
	fixture := newAlertIntegrationFixture(t, true, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	run := fixture.createClaimedRun(t, "mark-dead-job", false, 1)
	finishedAt := time.Now().UTC().Truncate(time.Second)
	if err := fixture.store.MarkDead(ctx, run.RunID, run.Attempt, 500, "downstream 500", finishedAt); err != nil {
		t.Fatalf("MarkDead 失败: %v", err)
	}
	eventType, traceID, jobKey, attempt := queryAlertJob(t, fixture.pool, run.RunID)
	if eventType != alert.EventTypeDead || traceID != run.TraceID || jobKey != "mark-dead-job" || attempt != run.Attempt {
		t.Fatalf("MarkDead 入队参数异常: event=%s trace=%s job=%s attempt=%d", eventType, traceID, jobKey, attempt)
	}

	cbRun := fixture.createClaimedRun(t, "callback-dead-job", true, 1)
	if err := fixture.store.MarkAccepted(ctx, cbRun.RunID, cbRun.Attempt, 202,
		scheduler.HashCallbackToken("cb-token"), time.Minute); err != nil {
		t.Fatalf("推进 ACCEPTED 失败: %v", err)
	}
	retryable := false
	res, err := fixture.store.ApplyCallback(ctx, scheduler.CallbackParams{
		RunID:         cbRun.RunID,
		ProjectID:     fixture.projectID,
		CallbackToken: "cb-token",
		Attempt:       cbRun.Attempt,
		Status:        "FAILED",
		Message:       "permanent failure",
		Retryable:     &retryable,
		FinishedAt:    finishedAt,
	})
	if err != nil {
		t.Fatalf("ApplyCallback 失败: %v", err)
	}
	if res.Outcome != scheduler.CallbackResultDead {
		t.Fatalf("回调结果 = %q，期望 dead", res.Outcome)
	}
	eventType, traceID, jobKey, attempt = queryAlertJob(t, fixture.pool, cbRun.RunID)
	if eventType != alert.EventTypeDead || traceID != cbRun.TraceID || jobKey != "callback-dead-job" || attempt != cbRun.Attempt {
		t.Fatalf("ApplyCallback 入队参数异常: event=%s trace=%s job=%s attempt=%d", eventType, traceID, jobKey, attempt)
	}
}

func TestAlertEnqueueOnReclaimDeadAndLeaseExpired(t *testing.T) {
	fixture := newAlertIntegrationFixture(t, true, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	retryRun := fixture.createClaimedRun(t, "reclaim-lease-retry", true, 3)
	if err := fixture.store.MarkAccepted(ctx, retryRun.RunID, retryRun.Attempt, 202,
		scheduler.HashCallbackToken("retry-token"), time.Minute); err != nil {
		t.Fatalf("推进 ACCEPTED 失败: %v", err)
	}
	// 显式配置 RETRY 策略，验证 ACCEPTED 租约过期退回 RETRY_WAIT 时事件类型为 LEASE_EXPIRED。
	if _, err := fixture.pool.Exec(ctx, `UPDATE job_runs SET accepted_expire_policy = 'RETRY', lease_until = NOW() - INTERVAL '1 second' WHERE run_id = $1`, retryRun.RunID); err != nil {
		t.Fatalf("模拟租约过期失败: %v", err)
	}
	deadRun := fixture.createClaimedRun(t, "reclaim-lease-dead", true, 1)
	if err := fixture.store.MarkAccepted(ctx, deadRun.RunID, deadRun.Attempt, 202,
		scheduler.HashCallbackToken("dead-token"), time.Minute); err != nil {
		t.Fatalf("推进 ACCEPTED 失败: %v", err)
	}
	if _, err := fixture.pool.Exec(ctx, `UPDATE job_runs SET lease_until = NOW() - INTERVAL '1 second' WHERE run_id = $1`, deadRun.RunID); err != nil {
		t.Fatalf("模拟租约过期失败: %v", err)
	}

	if _, err := fixture.store.ReclaimExpiredLeasesWithPolicy(ctx, 100,
		scheduler.BackoffPolicy{Base: time.Minute, Max: 5 * time.Minute, JitterRatio: 0}); err != nil {
		t.Fatalf("ReclaimExpiredLeasesWithPolicy 失败: %v", err)
	}
	eventType, _, _, _ := queryAlertJob(t, fixture.pool, retryRun.RunID)
	if eventType != alert.EventTypeLeaseExpired {
		t.Fatalf("退回 RETRY_WAIT 的租约事件类型 = %q，期望 LEASE_EXPIRED", eventType)
	}
	eventType, _, _, _ = queryAlertJob(t, fixture.pool, deadRun.RunID)
	if eventType != alert.EventTypeDead {
		t.Fatalf("进入 DEAD 的租约事件类型 = %q，期望 DEAD", eventType)
	}
}

func TestAlertEnqueueFailureRollsBackStateTransition(t *testing.T) {
	fixture := newAlertIntegrationFixture(t, true, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	run := fixture.createClaimedRun(t, "rollback-mark-dead", false, 1)
	failingStore, storeErr := scheduler.NewStoreWithAlertEnqueuer(fixture.pool, failingAlertEnqueuer{})
	if storeErr != nil {
		t.Fatalf("创建调度存储失败: %v", storeErr)
	}
	if err := failingStore.MarkDead(ctx, run.RunID, run.Attempt, 500, "boom", time.Now().UTC()); err == nil {
		t.Fatal("入队失败时 MarkDead 应返回错误")
	}
	after, err := fixture.store.GetRunByRunID(ctx, run.RunID)
	if err != nil {
		t.Fatalf("查询执行记录失败: %v", err)
	}
	if after.Status != scheduler.RunStatusDispatching {
		t.Fatalf("事务回滚后状态 = %q，期望仍为 DISPATCHING", after.Status)
	}
	var count int
	if countErr := fixture.pool.QueryRow(ctx, `SELECT COUNT(*) FROM river_job WHERE kind = $1 AND args->>'run_id' = $2`,
		alert.JobKind, run.RunID).Scan(&count); countErr != nil {
		t.Fatalf("统计 River 任务失败: %v", countErr)
	}
	if count != 0 {
		t.Fatalf("回滚后不应存在告警任务，实际 %d 条", count)
	}

	cbRun := fixture.createClaimedRun(t, "rollback-callback-dead", true, 1)
	if markErr := fixture.store.MarkAccepted(ctx, cbRun.RunID, cbRun.Attempt, 202,
		scheduler.HashCallbackToken("rollback-token"), time.Minute); markErr != nil {
		t.Fatalf("推进 ACCEPTED 失败: %v", markErr)
	}
	retryable := false
	if _, applyErr := failingStore.ApplyCallback(ctx, scheduler.CallbackParams{
		RunID:         cbRun.RunID,
		ProjectID:     fixture.projectID,
		CallbackToken: "rollback-token",
		Attempt:       cbRun.Attempt,
		Status:        "FAILED",
		Message:       "permanent failure",
		Retryable:     &retryable,
		FinishedAt:    time.Now().UTC(),
	}); applyErr == nil {
		t.Fatal("入队失败时 ApplyCallback 应返回错误")
	}
	cbAfter, err := fixture.store.GetRunByRunID(ctx, cbRun.RunID)
	if err != nil {
		t.Fatalf("查询回调执行记录失败: %v", err)
	}
	if cbAfter.Status != scheduler.RunStatusAccepted {
		t.Fatalf("回调事务回滚后状态 = %q，期望仍为 ACCEPTED", cbAfter.Status)
	}
}
