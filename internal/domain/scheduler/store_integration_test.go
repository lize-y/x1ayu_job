package scheduler

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lize-y/x1ayu_job/internal/platform/db"
	"github.com/lize-y/x1ayu_job/migrations"
)

func newIntegrationPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := strings.TrimSpace(os.Getenv("TEST_DATABASE_URL"))
	if dsn == "" {
		t.Skip("未设置 TEST_DATABASE_URL，跳过 PostgreSQL 集成测试")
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
	return pool
}

func TestStoreIntegrationClaimDueRunsConcurrent(t *testing.T) {
	pool := newIntegrationPool(t)
	store := NewStore(pool)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	projectID := fmt.Sprintf("itest-claim-%d", time.Now().UnixNano())
	jobKey := "concurrent-job"
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		if _, err := pool.Exec(cleanupCtx, `DELETE FROM project_endpoints WHERE project_id = $1`, projectID); err != nil {
			t.Logf("清理接入点 %s 失败: %v", projectID, err)
		}
	})

	if _, err := store.CreateEndpoint(ctx, CreateEndpointParams{
		ProjectID:     projectID,
		Name:          "并发抢占测试接入点",
		BaseURL:       "http://127.0.0.1:18080",
		ActiveKeyID:   "k_active",
		ActiveSecret:  "secret-active",
		HTTPTimeoutMS: 500,
	}); err != nil {
		t.Fatalf("创建接入点失败: %v", err)
	}
	if _, err := store.CreateJobDefinition(ctx, CreateJobDefinitionParams{
		ProjectID:           projectID,
		JobKey:              jobKey,
		Name:                "并发抢占测试任务",
		TargetPath:          "/jobs/ok",
		HTTPMethod:          HTTPMethodPost,
		ScheduleType:        ScheduleTypeManual,
		MaxRetries:          3,
		DispatchLeaseTTLSec: 3,
		AcceptedLeaseTTLSec: 30,
	}); err != nil {
		t.Fatalf("创建任务定义失败: %v", err)
	}

	const totalRuns = 24
	runIDs := make(map[string]bool, totalRuns)
	scheduledAt := time.Now().UTC().Add(-time.Second)
	for i := 0; i < totalRuns; i++ {
		run, err := store.CreateManualRun(ctx, CreateManualRunParams{
			ProjectID:      projectID,
			JobKey:         jobKey,
			IdempotencyKey: fmt.Sprintf("%s:%s:itest:%d", projectID, jobKey, i),
			ScheduledAt:    scheduledAt,
		})
		if err != nil {
			t.Fatalf("创建第 %d 条执行记录失败: %v", i, err)
		}
		runIDs[run.RunID] = true
	}

	const workers = 8
	start := make(chan struct{})
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		claimed = make(map[string]bool, totalRuns)
		errs    []error
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for {
				batch, err := store.ClaimDueRuns(ctx, 3, 5*time.Second)
				if err != nil {
					mu.Lock()
					errs = append(errs, err)
					mu.Unlock()
					return
				}
				if len(batch) == 0 {
					return
				}
				mu.Lock()
				for _, run := range batch {
					if run.Status != RunStatusDispatching || run.Attempt != 1 {
						errs = append(errs, fmt.Errorf("抢占结果状态异常: run=%s status=%s attempt=%d",
							run.RunID, run.Status, run.Attempt))
					}
					if run.DispatchLeaseTTL != 3*time.Second {
						errs = append(errs, fmt.Errorf("抢占租约时长 = %v, want 3s", run.DispatchLeaseTTL))
					}
					if claimed[run.RunID] {
						errs = append(errs, fmt.Errorf("执行记录被重复抢占: %s", run.RunID))
					}
					claimed[run.RunID] = true
				}
				mu.Unlock()
			}
		}()
	}
	close(start)
	wg.Wait()

	if len(errs) > 0 {
		t.Fatalf("并发抢占出现异常: %v", errs[0])
	}
	if len(claimed) != totalRuns {
		t.Fatalf("抢占到的执行记录数 = %d, want %d", len(claimed), totalRuns)
	}
	for runID := range runIDs {
		if !claimed[runID] {
			t.Fatalf("执行记录 %s 未被任何 worker 抢占", runID)
		}
	}

	again, err := store.ClaimDueRuns(ctx, 10, time.Second)
	if err != nil {
		t.Fatalf("二次抢占查询失败: %v", err)
	}
	if len(again) != 0 {
		t.Fatalf("已抢占记录不应被再次抢占，实际返回 %d 条", len(again))
	}
}

func TestStoreIntegrationApplyCallbackStateMachine(t *testing.T) {
	pool := newIntegrationPool(t)
	store := NewStore(pool)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	projectID := fmt.Sprintf("itest-callback-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		if _, err := pool.Exec(cleanupCtx, `DELETE FROM project_endpoints WHERE project_id = $1`, projectID); err != nil {
			t.Logf("清理接入点 %s 失败: %v", projectID, err)
		}
	})
	if _, err := store.CreateEndpoint(ctx, CreateEndpointParams{
		ProjectID:     projectID,
		Name:          "回调状态机测试接入点",
		BaseURL:       "http://127.0.0.1:18080",
		ActiveKeyID:   "k_active",
		ActiveSecret:  "secret-active",
		HTTPTimeoutMS: 500,
	}); err != nil {
		t.Fatalf("创建接入点失败: %v", err)
	}

	createAcceptedRun := func(jobKey string, maxRetries int, token string) (string, int) {
		t.Helper()
		if _, err := store.CreateJobDefinition(ctx, CreateJobDefinitionParams{
			ProjectID:           projectID,
			JobKey:              jobKey,
			Name:                jobKey,
			TargetPath:          "/jobs/async",
			HTTPMethod:          HTTPMethodPost,
			ScheduleType:        ScheduleTypeManual,
			MaxRetries:          maxRetries,
			AllowAsync:          true,
			DispatchLeaseTTLSec: 10,
			AcceptedLeaseTTLSec: 60,
		}); err != nil {
			t.Fatalf("创建任务定义 %s 失败: %v", jobKey, err)
		}
		if _, err := store.CreateManualRun(ctx, CreateManualRunParams{
			ProjectID:      projectID,
			JobKey:         jobKey,
			IdempotencyKey: fmt.Sprintf("%s:%s:%d", projectID, jobKey, time.Now().UnixNano()),
			ScheduledAt:    time.Now().UTC().Add(-time.Second),
		}); err != nil {
			t.Fatalf("创建执行记录失败: %v", err)
		}
		claimed, err := store.ClaimDueRuns(ctx, 1, 5*time.Second)
		if err != nil || len(claimed) != 1 {
			t.Fatalf("抢占执行记录失败: len=%d err=%v", len(claimed), err)
		}
		if err := store.MarkAccepted(ctx, claimed[0].RunID, claimed[0].Attempt, 202,
			HashCallbackToken(token), time.Minute); err != nil {
			t.Fatalf("推进 ACCEPTED 失败: %v", err)
		}
		return claimed[0].RunID, claimed[0].Attempt
	}

	t.Run("成功回调与重复幂等及归属令牌校验", func(t *testing.T) {
		const token = "callback-token-success"
		runID, attempt := createAcceptedRun("callback-success", 3, token)
		finishedAt := time.Now().UTC().Truncate(time.Second)

		if _, err := store.ApplyCallback(ctx, CallbackParams{
			RunID:         runID,
			ProjectID:     "wrong-project",
			CallbackToken: token,
			Attempt:       attempt,
			Status:        "SUCCEEDED",
			FinishedAt:    finishedAt,
		}); !errors.Is(err, ErrForbidden) {
			t.Fatalf("项目归属不匹配应返回 ErrForbidden，实际 %v", err)
		}
		if _, err := store.ApplyCallback(ctx, CallbackParams{
			RunID:         runID,
			ProjectID:     projectID,
			CallbackToken: "wrong-token",
			Attempt:       attempt,
			Status:        "SUCCEEDED",
			FinishedAt:    finishedAt,
		}); !errors.Is(err, ErrUnauthorized) {
			t.Fatalf("回调令牌错误应返回 ErrUnauthorized，实际 %v", err)
		}
		if _, err := store.ApplyCallback(ctx, CallbackParams{
			RunID:         "missing-run",
			ProjectID:     projectID,
			CallbackToken: token,
			Attempt:       1,
			Status:        "SUCCEEDED",
		}); !errors.Is(err, ErrNotFound) {
			t.Fatalf("执行记录不存在应返回 ErrNotFound，实际 %v", err)
		}

		res, err := store.ApplyCallback(ctx, CallbackParams{
			RunID:         runID,
			ProjectID:     projectID,
			CallbackToken: token,
			Attempt:       attempt,
			Status:        "SUCCEEDED",
			Code:          "OK",
			Message:       "closed 142 expired orders",
			FinishedAt:    finishedAt,
		})
		if err != nil {
			t.Fatalf("ApplyCallback 成功分支返回错误: %v", err)
		}
		if res.Outcome != CallbackResultSucceeded || res.RunStatus != RunStatusSucceeded || res.JobKey != "callback-success" {
			t.Fatalf("回调处理结果异常: %+v", res)
		}
		run, err := store.GetRunByRunID(ctx, runID)
		if err != nil {
			t.Fatalf("查询执行记录失败: %v", err)
		}
		if run.Status != RunStatusSucceeded || run.LeaseUntil != nil || run.FinishedAt == nil ||
			!run.FinishedAt.UTC().Equal(finishedAt) {
			t.Fatalf("SUCCEEDED 状态字段异常: %+v", run)
		}
		attempts, err := store.ListAttemptsByRunID(ctx, runID)
		if err != nil || len(attempts) != 1 {
			t.Fatalf("查询投递明细失败: len=%d err=%v", len(attempts), err)
		}
		if attempts[0].Outcome != AttemptOutcomeSucceeded || attempts[0].ResponseSummary != "closed 142 expired orders" ||
			attempts[0].ErrorMessage != "" || attempts[0].CallbackAt == nil ||
			!attempts[0].CallbackAt.UTC().Equal(finishedAt) {
			t.Fatalf("成功回调投递明细异常: %+v", attempts[0])
		}

		duplicate, err := store.ApplyCallback(ctx, CallbackParams{
			RunID:         runID,
			ProjectID:     projectID,
			CallbackToken: token,
			Attempt:       attempt,
			Status:        "FAILED",
			Retryable:     boolValue(false),
			FinishedAt:    finishedAt.Add(time.Minute),
		})
		if err != nil {
			t.Fatalf("重复回调应幂等成功: %v", err)
		}
		if duplicate.Outcome != CallbackResultAlreadyFinalized || duplicate.RunStatus != RunStatusSucceeded {
			t.Fatalf("重复回调结果异常: %+v", duplicate)
		}
		after, err := store.GetRunByRunID(ctx, runID)
		if err != nil || after.Status != RunStatusSucceeded || after.FinishedAt == nil || !after.FinishedAt.UTC().Equal(finishedAt) {
			t.Fatalf("重复回调不应覆盖终态: %+v err=%v", after, err)
		}
	})

	t.Run("可重试失败进入 RETRY_WAIT 并拦截旧 attempt 迟到回调", func(t *testing.T) {
		const token = "callback-token-retry"
		runID, attempt := createAcceptedRun("callback-retry", 3, token)
		finishedAt := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)

		res, err := store.ApplyCallback(ctx, CallbackParams{
			RunID:         runID,
			ProjectID:     projectID,
			CallbackToken: token,
			Attempt:       attempt,
			Status:        "FAILED",
			Code:          "DOWNSTREAM_ERROR",
			Message:       "temporary failure",
			Retryable:     boolValue(true),
			FinishedAt:    finishedAt,
			Backoff:       BackoffPolicy{Base: time.Second, Max: time.Minute, JitterRatio: 0},
		})
		if err != nil {
			t.Fatalf("可重试失败回调返回错误: %v", err)
		}
		if res.Outcome != CallbackResultRetryScheduled || res.RunStatus != RunStatusRetryWait {
			t.Fatalf("可重试失败回调结果异常: %+v", res)
		}
		run, err := store.GetRunByRunID(ctx, runID)
		if err != nil || run.Status != RunStatusRetryWait || run.LeaseUntil != nil || run.Attempt != attempt ||
			run.FinishedAt != nil || run.LastError != "temporary failure" ||
			run.NextRunAt.IsZero() {
			t.Fatalf("RETRY_WAIT 状态字段异常: %+v err=%v", run, err)
		}
		attempts, err := store.ListAttemptsByRunID(ctx, runID)
		if err != nil || len(attempts) != 1 || attempts[0].Outcome != AttemptOutcomeRetryableErr ||
			attempts[0].ErrorMessage != "temporary failure" || attempts[0].CallbackAt == nil {
			t.Fatalf("可重试失败投递明细异常: attempts=%+v err=%v", attempts, err)
		}

		// 将 next_run_at 拨回过去，模拟退避到期后被再次抢占。
		if _, execErr := pool.Exec(ctx, `UPDATE job_runs SET next_run_at = NOW() - INTERVAL '1 second' WHERE run_id = $1`, runID); execErr != nil {
			t.Fatalf("调整重试到期时间失败: %v", execErr)
		}
		claimed, err := store.ClaimDueRuns(ctx, 1, 5*time.Second)
		if err != nil || len(claimed) != 1 || claimed[0].RunID != runID || claimed[0].Attempt != attempt+1 {
			t.Fatalf("重试抢占异常: claimed=%+v err=%v", claimed, err)
		}
		// 保持同一令牌哈希进入新 attempt 的 ACCEPTED，验证仅凭 attempt 守卫拦截旧回调。
		if markErr := store.MarkAccepted(ctx, runID, claimed[0].Attempt, 202,
			HashCallbackToken(token), time.Minute); markErr != nil {
			t.Fatalf("重新推进 ACCEPTED 失败: %v", markErr)
		}
		stale, err := store.ApplyCallback(ctx, CallbackParams{
			RunID:         runID,
			ProjectID:     projectID,
			CallbackToken: token,
			Attempt:       attempt,
			Status:        "SUCCEEDED",
			FinishedAt:    time.Now().UTC(),
		})
		if err != nil {
			t.Fatalf("旧 attempt 回调应幂等返回: %v", err)
		}
		if stale.Outcome != CallbackResultIgnoredStale || stale.CurrentAttempt != attempt+1 ||
			stale.RunStatus != RunStatusAccepted {
			t.Fatalf("旧 attempt 回调结果异常: %+v", stale)
		}
		after, err := store.GetRunByRunID(ctx, runID)
		if err != nil || after.Status != RunStatusAccepted || after.Attempt != attempt+1 {
			t.Fatalf("旧 attempt 回调不应覆盖当前状态: %+v err=%v", after, err)
		}
	})

	t.Run("不可重试失败与超过重试上限进入 DEAD", func(t *testing.T) {
		cases := []struct {
			name       string
			jobKey     string
			maxRetries int
			retryable  bool
		}{
			{name: "不可重试", jobKey: "callback-dead-perm", maxRetries: 3, retryable: false},
			{name: "超过重试上限", jobKey: "callback-dead-limit", maxRetries: 1, retryable: true},
		}
		for _, tc := range cases {
			token := "token-" + tc.jobKey
			runID, attempt := createAcceptedRun(tc.jobKey, tc.maxRetries, token)
			finishedAt := time.Now().UTC().Truncate(time.Second)
			res, err := store.ApplyCallback(ctx, CallbackParams{
				RunID:         runID,
				ProjectID:     projectID,
				CallbackToken: token,
				Attempt:       attempt,
				Status:        "FAILED",
				Code:          "PERMANENT",
				Message:       "permanent failure",
				Retryable:     boolValue(tc.retryable),
				FinishedAt:    finishedAt,
			})
			if err != nil {
				t.Fatalf("%s 失败回调返回错误: %v", tc.name, err)
			}
			if res.Outcome != CallbackResultDead || res.RunStatus != RunStatusDead {
				t.Fatalf("%s 回调结果异常: %+v", tc.name, res)
			}
			run, err := store.GetRunByRunID(ctx, runID)
			if err != nil || run.Status != RunStatusDead || run.LeaseUntil != nil || run.FinishedAt == nil ||
				!run.FinishedAt.UTC().Equal(finishedAt) || run.LastError != "permanent failure" {
				t.Fatalf("%s DEAD 状态字段异常: %+v err=%v", tc.name, run, err)
			}
			attempts, err := store.ListAttemptsByRunID(ctx, runID)
			if err != nil || len(attempts) != 1 || attempts[0].Outcome != AttemptOutcomePermanentErr ||
				attempts[0].ErrorMessage != "permanent failure" {
				t.Fatalf("%s DEAD 投递明细异常: attempts=%+v err=%v", tc.name, attempts, err)
			}
		}
	})
}

func TestStoreIntegrationReclaimExpiredLeases(t *testing.T) {
	pool := newIntegrationPool(t)
	store := NewStore(pool)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	projectID := fmt.Sprintf("itest-reclaim-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		if _, err := pool.Exec(cleanupCtx, `DELETE FROM project_endpoints WHERE project_id = $1`, projectID); err != nil {
			t.Logf("清理接入点 %s 失败: %v", projectID, err)
		}
	})
	if _, err := store.CreateEndpoint(ctx, CreateEndpointParams{
		ProjectID:     projectID,
		Name:          "租约回收测试接入点",
		BaseURL:       "http://127.0.0.1:18080",
		ActiveKeyID:   "k_active",
		ActiveSecret:  "secret-active",
		HTTPTimeoutMS: 500,
	}); err != nil {
		t.Fatalf("创建接入点失败: %v", err)
	}

	createDef := func(jobKey string, maxRetries int) {
		t.Helper()
		if _, err := store.CreateJobDefinition(ctx, CreateJobDefinitionParams{
			ProjectID:           projectID,
			JobKey:              jobKey,
			Name:                jobKey,
			TargetPath:          "/jobs/async",
			HTTPMethod:          HTTPMethodPost,
			ScheduleType:        ScheduleTypeManual,
			MaxRetries:          maxRetries,
			AllowAsync:          true,
			DispatchLeaseTTLSec: 10,
			AcceptedLeaseTTLSec: 60,
		}); err != nil {
			t.Fatalf("创建任务定义 %s 失败: %v", jobKey, err)
		}
	}
	createClaimedRun := func(jobKey string) ClaimedRun {
		t.Helper()
		if _, err := store.CreateManualRun(ctx, CreateManualRunParams{
			ProjectID:      projectID,
			JobKey:         jobKey,
			IdempotencyKey: fmt.Sprintf("%s:%s:%d", projectID, jobKey, time.Now().UnixNano()),
			ScheduledAt:    time.Now().UTC().Add(-time.Second),
		}); err != nil {
			t.Fatalf("创建执行记录失败: %v", err)
		}
		claimed, err := store.ClaimDueRuns(ctx, 1, 5*time.Second)
		if err != nil || len(claimed) != 1 {
			t.Fatalf("抢占执行记录失败: len=%d err=%v", len(claimed), err)
		}
		return claimed[0]
	}
	expireLease := func(runID string) {
		t.Helper()
		if _, err := pool.Exec(ctx, `
UPDATE job_runs
SET lease_until = NOW() - INTERVAL '1 second'
WHERE run_id = $1
`, runID); err != nil {
			t.Fatalf("设置过期租约失败: %v", err)
		}
	}

	createDef("reclaim-dispatching-retry", 3)
	dispRetry := createClaimedRun("reclaim-dispatching-retry")
	expireLease(dispRetry.RunID)

	createDef("reclaim-dispatching-dead", 1)
	dispDead := createClaimedRun("reclaim-dispatching-dead")
	expireLease(dispDead.RunID)

	createDef("reclaim-accepted-retry", 3)
	accRetry := createClaimedRun("reclaim-accepted-retry")
	if err := store.MarkAccepted(ctx, accRetry.RunID, accRetry.Attempt, 202,
		HashCallbackToken("token-retry"), time.Minute); err != nil {
		t.Fatalf("推进 ACCEPTED 失败: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE job_runs SET lease_until = NOW() - INTERVAL '1 second' WHERE run_id = $1`, accRetry.RunID); err != nil {
		t.Fatalf("模拟 ACCEPTED 租约过期失败: %v", err)
	}

	createDef("reclaim-accepted-dead", 1)
	accDead := createClaimedRun("reclaim-accepted-dead")
	if err := store.MarkAccepted(ctx, accDead.RunID, accDead.Attempt, 202,
		HashCallbackToken("token-dead"), time.Minute); err != nil {
		t.Fatalf("推进 ACCEPTED 失败: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE job_runs SET lease_until = NOW() - INTERVAL '1 second' WHERE run_id = $1`, accDead.RunID); err != nil {
		t.Fatalf("模拟 ACCEPTED 租约过期失败: %v", err)
	}

	createDef("reclaim-not-expired", 3)
	notExpired := createClaimedRun("reclaim-not-expired")
	if err := store.MarkAccepted(ctx, notExpired.RunID, notExpired.Attempt, 202,
		HashCallbackToken("token-future"), time.Hour); err != nil {
		t.Fatalf("推进 ACCEPTED 失败: %v", err)
	}

	policy := BackoffPolicy{Base: time.Minute, Max: 5 * time.Minute, JitterRatio: 0}
	before := time.Now().UTC()
	reclaimed, err := store.ReclaimExpiredLeasesWithPolicy(ctx, 100, policy)
	if err != nil {
		t.Fatalf("ReclaimExpiredLeasesWithPolicy 返回错误: %v", err)
	}
	if reclaimed < 4 {
		t.Fatalf("回收数量 = %d，期望至少 4", reclaimed)
	}

	for _, tc := range []struct {
		name      string
		runID     string
		wantState string
	}{
		{name: "DISPATCHING 未超限", runID: dispRetry.RunID, wantState: RunStatusRetryWait},
		{name: "DISPATCHING 超限", runID: dispDead.RunID, wantState: RunStatusDead},
		{name: "ACCEPTED 未超限", runID: accRetry.RunID, wantState: RunStatusRetryWait},
		{name: "ACCEPTED 超限", runID: accDead.RunID, wantState: RunStatusDead},
	} {
		run, getErr := store.GetRunByRunID(ctx, tc.runID)
		if getErr != nil {
			t.Fatalf("%s 查询执行记录失败: %v", tc.name, getErr)
		}
		if run.Status != tc.wantState || run.LeaseUntil != nil {
			t.Fatalf("%s 回收后状态异常: %+v", tc.name, run)
		}
		if tc.wantState == RunStatusRetryWait {
			if run.FinishedAt != nil || run.NextRunAt.Before(before.Add(30*time.Second)) {
				t.Fatalf("%s RETRY_WAIT 字段异常: %+v", tc.name, run)
			}
		} else if run.FinishedAt == nil || run.FinishedAt.Before(before.Add(-time.Second)) {
			t.Fatalf("%s DEAD 未写入 finished_at: %+v", tc.name, run)
		}
		attempts, listErr := store.ListAttemptsByRunID(ctx, tc.runID)
		if listErr != nil || len(attempts) != 1 || attempts[0].Outcome != AttemptOutcomeLeaseExpired {
			t.Fatalf("%s 投递明细未记为 LEASE_EXPIRED: attempts=%+v err=%v", tc.name, attempts, listErr)
		}
	}

	futureRun, err := store.GetRunByRunID(ctx, notExpired.RunID)
	if err != nil {
		t.Fatalf("查询未过期租约记录失败: %v", err)
	}
	if futureRun.Status != RunStatusAccepted || futureRun.LeaseUntil == nil {
		t.Fatalf("未过期租约不应被回收: %+v", futureRun)
	}
}

func boolValue(v bool) *bool { return &v }

func TestStoreIntegrationPlanDueJobsIdempotent(t *testing.T) {
	pool := newIntegrationPool(t)
	store := NewStore(pool)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	projectID := fmt.Sprintf("itest-plan-%d", time.Now().UnixNano())
	jobKey := "cron-idempotent-job"
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		if _, err := pool.Exec(cleanupCtx, `DELETE FROM project_endpoints WHERE project_id = $1`, projectID); err != nil {
			t.Logf("清理接入点 %s 失败: %v", projectID, err)
		}
	})

	if _, err := store.CreateEndpoint(ctx, CreateEndpointParams{
		ProjectID:     projectID,
		Name:          "计划幂等测试接入点",
		BaseURL:       "http://127.0.0.1:18080",
		ActiveKeyID:   "k_active",
		ActiveSecret:  "secret-active",
		HTTPTimeoutMS: 500,
	}); err != nil {
		t.Fatalf("创建接入点失败: %v", err)
	}
	scheduledAt := time.Now().UTC().Truncate(time.Minute).Add(-time.Minute)
	_, err := store.CreateJobDefinition(ctx, CreateJobDefinitionParams{
		ProjectID:           projectID,
		JobKey:              jobKey,
		Name:                "计划幂等测试任务",
		TargetPath:          "/jobs/ok",
		HTTPMethod:          HTTPMethodPost,
		ScheduleType:        ScheduleTypeCron,
		CronExpr:            "* * * * *",
		Timezone:            "UTC",
		Payload:             []byte(`{"batch_size":200}`),
		MaxRetries:          3,
		DispatchLeaseTTLSec: 10,
		AcceptedLeaseTTLSec: 30,
		NextTriggerAt:       &scheduledAt,
	})
	if err != nil {
		t.Fatalf("创建 Cron 任务定义失败: %v", err)
	}

	const planners = 4
	start := make(chan struct{})
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		created int
		errs    []error
	)
	for i := 0; i < planners; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			count, planErr := store.PlanDueJobs(ctx, time.Now().UTC(), 10)
			if planErr != nil {
				mu.Lock()
				errs = append(errs, planErr)
				mu.Unlock()
				return
			}
			mu.Lock()
			created += count
			mu.Unlock()
		}()
	}
	close(start)
	wg.Wait()
	if len(errs) > 0 {
		t.Fatalf("并发 PlanDueJobs 出现异常: %v", errs[0])
	}
	if created != 1 {
		t.Fatalf("并发规划新建执行记录总数 = %d, want 1", created)
	}

	var runCount int
	if countErr := pool.QueryRow(ctx, `SELECT COUNT(*) FROM job_runs WHERE project_id = $1`, projectID).Scan(&runCount); countErr != nil {
		t.Fatalf("统计 job_runs 失败: %v", countErr)
	}
	if runCount != 1 {
		t.Fatalf("job_runs 数量 = %d, want 1", runCount)
	}

	var (
		runID        string
		runStatus    string
		attempt      int
		traceID      string
		runPayload   string
		runScheduled time.Time
	)
	if selectErr := pool.QueryRow(ctx, `
SELECT run_id, status, attempt, trace_id, payload::text, scheduled_at
FROM job_runs
WHERE project_id = $1
`, projectID).Scan(&runID, &runStatus, &attempt, &traceID, &runPayload, &runScheduled); selectErr != nil {
		t.Fatalf("查询计划生成的 job_runs 失败: %v", selectErr)
	}
	if runStatus != RunStatusPending || attempt != 0 || traceID == "" ||
		runPayload != `{"batch_size": 200}` || !runScheduled.Equal(scheduledAt) {
		t.Fatalf("计划生成执行记录字段异常: status=%s attempt=%d trace=%q payload=%s scheduled=%v",
			runStatus, attempt, traceID, runPayload, runScheduled)
	}
	run, err := store.GetRunByRunID(ctx, runID)
	if err != nil {
		t.Fatalf("GetRunByRunID() 返回错误: %v", err)
	}
	if run.Status != RunStatusPending || run.MaxRetries != 3 || run.Payload == nil {
		t.Fatalf("GetRunByRunID() 结果异常: %+v", run)
	}

	var nextTrigger time.Time
	if triggerErr := pool.QueryRow(ctx, `
SELECT next_trigger_at FROM job_definitions WHERE project_id = $1 AND job_key = $2
`, projectID, jobKey).Scan(&nextTrigger); triggerErr != nil {
		t.Fatalf("查询 next_trigger_at 失败: %v", triggerErr)
	}
	if !nextTrigger.After(time.Now().UTC()) {
		t.Fatalf("next_trigger_at 应推进到未来，实际 %v", nextTrigger)
	}

	count, err := store.PlanDueJobs(ctx, time.Now().UTC(), 10)
	if err != nil {
		t.Fatalf("顺序二次 PlanDueJobs 失败: %v", err)
	}
	if count != 0 {
		t.Fatalf("顺序二次 PlanDueJobs 新建数量 = %d, want 0", count)
	}

	if _, execErr := pool.Exec(ctx, `
UPDATE job_definitions
SET next_trigger_at = $3
WHERE project_id = $1 AND job_key = $2
`, projectID, jobKey, scheduledAt); execErr != nil {
		t.Fatalf("回退 next_trigger_at 失败: %v", execErr)
	}
	count, err = store.PlanDueJobs(ctx, time.Now().UTC(), 10)
	if err != nil {
		t.Fatalf("幂等冲突 PlanDueJobs 失败: %v", err)
	}
	if count != 0 {
		t.Fatalf("同一调度桶幂等冲突时新建数量 = %d, want 0", count)
	}
	if secondCountErr := pool.QueryRow(ctx, `SELECT COUNT(*) FROM job_runs WHERE project_id = $1`, projectID).Scan(&runCount); secondCountErr != nil {
		t.Fatalf("二次统计 job_runs 失败: %v", secondCountErr)
	}
	if runCount != 1 {
		t.Fatalf("幂等冲突后 job_runs 数量 = %d, want 1", runCount)
	}
}
