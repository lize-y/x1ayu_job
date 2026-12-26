package scheduler

import (
	"context"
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
