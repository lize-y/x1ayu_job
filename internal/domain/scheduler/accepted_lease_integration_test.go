package scheduler_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/lize-y/x1ayu_job/internal/domain/alert"
	"github.com/lize-y/x1ayu_job/internal/domain/scheduler"
)

// acceptedLeaseFixture 提供异步租约策略与心跳续租集成测试所需的公共准备逻辑。
type acceptedLeaseFixture struct {
	alertIntegrationFixture
}

func newAcceptedLeaseFixture(t *testing.T) acceptedLeaseFixture {
	t.Helper()
	return acceptedLeaseFixture{alertIntegrationFixture: newAlertIntegrationFixture(t, true, nil)}
}

// createAcceptedRun 创建一条任务定义并推进到 ACCEPTED 状态，返回抢占结果与回调令牌明文。
func (f acceptedLeaseFixture) createAcceptedRun(t *testing.T, jobKey string, maxRetries, acceptedLeaseTTLSec int, expirePolicy, token string) scheduler.ClaimedRun {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := f.store.CreateJobDefinition(ctx, scheduler.CreateJobDefinitionParams{
		ProjectID:            f.projectID,
		JobKey:               jobKey,
		Name:                 jobKey,
		TargetPath:           "/jobs/async",
		HTTPMethod:           scheduler.HTTPMethodPost,
		ScheduleType:         scheduler.ScheduleTypeManual,
		MaxRetries:           maxRetries,
		AllowAsync:           true,
		DispatchLeaseTTLSec:  10,
		AcceptedLeaseTTLSec:  acceptedLeaseTTLSec,
		AcceptedExpirePolicy: expirePolicy,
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
	var target *scheduler.ClaimedRun
	for i := range claimed {
		if claimed[i].ProjectID == f.projectID && claimed[i].JobKey == jobKey {
			target = &claimed[i]
			break
		}
	}
	if target == nil {
		t.Fatalf("未抢占到目标执行记录 %s/%s", f.projectID, jobKey)
	}
	if err := f.store.MarkAccepted(ctx, target.RunID, target.Attempt, 202,
		scheduler.HashCallbackToken(token), time.Duration(acceptedLeaseTTLSec)*time.Second); err != nil {
		t.Fatalf("推进 ACCEPTED 失败: %v", err)
	}
	return *target
}

func (f acceptedLeaseFixture) expireLease(t *testing.T, runID string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := f.pool.Exec(ctx, `UPDATE job_runs SET lease_until = NOW() - INTERVAL '1 second' WHERE run_id = $1`, runID); err != nil {
		t.Fatalf("模拟租约过期失败: %v", err)
	}
}

func TestAcceptedExpirePolicyDeadDirectlyDeadAndLateCallbackIdempotent(t *testing.T) {
	fixture := newAcceptedLeaseFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const token = "accepted-dead-token"
	// 默认策略为空应归一化为 DEAD；max_retries = 3 时仍不允许自动起新 attempt。
	run := fixture.createAcceptedRun(t, "accepted-policy-dead", 3, 60, "", token)
	runDetail, err := fixture.store.GetRunByRunID(ctx, run.RunID)
	if err != nil {
		t.Fatalf("查询 ACCEPTED 执行记录失败: %v", err)
	}
	if runDetail.Status != scheduler.RunStatusAccepted || runDetail.AcceptedAt == nil || runDetail.LeaseUntil == nil {
		t.Fatalf("ACCEPTED 状态字段异常: %+v", runDetail)
	}
	if runDetail.AcceptedExpirePolicy != scheduler.AcceptedExpirePolicyDead {
		t.Fatalf("默认策略 = %q，期望 DEAD", runDetail.AcceptedExpirePolicy)
	}
	if runDetail.AcceptedAt.Before(runDetail.UpdatedAt.Add(-5 * time.Second)) {
		t.Fatalf("accepted_at 未写入当前时间: accepted_at=%v updated_at=%v", runDetail.AcceptedAt, runDetail.UpdatedAt)
	}

	fixture.expireLease(t, run.RunID)
	if _, reclaimErr := fixture.store.ReclaimExpiredLeasesWithPolicy(ctx, 100,
		scheduler.BackoffPolicy{Base: time.Minute, Max: 5 * time.Minute, JitterRatio: 0}); reclaimErr != nil {
		t.Fatalf("ReclaimExpiredLeasesWithPolicy 失败: %v", reclaimErr)
	}

	after, err := fixture.store.GetRunByRunID(ctx, run.RunID)
	if err != nil {
		t.Fatalf("查询回收后执行记录失败: %v", err)
	}
	if after.Status != scheduler.RunStatusDead {
		t.Fatalf("DEAD 策略下 ACCEPTED 超时状态 = %q，期望 DEAD（不得自动重试）", after.Status)
	}
	if after.Attempt != run.Attempt {
		t.Fatalf("DEAD 策略下不应自动起新 attempt: attempt=%d, want %d", after.Attempt, run.Attempt)
	}
	if after.LeaseUntil != nil || after.FinishedAt == nil {
		t.Fatalf("DEAD 终态字段异常: %+v", after)
	}
	attempts, err := fixture.store.ListAttemptsByRunID(ctx, run.RunID)
	if err != nil || len(attempts) != 1 || attempts[0].Outcome != scheduler.AttemptOutcomeLeaseExpired {
		t.Fatalf("投递明细应记为 LEASE_EXPIRED: attempts=%+v err=%v", attempts, err)
	}

	eventType, traceID, jobKey, attempt := queryAlertJob(t, fixture.pool, run.RunID)
	if eventType != alert.EventTypeDead || traceID != run.TraceID || jobKey != "accepted-policy-dead" || attempt != run.Attempt {
		t.Fatalf("River 告警事件参数异常: event=%s trace=%s job=%s attempt=%d", eventType, traceID, jobKey, attempt)
	}

	// 晚到回调必须幂等返回 already_finalized，且不得改变 DEAD 终态。
	res, err := fixture.store.ApplyCallback(ctx, scheduler.CallbackParams{
		RunID:         run.RunID,
		ProjectID:     fixture.projectID,
		CallbackToken: token,
		Attempt:       run.Attempt,
		Status:        "SUCCEEDED",
		FinishedAt:    time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("晚到回调应幂等成功，实际错误: %v", err)
	}
	if res.Outcome != scheduler.CallbackResultAlreadyFinalized || res.RunStatus != scheduler.RunStatusDead {
		t.Fatalf("晚到回调结果 = %+v，期望 already_finalized / DEAD", res)
	}
	final, err := fixture.store.GetRunByRunID(ctx, run.RunID)
	if err != nil {
		t.Fatalf("查询最终执行记录失败: %v", err)
	}
	if final.Status != scheduler.RunStatusDead || final.FinishedAt == nil {
		t.Fatalf("晚到回调不应修改 DEAD 终态: %+v", final)
	}
}

func TestAcceptedExpirePolicyRetryAndDispatchingReclaim(t *testing.T) {
	fixture := newAcceptedLeaseFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// RETRY 策略下 ACCEPTED 过期且 attempt < max_retries 退回 RETRY_WAIT。
	retryRun := fixture.createAcceptedRun(t, "accepted-policy-retry", 3, 60, scheduler.AcceptedExpirePolicyRetry, "retry-policy-token")
	fixture.expireLease(t, retryRun.RunID)

	// RETRY 策略下已达最大尝试次数转入 DEAD。
	retryDeadRun := fixture.createAcceptedRun(t, "accepted-policy-retry-dead", 1, 60, scheduler.AcceptedExpirePolicyRetry, "retry-policy-dead-token")
	fixture.expireLease(t, retryDeadRun.RunID)

	// DISPATCHING 过期保持原有逻辑：attempt < max_retries 退回 RETRY_WAIT。
	dispRun := fixture.createClaimedRun(t, "dispatching-reclaim-retry", true, 3)
	if _, err := fixture.pool.Exec(ctx, `UPDATE job_runs SET lease_until = NOW() - INTERVAL '1 second' WHERE run_id = $1`, dispRun.RunID); err != nil {
		t.Fatalf("模拟 DISPATCHING 租约过期失败: %v", err)
	}

	before := time.Now().UTC()
	if _, reclaimErr := fixture.store.ReclaimExpiredLeasesWithPolicy(ctx, 100,
		scheduler.BackoffPolicy{Base: time.Minute, Max: 5 * time.Minute, JitterRatio: 0}); reclaimErr != nil {
		t.Fatalf("ReclaimExpiredLeasesWithPolicy 失败: %v", reclaimErr)
	}

	for _, tc := range []struct {
		name      string
		runID     string
		wantState string
	}{
		{name: "ACCEPTED RETRY 未超限", runID: retryRun.RunID, wantState: scheduler.RunStatusRetryWait},
		{name: "ACCEPTED RETRY 超限", runID: retryDeadRun.RunID, wantState: scheduler.RunStatusDead},
		{name: "DISPATCHING 未超限", runID: dispRun.RunID, wantState: scheduler.RunStatusRetryWait},
	} {
		after, err := fixture.store.GetRunByRunID(ctx, tc.runID)
		if err != nil {
			t.Fatalf("%s 查询执行记录失败: %v", tc.name, err)
		}
		if after.Status != tc.wantState || after.LeaseUntil != nil {
			t.Fatalf("%s 回收后状态异常: %+v", tc.name, after)
		}
		if tc.wantState == scheduler.RunStatusRetryWait {
			if after.FinishedAt != nil || after.NextRunAt.Before(before.Add(30*time.Second)) {
				t.Fatalf("%s RETRY_WAIT 字段异常: %+v", tc.name, after)
			}
		} else if after.FinishedAt == nil {
			t.Fatalf("%s DEAD 未写入 finished_at: %+v", tc.name, after)
		}
		attempts, listErr := fixture.store.ListAttemptsByRunID(ctx, tc.runID)
		if listErr != nil || len(attempts) != 1 || attempts[0].Outcome != scheduler.AttemptOutcomeLeaseExpired {
			t.Fatalf("%s 投递明细未记为 LEASE_EXPIRED: attempts=%+v err=%v", tc.name, attempts, listErr)
		}
	}

	if eventType, _, _, _ := queryAlertJob(t, fixture.pool, retryRun.RunID); eventType != alert.EventTypeLeaseExpired {
		t.Fatalf("RETRY 策略退回 RETRY_WAIT 的事件类型 = %q，期望 LEASE_EXPIRED", eventType)
	}
	if eventType, _, _, _ := queryAlertJob(t, fixture.pool, retryDeadRun.RunID); eventType != alert.EventTypeDead {
		t.Fatalf("RETRY 策略超限进入 DEAD 的事件类型 = %q，期望 DEAD", eventType)
	}
	if eventType, _, _, _ := queryAlertJob(t, fixture.pool, dispRun.RunID); eventType != alert.EventTypeLeaseExpired {
		t.Fatalf("DISPATCHING 过期退回 RETRY_WAIT 的事件类型 = %q，期望 LEASE_EXPIRED", eventType)
	}
}

func TestRunSnapshotsAcceptedExpirePolicyFromDefinition(t *testing.T) {
	fixture := newAcceptedLeaseFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const jobKey = "snapshot-policy-job"
	if _, err := fixture.store.CreateJobDefinition(ctx, scheduler.CreateJobDefinitionParams{
		ProjectID:            fixture.projectID,
		JobKey:               jobKey,
		Name:                 jobKey,
		TargetPath:           "/jobs/async",
		HTTPMethod:           scheduler.HTTPMethodPost,
		ScheduleType:         scheduler.ScheduleTypeManual,
		MaxRetries:           3,
		AllowAsync:           true,
		DispatchLeaseTTLSec:  10,
		AcceptedLeaseTTLSec:  60,
		AcceptedExpirePolicy: scheduler.AcceptedExpirePolicyRetry,
	}); err != nil {
		t.Fatalf("创建任务定义失败: %v", err)
	}
	run, err := fixture.store.CreateManualRun(ctx, scheduler.CreateManualRunParams{
		ProjectID:      fixture.projectID,
		JobKey:         jobKey,
		IdempotencyKey: fmt.Sprintf("%s:%s:%d", fixture.projectID, jobKey, time.Now().UnixNano()),
		ScheduledAt:    time.Now().UTC().Add(-time.Second),
	})
	if err != nil {
		t.Fatalf("创建手动执行记录失败: %v", err)
	}
	if run.AcceptedExpirePolicy != scheduler.AcceptedExpirePolicyRetry {
		t.Fatalf("执行记录策略快照 = %q，期望 RETRY", run.AcceptedExpirePolicy)
	}

	// 修改任务定义策略后，在途实例快照保持不变；新建实例才使用最新策略。
	if _, updateErr := fixture.store.UpdateJobDefinition(ctx, scheduler.UpdateJobDefinitionParams{
		ProjectID:            fixture.projectID,
		JobKey:               jobKey,
		AcceptedExpirePolicy: scheduler.AcceptedExpirePolicyDead,
	}); updateErr != nil {
		t.Fatalf("更新任务定义失败: %v", updateErr)
	}
	inFlight, err := fixture.store.GetRunByRunID(ctx, run.RunID)
	if err != nil {
		t.Fatalf("查询在途执行记录失败: %v", err)
	}
	if inFlight.AcceptedExpirePolicy != scheduler.AcceptedExpirePolicyRetry {
		t.Fatalf("修改定义后不应影响在途实例快照: %q", inFlight.AcceptedExpirePolicy)
	}
	newRun, err := fixture.store.CreateManualRun(ctx, scheduler.CreateManualRunParams{
		ProjectID:      fixture.projectID,
		JobKey:         jobKey,
		IdempotencyKey: fmt.Sprintf("%s:%s:new:%d", fixture.projectID, jobKey, time.Now().UnixNano()),
		ScheduledAt:    time.Now().UTC().Add(-time.Second),
	})
	if err != nil {
		t.Fatalf("创建新执行记录失败: %v", err)
	}
	if newRun.AcceptedExpirePolicy != scheduler.AcceptedExpirePolicyDead {
		t.Fatalf("新建实例策略 = %q，期望 DEAD", newRun.AcceptedExpirePolicy)
	}

	// 非法策略值必须拒绝。
	if _, invalidUpdateErr := fixture.store.UpdateJobDefinition(ctx, scheduler.UpdateJobDefinitionParams{
		ProjectID:            fixture.projectID,
		JobKey:               jobKey,
		AcceptedExpirePolicy: "NEVER",
	}); invalidUpdateErr == nil {
		t.Fatal("非法 accepted_expire_policy 应返回错误")
	}
	if _, invalidCreateErr := fixture.store.CreateJobDefinition(ctx, scheduler.CreateJobDefinitionParams{
		ProjectID:            fixture.projectID,
		JobKey:               "invalid-policy-job",
		Name:                 "invalid",
		TargetPath:           "/jobs/async",
		ScheduleType:         scheduler.ScheduleTypeManual,
		AcceptedExpirePolicy: "NEVER",
	}); invalidCreateErr == nil {
		t.Fatal("创建任务定义时非法 accepted_expire_policy 应返回错误")
	}

	// 死信重放应透传策略：沿用当前任务定义策略。
	deadRun := fixture.createAcceptedRun(t, "replay-policy-job", 1, 60, "", "replay-policy-token")
	fixture.expireLease(t, deadRun.RunID)
	if _, reclaimErr := fixture.store.ReclaimExpiredLeasesWithPolicy(ctx, 100,
		scheduler.BackoffPolicy{Base: time.Minute, Max: 5 * time.Minute, JitterRatio: 0}); reclaimErr != nil {
		t.Fatalf("回收租约失败: %v", reclaimErr)
	}
	replayed, err := fixture.store.ReplayDeadRun(ctx, deadRun.RunID)
	if err != nil {
		t.Fatalf("重放 DEAD 记录失败: %v", err)
	}
	if replayed.AcceptedExpirePolicy != scheduler.AcceptedExpirePolicyDead {
		t.Fatalf("重放执行记录策略 = %q，期望 DEAD", replayed.AcceptedExpirePolicy)
	}
}

func TestExtendAcceptedLeaseLifecycle(t *testing.T) {
	fixture := newAcceptedLeaseFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		token  = "heartbeat-token-secret"
		jobKey = "heartbeat-job"
	)
	run := fixture.createAcceptedRun(t, jobKey, 3, 60, scheduler.AcceptedExpirePolicyDead, token)

	// 正常续租：extend_seconds = 30 应延长租约并返回最新 lease_until。
	extended, err := fixture.store.ExtendAcceptedLease(ctx, scheduler.ExtendLeaseParams{
		RunID:           run.RunID,
		ProjectID:       fixture.projectID,
		CallbackToken:   token,
		Attempt:         run.Attempt,
		ExtendSeconds:   30,
		ProgressMessage: "processed 50%",
	})
	if err != nil {
		t.Fatalf("ExtendAcceptedLease 正常续租失败: %v", err)
	}
	if extended.Outcome != scheduler.LeaseExtendResultExtended || extended.LeaseUntil == nil {
		t.Fatalf("续租结果异常: %+v", extended)
	}
	afterExtend, err := fixture.store.GetRunByRunID(ctx, run.RunID)
	if err != nil {
		t.Fatalf("查询续租后执行记录失败: %v", err)
	}
	if afterExtend.LeaseUntil == nil || !afterExtend.LeaseUntil.Equal(*extended.LeaseUntil) {
		t.Fatalf("续租后 lease_until 不一致: run=%v result=%v", afterExtend.LeaseUntil, extended.LeaseUntil)
	}
	if afterExtend.LeaseUntil.Before(time.Now().Add(20 * time.Second)) {
		t.Fatalf("续租后 lease_until 未按 30 秒延长: %v", afterExtend.LeaseUntil)
	}
	if afterExtend.LastError != "processed 50%" {
		t.Fatalf("progress_message 未写入: %q", afterExtend.LastError)
	}

	// extend_seconds 超过任务受理租约时长时钳制到 accepted_lease_ttl_sec。
	clamped, err := fixture.store.ExtendAcceptedLease(ctx, scheduler.ExtendLeaseParams{
		RunID:         run.RunID,
		ProjectID:     fixture.projectID,
		CallbackToken: token,
		Attempt:       run.Attempt,
		ExtendSeconds: 3600,
	})
	if err != nil {
		t.Fatalf("超长续租步长应被钳制而非报错: %v", err)
	}
	if clamped.LeaseUntil == nil {
		t.Fatalf("钳制续租缺少 lease_until: %+v", clamped)
	}
	if clamped.LeaseUntil.After(time.Now().Add(70 * time.Second)) {
		t.Fatalf("续租步长未钳制到 60 秒: %v", clamped.LeaseUntil)
	}

	// extend_seconds <= 0 使用任务 accepted_lease_ttl_sec。
	defaulted, err := fixture.store.ExtendAcceptedLease(ctx, scheduler.ExtendLeaseParams{
		RunID:         run.RunID,
		ProjectID:     fixture.projectID,
		CallbackToken: token,
		Attempt:       run.Attempt,
	})
	if err != nil || defaulted.LeaseUntil == nil {
		t.Fatalf("缺省续租步长失败: res=%+v err=%v", defaulted, err)
	}

	// 错误 Token 拒绝。
	if _, wrongTokenErr := fixture.store.ExtendAcceptedLease(ctx, scheduler.ExtendLeaseParams{
		RunID:         run.RunID,
		ProjectID:     fixture.projectID,
		CallbackToken: "wrong-token",
		Attempt:       run.Attempt,
	}); !errors.Is(wrongTokenErr, scheduler.ErrUnauthorized) {
		t.Fatalf("错误 Token 应返回 ErrUnauthorized，实际 %v", wrongTokenErr)
	}
	// 项目归属不匹配拒绝。
	if _, wrongProjectErr := fixture.store.ExtendAcceptedLease(ctx, scheduler.ExtendLeaseParams{
		RunID:         run.RunID,
		ProjectID:     "wrong-project",
		CallbackToken: token,
		Attempt:       run.Attempt,
	}); !errors.Is(wrongProjectErr, scheduler.ErrForbidden) {
		t.Fatalf("项目归属不匹配应返回 ErrForbidden，实际 %v", wrongProjectErr)
	}
	// 不存在的记录返回 ErrNotFound。
	if _, missingErr := fixture.store.ExtendAcceptedLease(ctx, scheduler.ExtendLeaseParams{
		RunID:         "missing-run",
		ProjectID:     fixture.projectID,
		CallbackToken: token,
		Attempt:       1,
	}); !errors.Is(missingErr, scheduler.ErrNotFound) {
		t.Fatalf("不存在记录应返回 ErrNotFound，实际 %v", missingErr)
	}

	// 旧 attempt 心跳幂等忽略，且不得修改当前租约。
	stale, err := fixture.store.ExtendAcceptedLease(ctx, scheduler.ExtendLeaseParams{
		RunID:         run.RunID,
		ProjectID:     fixture.projectID,
		CallbackToken: token,
		Attempt:       run.Attempt - 1,
		ExtendSeconds: 10,
	})
	if run.Attempt > 1 {
		if err != nil || stale.Outcome != scheduler.LeaseExtendResultIgnoredStale {
			t.Fatalf("旧 attempt 心跳应幂等忽略: res=%+v err=%v", stale, err)
		}
	}

	// 超过总存活时长上限拒绝续命：把 accepted_at 回拨到超过 max(ttl*6, 3600) 秒之前。
	if _, backdateErr := fixture.pool.Exec(ctx,
		`UPDATE job_runs SET accepted_at = NOW() - INTERVAL '4000 seconds' WHERE run_id = $1`, run.RunID); backdateErr != nil {
		t.Fatalf("回拨 accepted_at 失败: %v", backdateErr)
	}
	if _, maxLifeErr := fixture.store.ExtendAcceptedLease(ctx, scheduler.ExtendLeaseParams{
		RunID:         run.RunID,
		ProjectID:     fixture.projectID,
		CallbackToken: token,
		Attempt:       run.Attempt,
		ExtendSeconds: 60,
	}); !errors.Is(maxLifeErr, scheduler.ErrStateConflict) {
		t.Fatalf("超过总存活时长上限应返回 ErrStateConflict，实际 %v", maxLifeErr)
	}

	// 已终态的心跳幂等返回 ignored_stale，严禁回退状态。
	if _, finalizeErr := fixture.pool.Exec(ctx,
		`UPDATE job_runs SET accepted_at = NOW(), status = 'SUCCEEDED', finished_at = NOW() WHERE run_id = $1`, run.RunID); finalizeErr != nil {
		t.Fatalf("模拟终态失败: %v", finalizeErr)
	}
	finalized, err := fixture.store.ExtendAcceptedLease(ctx, scheduler.ExtendLeaseParams{
		RunID:         run.RunID,
		ProjectID:     fixture.projectID,
		CallbackToken: token,
		Attempt:       run.Attempt,
		ExtendSeconds: 30,
	})
	if err != nil || finalized.Outcome != scheduler.LeaseExtendResultIgnoredStale {
		t.Fatalf("终态心跳应幂等忽略: res=%+v err=%v", finalized, err)
	}
	stillSucceeded, err := fixture.store.GetRunByRunID(ctx, run.RunID)
	if err != nil || stillSucceeded.Status != scheduler.RunStatusSucceeded {
		t.Fatalf("终态心跳不应回退状态: run=%+v err=%v", stillSucceeded, err)
	}
}
