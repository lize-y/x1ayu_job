package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/lize-y/x1ayu_job/internal/platform/observability"
	"github.com/lize-y/x1ayu_job/pkg/contract"
)

// ListJobRuns 按筛选条件倒序查询执行记录，limit 默认 50、上限 200。
func (s *Store) ListJobRuns(ctx context.Context, filter JobRunFilter) ([]JobRun, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("scheduler: 存储未初始化")
	}
	limit := filter.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	rows, err := s.pool.Query(ctx, `
SELECT id, run_id, parent_run_id, project_id, job_key, idempotency_key,
  status, attempt, max_retries, scheduled_at, next_run_at, lease_until,
  callback_token_hash, payload, trace_id, is_replay, last_http_status, last_error,
  finished_at, accepted_expire_policy, accepted_at, created_at, updated_at
FROM job_runs
WHERE ($1::text = '' OR project_id = $1::text)
  AND ($2::text = '' OR job_key = $2::text)
  AND ($3::text = '' OR status = $3::text)
ORDER BY id DESC
LIMIT $4
`, strings.TrimSpace(filter.ProjectID), strings.TrimSpace(filter.JobKey), strings.TrimSpace(filter.Status), limit)
	if err != nil {
		return nil, fmt.Errorf("scheduler: 查询执行记录列表失败: %w", err)
	}
	defer rows.Close()

	runs := make([]JobRun, 0)
	for rows.Next() {
		run, scanErr := scanJobRun(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scheduler: 扫描执行记录失败: %w", scanErr)
		}
		runs = append(runs, run)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("scheduler: 遍历执行记录失败: %w", err)
	}
	return runs, nil
}

// GetJobRunByRunID 按 run_id 查询单条执行记录。
func (s *Store) GetJobRunByRunID(ctx context.Context, runID string) (JobRun, error) {
	return s.GetRunByRunID(ctx, runID)
}

// ListAttemptsByRunID 按 attempt 升序返回指定执行记录的全部投递明细。
func (s *Store) ListAttemptsByRunID(ctx context.Context, runID string) ([]AttemptRecord, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("scheduler: 存储未初始化")
	}
	if strings.TrimSpace(runID) == "" {
		return nil, errors.New("scheduler: 查询投递明细缺少 run_id")
	}
	rows, err := s.pool.Query(ctx, `
SELECT run_id, attempt, outcome, http_status, duration_ms, response_summary,
  error_message, dispatched_at, callback_at
FROM job_attempts
WHERE run_id = $1
ORDER BY attempt ASC
`, runID)
	if err != nil {
		return nil, fmt.Errorf("scheduler: 查询投递明细失败: %w", err)
	}
	defer rows.Close()

	attempts := make([]AttemptRecord, 0)
	for rows.Next() {
		var rec AttemptRecord
		if scanErr := rows.Scan(
			&rec.RunID,
			&rec.Attempt,
			&rec.Outcome,
			&rec.HTTPStatus,
			&rec.DurationMS,
			&rec.ResponseSummary,
			&rec.ErrorMessage,
			&rec.DispatchedAt,
			&rec.CallbackAt,
		); scanErr != nil {
			return nil, fmt.Errorf("scheduler: 扫描投递明细失败: %w", scanErr)
		}
		attempts = append(attempts, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("scheduler: 遍历投递明细失败: %w", err)
	}
	return attempts, nil
}

// ClaimDueRuns 原子抢占一批到期的 PENDING 或 RETRY_WAIT 执行记录并推进到 DISPATCHING。
//
// 使用 WITH ... FOR UPDATE SKIP LOCKED 子查询与 UPDATE ... RETURNING，确保多实例并发抢占零重复。
func (s *Store) ClaimDueRuns(ctx context.Context, limit int, defaultDispatchLease time.Duration) ([]ClaimedRun, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("scheduler: 存储未初始化")
	}
	if limit <= 0 {
		return []ClaimedRun{}, nil
	}
	if defaultDispatchLease <= 0 {
		defaultDispatchLease = DefaultDispatchLeaseTTL
	}
	leaseSeconds := int((defaultDispatchLease + time.Second - 1) / time.Second)
	if leaseSeconds < 1 {
		leaseSeconds = 1
	}

	rows, err := s.pool.Query(ctx, `
WITH candidate AS (
  SELECT r.id,
         COALESCE((
           SELECT d.dispatch_lease_ttl_sec
           FROM job_definitions d
           WHERE d.project_id = r.project_id AND d.job_key = r.job_key
         ), $2) AS dispatch_lease_ttl_sec
  FROM job_runs r
  WHERE r.status IN ('PENDING', 'RETRY_WAIT')
    AND r.next_run_at <= NOW()
  ORDER BY r.next_run_at ASC, r.id ASC
  LIMIT $1
  FOR UPDATE SKIP LOCKED
)
UPDATE job_runs AS jr
SET status = 'DISPATCHING',
    attempt = jr.attempt + 1,
    lease_until = NOW() + make_interval(secs => c.dispatch_lease_ttl_sec),
    updated_at = NOW()
FROM candidate AS c
WHERE jr.id = c.id
RETURNING jr.id, jr.run_id, jr.parent_run_id, jr.project_id, jr.job_key,
  jr.idempotency_key, jr.status, jr.attempt, jr.max_retries, jr.scheduled_at,
  jr.next_run_at, jr.lease_until, jr.callback_token_hash, jr.payload, jr.trace_id,
  jr.is_replay, jr.last_http_status, jr.last_error, jr.finished_at,
  jr.accepted_expire_policy, jr.accepted_at, jr.created_at,
  jr.updated_at, c.dispatch_lease_ttl_sec
`, limit, leaseSeconds)
	if err != nil {
		return nil, fmt.Errorf("scheduler: 抢占到期执行记录失败: %w", err)
	}
	defer rows.Close()

	claimed := make([]ClaimedRun, 0)
	for rows.Next() {
		run, scanErr := scanClaimedRun(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scheduler: 扫描抢占执行记录失败: %w", scanErr)
		}
		claimed = append(claimed, run)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("scheduler: 遍历抢占执行记录失败: %w", err)
	}
	return claimed, nil
}

// RecordAttempt 写入或更新一次投递尝试的留痕记录。
func (s *Store) RecordAttempt(ctx context.Context, rec AttemptRecord) error {
	if s == nil || s.pool == nil {
		return errors.New("scheduler: 存储未初始化")
	}
	if strings.TrimSpace(rec.RunID) == "" || rec.Attempt <= 0 {
		return errors.New("scheduler: 投递留痕缺少 run_id 或 attempt")
	}
	if rec.DurationMS < 0 {
		return errors.New("scheduler: 投递耗时不能为负数")
	}
	dispatchedAt := rec.DispatchedAt
	if dispatchedAt.IsZero() {
		dispatchedAt = s.currentTime()
	} else {
		dispatchedAt = dispatchedAt.UTC()
	}
	outcome := strings.TrimSpace(rec.Outcome)
	if outcome == "" {
		outcome = AttemptOutcomeSent
	}
	summary := truncateUTF8(rec.ResponseSummary, MaxResponseSummaryBytes)
	errorMessage := truncateUTF8(rec.ErrorMessage, MaxErrorBytes)

	_, err := s.pool.Exec(ctx, `
INSERT INTO job_attempts (
  run_id, attempt, outcome, http_status, duration_ms, response_summary, error_message,
  dispatched_at, callback_at
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
ON CONFLICT (run_id, attempt) DO UPDATE SET
  outcome = EXCLUDED.outcome,
  http_status = EXCLUDED.http_status,
  duration_ms = EXCLUDED.duration_ms,
  response_summary = EXCLUDED.response_summary,
  error_message = EXCLUDED.error_message,
  dispatched_at = EXCLUDED.dispatched_at,
  callback_at = EXCLUDED.callback_at
`, rec.RunID, rec.Attempt, outcome, rec.HTTPStatus, rec.DurationMS, summary, errorMessage,
		dispatchedAt, timePtrArg(rec.CallbackAt))
	if err != nil {
		return fmt.Errorf("scheduler: 写入投递留痕失败: %w", err)
	}
	return nil
}

// CompleteSyncSuccess 将 DISPATCHING 记录推进为 SUCCEEDED 终态。
func (s *Store) CompleteSyncSuccess(ctx context.Context, runID string, attempt, httpStatus int, finishedAt time.Time) error {
	if s == nil || s.pool == nil {
		return errors.New("scheduler: 存储未初始化")
	}
	if finishedAt.IsZero() {
		finishedAt = s.currentTime()
	} else {
		finishedAt = finishedAt.UTC()
	}
	tag, err := s.pool.Exec(ctx, `
UPDATE job_runs
SET status = 'SUCCEEDED',
    last_http_status = $3,
    last_error = '',
    lease_until = NULL,
    finished_at = $4,
    updated_at = NOW()
WHERE run_id = $1
  AND attempt = $2
  AND status = 'DISPATCHING'
`, runID, attempt, httpStatus, finishedAt)
	return ensureStateUpdated(tag, err, "推进同步成功状态")
}

// MarkAccepted 将异步受理的 DISPATCHING 记录推进为 ACCEPTED，并写入回调令牌哈希与受理租约。
//
// 受理租约到期时间与 accepted_at 统一在 PostgreSQL 侧以 NOW() 计算，避免多节点时钟偏移；
// accepted_at 用于心跳续租的总存活时长上限控制。
func (s *Store) MarkAccepted(ctx context.Context, runID string, attempt, httpStatus int, callbackTokenHash string, leaseTTL time.Duration) error {
	if s == nil || s.pool == nil {
		return errors.New("scheduler: 存储未初始化")
	}
	if leaseTTL <= 0 {
		return errors.New("scheduler: ACCEPTED 租约时长必须大于 0")
	}
	tag, err := s.pool.Exec(ctx, `
UPDATE job_runs
SET status = 'ACCEPTED',
    last_http_status = $3,
    last_error = '',
    callback_token_hash = $4,
    accepted_at = NOW(),
    lease_until = NOW() + make_interval(secs => $5),
    finished_at = NULL,
    updated_at = NOW()
WHERE run_id = $1
  AND attempt = $2
  AND status = 'DISPATCHING'
`, runID, attempt, httpStatus, callbackTokenHash, leaseTTL.Seconds())
	return ensureStateUpdated(tag, err, "推进异步受理状态")
}

// ScheduleRetry 将 DISPATCHING 记录按退避时长转入 RETRY_WAIT，等待下一次抢占。
//
// 下次运行时间统一在 PostgreSQL 侧以 NOW() + make_interval(secs => $5) 计算，避免多节点时钟偏移。
func (s *Store) ScheduleRetry(ctx context.Context, runID string, attempt, httpStatus int, lastError string, retryDelay time.Duration) error {
	if s == nil || s.pool == nil {
		return errors.New("scheduler: 存储未初始化")
	}
	if retryDelay < 0 {
		retryDelay = 0
	}
	errorMessage := truncateUTF8(lastError, MaxErrorBytes)
	tag, err := s.pool.Exec(ctx, `
UPDATE job_runs
SET status = 'RETRY_WAIT',
    last_http_status = NULLIF($3, 0),
    last_error = $4,
    next_run_at = NOW() + make_interval(secs => $5),
    lease_until = NULL,
    updated_at = NOW()
WHERE run_id = $1
  AND attempt = $2
  AND status = 'DISPATCHING'
`, runID, attempt, httpStatus, errorMessage, retryDelay.Seconds())
	return ensureStateUpdated(tag, err, "推进重试状态")
}

// MarkDead 将 DISPATCHING 记录推进为 DEAD 终态并释放租约。
// 状态更新与 DEAD 告警入队在同一事务内完成，入队失败时整体回滚。
func (s *Store) MarkDead(ctx context.Context, runID string, attempt, httpStatus int, lastError string, finishedAt time.Time) error {
	if s == nil || s.pool == nil {
		return errors.New("scheduler: 存储未初始化")
	}
	if finishedAt.IsZero() {
		finishedAt = s.currentTime()
	} else {
		finishedAt = finishedAt.UTC()
	}
	errorMessage := truncateUTF8(lastError, MaxErrorBytes)
	return s.withTx(ctx, func(tx pgx.Tx) error {
		var (
			projectID string
			jobKey    string
			traceID   string
		)
		err := tx.QueryRow(ctx, `
UPDATE job_runs
SET status = 'DEAD',
    last_http_status = NULLIF($3, 0),
    last_error = $4,
    lease_until = NULL,
    finished_at = $5,
    updated_at = NOW()
WHERE run_id = $1
  AND attempt = $2
  AND status = 'DISPATCHING'
RETURNING project_id, job_key, trace_id
`, runID, attempt, httpStatus, errorMessage, finishedAt).Scan(&projectID, &jobKey, &traceID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("scheduler: %s失败: %w", "推进死信状态", ErrStateConflict)
			}
			return fmt.Errorf("scheduler: 推进死信状态失败: %w", err)
		}
		return s.enqueueAlertTx(ctx, tx, AlertEvent{
			TraceID:      traceID,
			EventType:    AlertEventDead,
			ProjectID:    projectID,
			JobKey:       jobKey,
			RunID:        runID,
			Attempt:      attempt,
			ErrorMessage: errorMessage,
			OccurredAt:   finishedAt,
		})
	})
}

// ApplyCallback 校验回调归属与令牌并按结果推进 ACCEPTED 状态机。
//
// 更新 SQL 强制同时匹配 run_id、project_id、attempt 与 status = 'ACCEPTED'，保证旧 attempt
// 迟到回调与重复回调不会覆盖当前状态；事务内同步更新 job_attempts 留痕。
func (s *Store) ApplyCallback(ctx context.Context, p CallbackParams) (CallbackResult, error) {
	if s == nil || s.pool == nil {
		return CallbackResult{}, errors.New("scheduler: 存储未初始化")
	}
	p.RunID = strings.TrimSpace(p.RunID)
	p.ProjectID = strings.TrimSpace(p.ProjectID)
	if p.RunID == "" || p.ProjectID == "" || p.Attempt <= 0 {
		return CallbackResult{}, errors.New("scheduler: 回调缺少合法的 run_id、project_id 或 attempt")
	}
	if p.Status != contract.CallbackStatusSucceeded && p.Status != contract.CallbackStatusFailed {
		return CallbackResult{}, errors.New("scheduler: 回调 status 仅允许 SUCCEEDED 或 FAILED")
	}
	finishedAt := p.FinishedAt
	if finishedAt.IsZero() {
		finishedAt = s.currentTime()
	} else {
		finishedAt = finishedAt.UTC()
	}

	var result CallbackResult
	err := s.withTx(ctx, func(tx pgx.Tx) error {
		run, err := scanJobRun(tx.QueryRow(ctx, `
SELECT id, run_id, parent_run_id, project_id, job_key, idempotency_key,
  status, attempt, max_retries, scheduled_at, next_run_at, lease_until,
  callback_token_hash, payload, trace_id, is_replay, last_http_status, last_error,
  finished_at, accepted_expire_policy, accepted_at, created_at, updated_at
FROM job_runs
WHERE run_id = $1
FOR UPDATE
`, p.RunID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("scheduler: 回调执行记录不存在: %w", ErrNotFound)
			}
			return fmt.Errorf("scheduler: 查询回调执行记录失败: %w", err)
		}
		if run.ProjectID != p.ProjectID {
			return fmt.Errorf("scheduler: 回调项目归属与执行记录不一致: %w", ErrForbidden)
		}
		if !VerifyCallbackToken(p.CallbackToken, run.CallbackTokenHash) {
			return fmt.Errorf("scheduler: 回调令牌校验失败: %w", ErrUnauthorized)
		}

		result = CallbackResult{
			RunID:          run.RunID,
			ProjectID:      run.ProjectID,
			JobKey:         run.JobKey,
			TraceID:        run.TraceID,
			Attempt:        p.Attempt,
			CurrentAttempt: run.Attempt,
			RunStatus:      run.Status,
		}

		if p.Attempt < run.Attempt {
			result.Outcome = CallbackResultIgnoredStale
			return nil
		}
		if p.Attempt > run.Attempt {
			return fmt.Errorf("scheduler: 回调 attempt 超前于当前执行记录: %w", ErrStateConflict)
		}
		switch run.Status {
		case RunStatusSucceeded, RunStatusDead, RunStatusCanceled:
			result.Outcome = CallbackResultAlreadyFinalized
			return nil
		case RunStatusAccepted:
		default:
			result.Outcome = CallbackResultIgnoredStale
			return nil
		}

		summary := callbackText(p.Message, p.Code)
		errorMessage := ""
		attemptOutcome := AttemptOutcomeSucceeded
		newStatus := RunStatusSucceeded
		var finishedAtArg *time.Time
		var retryDelaySec *float64

		if p.Status == contract.CallbackStatusFailed {
			errorMessage = callbackText(p.Message, p.Code)
			retryable := true
			if p.Retryable != nil {
				retryable = *p.Retryable
			}
			if retryable && run.Attempt < run.MaxRetries {
				delay := p.Backoff.Delay(run.Attempt)
				if delay < 0 {
					delay = 0
				}
				sec := delay.Seconds()
				newStatus = RunStatusRetryWait
				attemptOutcome = AttemptOutcomeRetryableErr
				retryDelaySec = &sec
			} else {
				finished := finishedAt
				newStatus = RunStatusDead
				attemptOutcome = AttemptOutcomePermanentErr
				finishedAtArg = &finished
			}
		} else {
			finished := finishedAt
			finishedAtArg = &finished
		}

		var updatedRunID string
		updateErr := tx.QueryRow(ctx, `
UPDATE job_runs
SET status = $4,
    last_error = $5,
    next_run_at = CASE WHEN $6::double precision IS NOT NULL THEN NOW() + make_interval(secs => $6) ELSE next_run_at END,
    lease_until = NULL,
    finished_at = $7,
    updated_at = NOW()
WHERE run_id = $1
  AND project_id = $2
  AND attempt = $3
  AND status = 'ACCEPTED'
RETURNING run_id
`, run.RunID, p.ProjectID, p.Attempt, newStatus,
			truncateUTF8(errorMessage, MaxErrorBytes), retryDelaySec, timePtrArg(finishedAtArg),
		).Scan(&updatedRunID)
		if updateErr != nil {
			if errors.Is(updateErr, pgx.ErrNoRows) {
				return fmt.Errorf("scheduler: 回调推进状态未匹配 ACCEPTED 记录: %w", ErrStateConflict)
			}
			return fmt.Errorf("scheduler: 回调推进状态失败: %w", updateErr)
		}

		if _, attemptErr := tx.Exec(ctx, `
INSERT INTO job_attempts (
  run_id, attempt, outcome, http_status, duration_ms, response_summary, error_message,
  dispatched_at, callback_at
)
VALUES ($1, $2, $3, 0, 0, $4, $5, $6, $6)
ON CONFLICT (run_id, attempt) DO UPDATE SET
  outcome = EXCLUDED.outcome,
  callback_at = EXCLUDED.callback_at,
  response_summary = EXCLUDED.response_summary,
  error_message = EXCLUDED.error_message
`, run.RunID, p.Attempt, attemptOutcome,
			truncateUTF8(summary, MaxResponseSummaryBytes),
			truncateUTF8(errorMessage, MaxErrorBytes),
			finishedAt,
		); attemptErr != nil {
			return fmt.Errorf("scheduler: 更新回调投递留痕失败: %w", attemptErr)
		}

		result.RunStatus = newStatus
		switch newStatus {
		case RunStatusRetryWait:
			result.Outcome = CallbackResultRetryScheduled
		case RunStatusDead:
			result.Outcome = CallbackResultDead
			if enqueueErr := s.enqueueAlertTx(ctx, tx, AlertEvent{
				TraceID:      run.TraceID,
				EventType:    AlertEventDead,
				ProjectID:    run.ProjectID,
				JobKey:       run.JobKey,
				RunID:        run.RunID,
				Attempt:      p.Attempt,
				ErrorMessage: errorMessage,
				OccurredAt:   finishedAt,
			}); enqueueErr != nil {
				return enqueueErr
			}
		default:
			result.Outcome = CallbackResultSucceeded
		}
		return nil
	})
	if err != nil {
		return result, err
	}
	return result, nil
}

func callbackText(primary, fallback string) string {
	if strings.TrimSpace(primary) != "" {
		return strings.TrimSpace(primary)
	}
	return strings.TrimSpace(fallback)
}

// AcceptedLeaseMaxLifetime 返回 ACCEPTED 心跳续租的最大总存活时长：max(accepted_lease_ttl_sec * 6, 3600) 秒。
func AcceptedLeaseMaxLifetime(acceptedLeaseTTLSec int) time.Duration {
	if acceptedLeaseTTLSec <= 0 {
		acceptedLeaseTTLSec = int(DefaultAcceptedLeaseTTL / time.Second)
	}
	maxLifetime := time.Duration(acceptedLeaseTTLSec*AcceptedLeaseMaxLifetimeTTLFactor) * time.Second
	if maxLifetime < AcceptedLeaseMaxLifetimeFloor {
		maxLifetime = AcceptedLeaseMaxLifetimeFloor
	}
	return maxLifetime
}

// clampExtendSeconds 将心跳续租步长钳制在 [1, accepted_lease_ttl_sec]，未指定时使用任务定义的受理租约时长。
func clampExtendSeconds(requested, acceptedLeaseTTLSec int) int {
	maxSeconds := acceptedLeaseTTLSec
	if maxSeconds <= 0 {
		maxSeconds = int(DefaultAcceptedLeaseTTL / time.Second)
	}
	if requested <= 0 {
		return maxSeconds
	}
	if requested > maxSeconds {
		return maxSeconds
	}
	return requested
}

// ExtendAcceptedLease 校验回调归属与令牌并延长 ACCEPTED 阶段的心跳租约。
//
// 校验与防乱序规则与 ApplyCallback 一致：强制匹配 run_id、project_id、attempt 与 status = 'ACCEPTED'。
// 若执行记录已处于终态或心跳来自过期 attempt，幂等返回 ignored_stale 且绝不回退状态；
// 基于 accepted_at 检查最大总存活时长上限，超限返回 ErrStateConflict，避免僵尸任务无限续命。
func (s *Store) ExtendAcceptedLease(ctx context.Context, p ExtendLeaseParams) (ExtendLeaseResult, error) {
	if s == nil || s.pool == nil {
		return ExtendLeaseResult{}, errors.New("scheduler: 存储未初始化")
	}
	p.RunID = strings.TrimSpace(p.RunID)
	p.ProjectID = strings.TrimSpace(p.ProjectID)
	if p.RunID == "" || p.ProjectID == "" || p.Attempt <= 0 {
		return ExtendLeaseResult{}, errors.New("scheduler: 心跳续租缺少合法的 run_id、project_id 或 attempt")
	}

	var result ExtendLeaseResult
	err := s.withTx(ctx, func(tx pgx.Tx) error {
		run, err := scanJobRun(tx.QueryRow(ctx, `
SELECT id, run_id, parent_run_id, project_id, job_key, idempotency_key,
  status, attempt, max_retries, scheduled_at, next_run_at, lease_until,
  callback_token_hash, payload, trace_id, is_replay, last_http_status, last_error,
  finished_at, accepted_expire_policy, accepted_at, created_at, updated_at
FROM job_runs
WHERE run_id = $1
FOR UPDATE
`, p.RunID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("scheduler: 心跳续租执行记录不存在: %w", ErrNotFound)
			}
			return fmt.Errorf("scheduler: 查询心跳续租执行记录失败: %w", err)
		}
		if run.ProjectID != p.ProjectID {
			return fmt.Errorf("scheduler: 心跳续租项目归属与执行记录不一致: %w", ErrForbidden)
		}
		if !VerifyCallbackToken(p.CallbackToken, run.CallbackTokenHash) {
			return fmt.Errorf("scheduler: 心跳续租令牌校验失败: %w", ErrUnauthorized)
		}

		result = ExtendLeaseResult{
			RunID:          run.RunID,
			ProjectID:      run.ProjectID,
			JobKey:         run.JobKey,
			TraceID:        run.TraceID,
			Attempt:        p.Attempt,
			CurrentAttempt: run.Attempt,
			RunStatus:      run.Status,
			LeaseUntil:     run.LeaseUntil,
		}

		// 过期 attempt 心跳幂等忽略，严禁回退或修改当前状态。
		if p.Attempt < run.Attempt {
			result.Outcome = LeaseExtendResultIgnoredStale
			return nil
		}
		if p.Attempt > run.Attempt {
			return fmt.Errorf("scheduler: 心跳续租 attempt 超前于当前执行记录: %w", ErrStateConflict)
		}
		if run.Status != RunStatusAccepted {
			result.Outcome = LeaseExtendResultIgnoredStale
			return nil
		}

		acceptedLeaseTTLSec := 0
		var defTTL int
		defErr := tx.QueryRow(ctx, `
SELECT accepted_lease_ttl_sec
FROM job_definitions
WHERE project_id = $1 AND job_key = $2
`, run.ProjectID, run.JobKey).Scan(&defTTL)
		if defErr == nil && defTTL > 0 {
			acceptedLeaseTTLSec = defTTL
		} else if defErr != nil && !errors.Is(defErr, pgx.ErrNoRows) {
			return fmt.Errorf("scheduler: 查询任务定义受理租约时长失败: %w", defErr)
		}
		if acceptedLeaseTTLSec <= 0 {
			acceptedLeaseTTLSec = int(DefaultAcceptedLeaseTTL / time.Second)
		}

		maxLifetime := AcceptedLeaseMaxLifetime(acceptedLeaseTTLSec)
		extendSeconds := clampExtendSeconds(p.ExtendSeconds, acceptedLeaseTTLSec)

		// 基于 accepted_at 检查总存活时长上限：以 PostgreSQL 当前时间计算已存活时长，
		// 避免多节点时钟偏移；已存活时长 + 本次续租步长超过上限则拒绝续命。
		var aliveSeconds float64
		clockErr := tx.QueryRow(ctx, `
SELECT COALESCE(EXTRACT(EPOCH FROM (NOW() - $1::timestamptz)), 0)
`, timePtrArg(run.AcceptedAt)).Scan(&aliveSeconds)
		if clockErr != nil {
			return fmt.Errorf("scheduler: 计算异步任务存活时长失败: %w", clockErr)
		}
		if aliveSeconds < 0 {
			aliveSeconds = 0
		}
		if time.Duration(aliveSeconds*float64(time.Second))+time.Duration(extendSeconds)*time.Second > maxLifetime {
			return fmt.Errorf("scheduler: 异步任务总存活时长超过心跳续租上限: %w", ErrStateConflict)
		}

		var leaseUntil time.Time
		updateErr := tx.QueryRow(ctx, `
UPDATE job_runs
SET lease_until = NOW() + make_interval(secs => $4),
    last_error = CASE WHEN $5 = '' THEN last_error ELSE $5 END,
    updated_at = NOW()
WHERE run_id = $1
  AND project_id = $2
  AND attempt = $3
  AND status = 'ACCEPTED'
RETURNING lease_until
`, run.RunID, p.ProjectID, p.Attempt, extendSeconds,
			truncateUTF8(p.ProgressMessage, MaxHeartbeatProgressBytes),
		).Scan(&leaseUntil)
		if updateErr != nil {
			if errors.Is(updateErr, pgx.ErrNoRows) {
				result.Outcome = LeaseExtendResultIgnoredStale
				return nil
			}
			return fmt.Errorf("scheduler: 延长异步受理租约失败: %w", updateErr)
		}

		leaseUTC := leaseUntil.UTC()
		result.LeaseUntil = &leaseUTC
		result.RunStatus = RunStatusAccepted
		result.Outcome = LeaseExtendResultExtended
		return nil
	})
	if err != nil {
		return result, err
	}
	return result, nil
}

// reclaimedEvent 记录一次租约回收的原始阶段与目标状态，用于事务提交后的指标计数。
type reclaimedEvent struct {
	stage  string
	action string
}

// ReclaimExpiredLeases 按默认退避策略回收到期租约，返回本次实际处理的记录数。
func (s *Store) ReclaimExpiredLeases(ctx context.Context, limit int) (int, error) {
	return s.ReclaimExpiredLeasesWithPolicy(ctx, limit, DefaultBackoffPolicy())
}

// ReclaimExpiredLeasesWithPolicy 使用指定退避策略回收 DISPATCHING 与 ACCEPTED 到期租约。
//
// 事务内通过 FOR UPDATE SKIP LOCKED 锁定候选记录，再用 UPDATE ... RETURNING 原子流转状态：
//   - DISPATCHING 过期：attempt 未达上限退回 RETRY_WAIT，否则转入 DEAD；
//   - ACCEPTED 过期：若 accepted_expire_policy = DEAD（默认），无论 attempt 是否小于 max_retries
//     直接转入 DEAD（不自动起新 attempt）；仅当 accepted_expire_policy = RETRY 时才按 attempt < max_retries
//     退回 RETRY_WAIT，否则转入 DEAD。
//
// 同步将对应 job_attempts 记为 LEASE_EXPIRED，并在同一 pgx.Tx 内原子入队 River 告警事件。
func (s *Store) ReclaimExpiredLeasesWithPolicy(ctx context.Context, limit int, policy BackoffPolicy) (int, error) {
	if s == nil || s.pool == nil {
		return 0, errors.New("scheduler: 存储未初始化")
	}
	if limit <= 0 {
		return 0, nil
	}
	now := s.currentTime()
	reclaimed := 0
	// reclaimedEvents 暂存本次事务内成功回收的 (原阶段, 目标状态)，仅事务提交后递增指标计数。
	reclaimedEvents := make([]reclaimedEvent, 0, limit)
	err := s.withTx(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
SELECT id, run_id, parent_run_id, project_id, job_key, idempotency_key,
  status, attempt, max_retries, scheduled_at, next_run_at, lease_until,
  callback_token_hash, payload, trace_id, is_replay, last_http_status, last_error,
  finished_at, accepted_expire_policy, accepted_at, created_at, updated_at
FROM job_runs
WHERE status IN ('DISPATCHING', 'ACCEPTED')
  AND lease_until IS NOT NULL
  AND lease_until <= NOW()
ORDER BY lease_until ASC, id ASC
LIMIT $1
FOR UPDATE SKIP LOCKED
`, limit)
		if err != nil {
			return fmt.Errorf("scheduler: 扫描过期租约记录失败: %w", err)
		}
		expired := make([]JobRun, 0, limit)
		for rows.Next() {
			run, scanErr := scanJobRun(rows)
			if scanErr != nil {
				rows.Close()
				return fmt.Errorf("scheduler: 扫描过期租约记录失败: %w", scanErr)
			}
			expired = append(expired, run)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return fmt.Errorf("scheduler: 遍历过期租约记录失败: %w", err)
		}
		rows.Close()

		for i := range expired {
			run := expired[i]
			allowRetry := run.Status == RunStatusDispatching
			if run.Status == RunStatusAccepted {
				// 仅显式配置 RETRY 策略的 ACCEPTED 实例才允许自动重试，默认 DEAD 直接转入死信。
				allowRetry = run.AcceptedExpirePolicy == AcceptedExpirePolicyRetry
			}

			var (
				newStatus     string
				retryDelaySec *float64
				finishedAt    *time.Time
				errorReason   string
			)
			if allowRetry && run.Attempt < run.MaxRetries {
				delay := policy.Delay(run.Attempt)
				if delay < 0 {
					delay = 0
				}
				sec := delay.Seconds()
				newStatus = RunStatusRetryWait
				retryDelaySec = &sec
				errorReason = fmt.Sprintf("租约超时回收（%s）", run.Status)
			} else {
				finish := now
				newStatus = RunStatusDead
				finishedAt = &finish
				if run.Status == RunStatusAccepted && run.AcceptedExpirePolicy != AcceptedExpirePolicyRetry {
					errorReason = "异步回调超时，按策略直接转入死信（ACCEPTED）"
				} else {
					errorReason = fmt.Sprintf("租约超时且已达最大尝试次数（%s）", run.Status)
				}
			}

			var updatedID int64
			updateErr := tx.QueryRow(ctx, `
UPDATE job_runs
SET status = $2,
    next_run_at = CASE WHEN $3::double precision IS NOT NULL THEN NOW() + make_interval(secs => $3) ELSE next_run_at END,
    lease_until = NULL,
    last_error = $4,
    finished_at = $5,
    updated_at = NOW()
WHERE id = $1
  AND status = $6
  AND lease_until IS NOT NULL
  AND lease_until <= NOW()
RETURNING id
`, run.ID, newStatus, retryDelaySec,
				truncateUTF8(errorReason, MaxErrorBytes), timePtrArg(finishedAt), run.Status,
			).Scan(&updatedID)
			if updateErr != nil {
				if errors.Is(updateErr, pgx.ErrNoRows) {
					continue
				}
				return fmt.Errorf("scheduler: 回收过期租约失败: %w", updateErr)
			}

			if _, attemptErr := tx.Exec(ctx, `
INSERT INTO job_attempts (
  run_id, attempt, outcome, http_status, duration_ms, response_summary, error_message,
  dispatched_at, callback_at
)
VALUES ($1, $2, 'LEASE_EXPIRED', 0, 0, '', $3, $4, NULL)
ON CONFLICT (run_id, attempt) DO UPDATE SET
  outcome = 'LEASE_EXPIRED',
  error_message = CASE
    WHEN job_attempts.error_message = '' THEN EXCLUDED.error_message
    ELSE job_attempts.error_message
  END
`, run.RunID, run.Attempt, truncateUTF8(errorReason, MaxErrorBytes), now); attemptErr != nil {
				return fmt.Errorf("scheduler: 记录租约过期投递留痕失败: %w", attemptErr)
			}
			eventType := AlertEventLeaseExpired
			if newStatus == RunStatusDead {
				eventType = AlertEventDead
			}
			if enqueueErr := s.enqueueAlertTx(ctx, tx, AlertEvent{
				TraceID:      run.TraceID,
				EventType:    eventType,
				ProjectID:    run.ProjectID,
				JobKey:       run.JobKey,
				RunID:        run.RunID,
				Attempt:      run.Attempt,
				ErrorMessage: truncateUTF8(errorReason, MaxErrorBytes),
				OccurredAt:   now,
			}); enqueueErr != nil {
				return enqueueErr
			}
			// 指标在事务内只暂存，待外层提交成功后再递增，避免事务回滚导致计数虚增。
			reclaimedEvents = append(reclaimedEvents, reclaimedEvent{stage: run.Status, action: newStatus})
			reclaimed++
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	for _, event := range reclaimedEvents {
		s.recordLeaseReclaimed(event.stage, event.action)
	}
	return reclaimed, nil
}

// CreateManualRun 为手动触发或死信重放创建一条新的 PENDING job_runs 记录。
func (s *Store) CreateManualRun(ctx context.Context, p CreateManualRunParams) (JobRun, error) {
	if s == nil || s.pool == nil {
		return JobRun{}, errors.New("scheduler: 存储未初始化")
	}
	if strings.TrimSpace(p.ProjectID) == "" || strings.TrimSpace(p.JobKey) == "" {
		return JobRun{}, errors.New("scheduler: 手动触发缺少 project_id 或 job_key")
	}
	def, err := s.GetJobDefinition(ctx, p.ProjectID, p.JobKey)
	if err != nil {
		return JobRun{}, err
	}
	scheduledAt := p.ScheduledAt
	if scheduledAt.IsZero() {
		scheduledAt = s.currentTime()
	} else {
		scheduledAt = scheduledAt.UTC()
	}
	payload := p.Payload
	if len(payload) == 0 {
		payload = def.Payload
	}
	if len(payload) == 0 {
		payload = []byte("{}")
	}
	if !json.Valid(payload) {
		return JobRun{}, errors.New("scheduler: 手动触发 payload 不是合法 JSON")
	}
	idempotencyKey := strings.TrimSpace(p.IdempotencyKey)
	if idempotencyKey == "" {
		idempotencyKey = fmt.Sprintf("%s:%s:manual:%d", p.ProjectID, p.JobKey, scheduledAt.UnixNano())
	}
	traceID := strings.TrimSpace(p.TraceID)
	if traceID == "" {
		traceID = observability.NewTraceID()
	}
	runID, err := NewRunID()
	if err != nil {
		return JobRun{}, err
	}
	expirePolicy, err := normalizeAcceptedExpirePolicy(def.AcceptedExpirePolicy)
	if err != nil {
		return JobRun{}, err
	}

	run, err := scanJobRun(s.pool.QueryRow(ctx, `
INSERT INTO job_runs (
  run_id, parent_run_id, project_id, job_key, idempotency_key, status, attempt,
  max_retries, scheduled_at, next_run_at, payload, trace_id, is_replay, accepted_expire_policy
)
VALUES ($1, $2, $3, $4, $5, 'PENDING', 0, $6, $7, $7, $8, $9, $10, $11)
RETURNING id, run_id, parent_run_id, project_id, job_key, idempotency_key,
  status, attempt, max_retries, scheduled_at, next_run_at, lease_until,
  callback_token_hash, payload, trace_id, is_replay, last_http_status, last_error,
  finished_at, accepted_expire_policy, accepted_at, created_at, updated_at
`,
		runID, stringPtrArg(p.ParentRunID), p.ProjectID, p.JobKey, idempotencyKey,
		def.MaxRetries, scheduledAt, string(payload), traceID, p.IsReplay, expirePolicy,
	))
	if err != nil {
		return JobRun{}, mapWriteError("scheduler: 创建手动执行记录失败", err)
	}
	return run, nil
}

// ReplayDeadRun 为指定 DEAD 执行记录创建新的 PENDING 重放记录，原 DEAD 现场保持不变。
//
// 新记录通过 parent_run_id 关联原执行记录，继承业务字段并生成新的 run_id、trace_id 与唯一幂等键。
func (s *Store) ReplayDeadRun(ctx context.Context, runID string) (JobRun, error) {
	if s == nil || s.pool == nil {
		return JobRun{}, errors.New("scheduler: 存储未初始化")
	}
	runID = strings.TrimSpace(runID)
	if runID == "" {
		return JobRun{}, errors.New("scheduler: 重放缺少 run_id")
	}

	var replayed JobRun
	err := s.withTx(ctx, func(tx pgx.Tx) error {
		original, err := scanJobRun(tx.QueryRow(ctx, `
SELECT id, run_id, parent_run_id, project_id, job_key, idempotency_key,
  status, attempt, max_retries, scheduled_at, next_run_at, lease_until,
  callback_token_hash, payload, trace_id, is_replay, last_http_status, last_error,
  finished_at, accepted_expire_policy, accepted_at, created_at, updated_at
FROM job_runs
WHERE run_id = $1
FOR UPDATE
`, runID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("scheduler: 重放查询执行记录失败: %w", ErrNotFound)
			}
			return fmt.Errorf("scheduler: 查询待重放执行记录失败: %w", err)
		}
		if original.Status != RunStatusDead {
			return fmt.Errorf("scheduler: 仅 DEAD 执行记录允许重放: %w", ErrStateConflict)
		}

		newRunID, idErr := NewRunID()
		if idErr != nil {
			return idErr
		}
		payload := original.Payload
		if len(payload) == 0 {
			payload = []byte("{}")
		}
		idempotencyKey := fmt.Sprintf("%s:%s:replay:%s", original.ProjectID, original.JobKey, newRunID)
		traceID := observability.NewTraceID()
		// 优先快照当前任务定义的最新策略；任务定义已不存在时回退沿用原执行记录的策略。
		expirePolicy := original.AcceptedExpirePolicy
		if latestDef, defErr := scanJobDefinition(tx.QueryRow(ctx, `
SELECT id, project_id, job_key, name, target_path, http_method, schedule_type,
  cron_expr, timezone, payload, max_retries, allow_async, dispatch_lease_ttl_sec,
  accepted_lease_ttl_sec, accepted_expire_policy, status, next_trigger_at, created_at, updated_at
FROM job_definitions
WHERE project_id = $1 AND job_key = $2
`, original.ProjectID, original.JobKey)); defErr == nil {
			expirePolicy = latestDef.AcceptedExpirePolicy
		}
		expirePolicy, policyErr := normalizeAcceptedExpirePolicy(expirePolicy)
		if policyErr != nil {
			return policyErr
		}

		replayed, err = scanJobRun(tx.QueryRow(ctx, `
INSERT INTO job_runs (
  run_id, parent_run_id, project_id, job_key, idempotency_key, status, attempt,
  max_retries, scheduled_at, next_run_at, payload, trace_id, is_replay, accepted_expire_policy
)
VALUES ($1, $2, $3, $4, $5, 'PENDING', 0, $6, NOW(), NOW(), $7, $8, TRUE, $9)
RETURNING id, run_id, parent_run_id, project_id, job_key, idempotency_key,
  status, attempt, max_retries, scheduled_at, next_run_at, lease_until,
  callback_token_hash, payload, trace_id, is_replay, last_http_status, last_error,
  finished_at, accepted_expire_policy, accepted_at, created_at, updated_at
`, newRunID, original.RunID, original.ProjectID, original.JobKey, idempotencyKey,
			original.MaxRetries, string(payload), traceID, expirePolicy))
		if err != nil {
			return mapWriteError("scheduler: 创建重放执行记录失败", err)
		}
		return nil
	})
	if err != nil {
		return JobRun{}, err
	}
	return replayed, nil
}

// ReplayDeadRunsBatch 逐条校验并重放一批 DEAD 执行记录，单批去重后最多 50 条。
//
// 单条不存在或状态非 DEAD 时记录跳过原因并继续处理其余记录，返回成功列表与跳过明细。
func (s *Store) ReplayDeadRunsBatch(ctx context.Context, runIDs []string) (BatchReplayResult, error) {
	if s == nil || s.pool == nil {
		return BatchReplayResult{}, errors.New("scheduler: 存储未初始化")
	}
	uniqueIDs, err := dedupeReplayRunIDs(runIDs)
	if err != nil {
		return BatchReplayResult{}, err
	}
	result := BatchReplayResult{
		Requested: len(uniqueIDs),
		Replayed:  make([]JobRun, 0, len(uniqueIDs)),
		Skipped:   make([]ReplaySkip, 0),
	}
	for _, runID := range uniqueIDs {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return result, ctxErr
		}
		replayed, replayErr := s.ReplayDeadRun(ctx, runID)
		if replayErr != nil {
			result.Skipped = append(result.Skipped, ReplaySkip{
				RunID:  runID,
				Reason: replaySkipReason(replayErr),
			})
			continue
		}
		result.Replayed = append(result.Replayed, replayed)
	}
	return result, nil
}

// dedupeReplayRunIDs 清理空白并按首次出现顺序去重，同时校验单批上限。
func dedupeReplayRunIDs(runIDs []string) ([]string, error) {
	seen := make(map[string]bool, len(runIDs))
	unique := make([]string, 0, len(runIDs))
	for _, raw := range runIDs {
		runID := strings.TrimSpace(raw)
		if runID == "" || seen[runID] {
			continue
		}
		seen[runID] = true
		unique = append(unique, runID)
	}
	if len(unique) == 0 {
		return nil, errors.New("scheduler: 批量重放缺少有效 run_id")
	}
	if len(unique) > MaxReplayBatchSize {
		return nil, fmt.Errorf("scheduler: 批量重放单批最多 %d 条", MaxReplayBatchSize)
	}
	return unique, nil
}

func replaySkipReason(err error) string {
	switch {
	case errors.Is(err, ErrNotFound):
		return "执行记录不存在"
	case errors.Is(err, ErrStateConflict):
		return "仅死信状态允许重放"
	case errors.Is(err, ErrDuplicate):
		return "幂等键冲突"
	default:
		return "重放失败"
	}
}

// CountBacklog 使用单条 SQL 统计 job_runs 中 PENDING 与 RETRY_WAIT 状态的积压记录数。
//
// 仅用于 /metrics 抓取时的实时观测，调用方负责通过 context 控制查询超时。
func (s *Store) CountBacklog(ctx context.Context) (BacklogCounts, error) {
	if s == nil || s.pool == nil {
		return BacklogCounts{}, errors.New("scheduler: 存储未初始化")
	}
	var counts BacklogCounts
	err := s.pool.QueryRow(ctx, `
SELECT
  COUNT(*) FILTER (WHERE status = 'PENDING') AS pending_count,
  COUNT(*) FILTER (WHERE status = 'RETRY_WAIT') AS retry_wait_count
FROM job_runs
WHERE status IN ('PENDING', 'RETRY_WAIT')
`).Scan(&counts.Pending, &counts.RetryWait)
	if err != nil {
		return BacklogCounts{}, fmt.Errorf("scheduler: 统计待调度积压数失败: %w", err)
	}
	return counts, nil
}

// GetRunByRunID 按 run_id 查询单条执行记录。
func (s *Store) GetRunByRunID(ctx context.Context, runID string) (JobRun, error) {
	if s == nil || s.pool == nil {
		return JobRun{}, errors.New("scheduler: 存储未初始化")
	}
	run, err := scanJobRun(s.pool.QueryRow(ctx, `
SELECT id, run_id, parent_run_id, project_id, job_key, idempotency_key,
  status, attempt, max_retries, scheduled_at, next_run_at, lease_until,
  callback_token_hash, payload, trace_id, is_replay, last_http_status, last_error,
  finished_at, accepted_expire_policy, accepted_at, created_at, updated_at
FROM job_runs
WHERE run_id = $1
`, runID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return JobRun{}, fmt.Errorf("scheduler: 查询执行记录失败: %w", ErrNotFound)
		}
		return JobRun{}, fmt.Errorf("scheduler: 查询执行记录失败: %w", err)
	}
	return run, nil
}
