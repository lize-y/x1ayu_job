package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/lize-y/x1ayu_job/internal/platform/observability"
)

// CreateJobDefinition 创建任务定义，Cron 任务未指定 next_trigger_at 时自动计算首次触发时间。
func (s *Store) CreateJobDefinition(ctx context.Context, p CreateJobDefinitionParams) (JobDefinition, error) {
	if s == nil || s.pool == nil {
		return JobDefinition{}, errors.New("scheduler: 存储未初始化")
	}
	if strings.TrimSpace(p.ProjectID) == "" || strings.TrimSpace(p.JobKey) == "" ||
		strings.TrimSpace(p.Name) == "" || strings.TrimSpace(p.TargetPath) == "" {
		return JobDefinition{}, errors.New("scheduler: 任务定义缺少必要参数")
	}
	if p.MaxRetries < 0 {
		return JobDefinition{}, errors.New("scheduler: max_retries 不能为负数")
	}

	method := strings.TrimSpace(p.HTTPMethod)
	if method == "" {
		method = HTTPMethodPost
	}
	if method != HTTPMethodPost && method != HTTPMethodPut {
		return JobDefinition{}, errors.New("scheduler: HTTP 方法仅支持 POST 或 PUT")
	}
	scheduleType := strings.TrimSpace(p.ScheduleType)
	if scheduleType == "" {
		scheduleType = ScheduleTypeCron
	}
	if scheduleType != ScheduleTypeCron && scheduleType != ScheduleTypeManual {
		return JobDefinition{}, errors.New("scheduler: 调度类型仅支持 CRON 或 MANUAL")
	}
	timezone := strings.TrimSpace(p.Timezone)
	if timezone == "" {
		timezone = "UTC"
	}
	status := strings.TrimSpace(p.Status)
	if status == "" {
		status = JobStatusEnabled
	}
	if status != JobStatusEnabled && status != JobStatusDisabled {
		return JobDefinition{}, errors.New("scheduler: 任务状态非法")
	}
	dispatchTTL := p.DispatchLeaseTTLSec
	if dispatchTTL <= 0 {
		dispatchTTL = int(DefaultDispatchLeaseTTL / time.Second)
	}
	acceptedTTL := p.AcceptedLeaseTTLSec
	if acceptedTTL <= 0 {
		acceptedTTL = int(DefaultAcceptedLeaseTTL / time.Second)
	}
	expirePolicy, err := normalizeAcceptedExpirePolicy(p.AcceptedExpirePolicy)
	if err != nil {
		return JobDefinition{}, err
	}
	payload := p.Payload
	if len(payload) == 0 {
		payload = []byte("{}")
	}
	if !json.Valid(payload) {
		return JobDefinition{}, errors.New("scheduler: 任务 payload 不是合法 JSON")
	}

	var nextTrigger *time.Time
	if p.NextTriggerAt != nil {
		utc := p.NextTriggerAt.UTC()
		nextTrigger = &utc
	}
	if scheduleType == ScheduleTypeCron {
		if _, parseErr := ParseCronSchedule(p.CronExpr, timezone); parseErr != nil {
			return JobDefinition{}, parseErr
		}
		if nextTrigger == nil {
			calculated, calcErr := NextCronOccurrence(p.CronExpr, timezone, s.currentTime())
			if calcErr != nil {
				return JobDefinition{}, calcErr
			}
			nextTrigger = &calculated
		}
	}

	def, err := scanJobDefinition(s.pool.QueryRow(ctx, `
INSERT INTO job_definitions (
  project_id, job_key, name, target_path, http_method, schedule_type, cron_expr,
  timezone, payload, max_retries, allow_async, dispatch_lease_ttl_sec,
  accepted_lease_ttl_sec, accepted_expire_policy, status, next_trigger_at
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
RETURNING id, project_id, job_key, name, target_path, http_method, schedule_type,
  cron_expr, timezone, payload, max_retries, allow_async, dispatch_lease_ttl_sec,
  accepted_lease_ttl_sec, accepted_expire_policy, status, next_trigger_at, created_at, updated_at
`,
		p.ProjectID, p.JobKey, p.Name, p.TargetPath, method, scheduleType, p.CronExpr,
		timezone, string(payload), p.MaxRetries, p.AllowAsync, dispatchTTL,
		acceptedTTL, expirePolicy, status, timePtrArg(nextTrigger),
	))
	if err != nil {
		return JobDefinition{}, mapWriteError("scheduler: 创建任务定义失败", err)
	}
	return def, nil
}

// UpdateJobDefinition 更新任务定义配置，返回落库后的完整记录。
//
// 除 ProjectID 与 JobKey 外，留空字段保留原值；accepted_expire_policy 仅影响后续新建的执行实例，
// 在途实例使用创建时快照的策略。支持通过状态 ENTERED 重新启用并重算 Cron 下次触发时间。
func (s *Store) UpdateJobDefinition(ctx context.Context, p UpdateJobDefinitionParams) (JobDefinition, error) {
	if s == nil || s.pool == nil {
		return JobDefinition{}, errors.New("scheduler: 存储未初始化")
	}
	projectID := strings.TrimSpace(p.ProjectID)
	jobKey := strings.TrimSpace(p.JobKey)
	if projectID == "" || jobKey == "" {
		return JobDefinition{}, errors.New("scheduler: 更新任务定义缺少 project_id 或 job_key")
	}
	method := strings.ToUpper(strings.TrimSpace(p.HTTPMethod))
	if method != "" && method != HTTPMethodPost && method != HTTPMethodPut {
		return JobDefinition{}, errors.New("scheduler: HTTP 方法仅支持 POST 或 PUT")
	}
	scheduleType := strings.ToUpper(strings.TrimSpace(p.ScheduleType))
	if scheduleType != "" && scheduleType != ScheduleTypeCron && scheduleType != ScheduleTypeManual {
		return JobDefinition{}, errors.New("scheduler: 调度类型仅支持 CRON 或 MANUAL")
	}
	status := strings.ToUpper(strings.TrimSpace(p.Status))
	if status != "" && status != JobStatusEnabled && status != JobStatusDisabled {
		return JobDefinition{}, errors.New("scheduler: 任务状态非法")
	}
	if p.MaxRetries != nil && *p.MaxRetries < 0 {
		return JobDefinition{}, errors.New("scheduler: max_retries 不能为负数")
	}
	if p.DispatchLeaseTTLSec < 0 {
		return JobDefinition{}, errors.New("scheduler: 投递租约秒数不能为负数")
	}
	if p.AcceptedLeaseTTLSec < 0 {
		return JobDefinition{}, errors.New("scheduler: 受理租约秒数不能为负数")
	}
	expirePolicy := ""
	if strings.TrimSpace(p.AcceptedExpirePolicy) != "" {
		normalized, err := normalizeAcceptedExpirePolicy(p.AcceptedExpirePolicy)
		if err != nil {
			return JobDefinition{}, err
		}
		expirePolicy = normalized
	}
	payload := p.Payload
	if len(payload) > 0 && !json.Valid(payload) {
		return JobDefinition{}, errors.New("scheduler: 任务 payload 不是合法 JSON")
	}

	var updated JobDefinition
	err := s.withTx(ctx, func(tx pgx.Tx) error {
		current, err := scanJobDefinition(tx.QueryRow(ctx, `
SELECT id, project_id, job_key, name, target_path, http_method, schedule_type,
  cron_expr, timezone, payload, max_retries, allow_async, dispatch_lease_ttl_sec,
  accepted_lease_ttl_sec, accepted_expire_policy, status, next_trigger_at, created_at, updated_at
FROM job_definitions
WHERE project_id = $1 AND job_key = $2
FOR UPDATE
`, projectID, jobKey))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("scheduler: 更新任务定义失败: %w", ErrNotFound)
			}
			return fmt.Errorf("scheduler: 查询任务定义失败: %w", err)
		}

		nextName := firstNonEmpty(p.Name, current.Name)
		nextTargetPath := firstNonEmpty(p.TargetPath, current.TargetPath)
		nextMethod := firstNonEmpty(method, current.HTTPMethod)
		nextScheduleType := firstNonEmpty(scheduleType, current.ScheduleType)
		nextCronExpr := p.CronExpr
		if strings.TrimSpace(nextCronExpr) == "" {
			nextCronExpr = current.CronExpr
		}
		nextTimezone := firstNonEmpty(p.Timezone, current.Timezone)
		nextPayload := current.Payload
		if len(payload) > 0 {
			nextPayload = payload
		}
		nextMaxRetries := current.MaxRetries
		if p.MaxRetries != nil {
			nextMaxRetries = *p.MaxRetries
		}
		nextAllowAsync := current.AllowAsync
		if p.AllowAsync != nil {
			nextAllowAsync = *p.AllowAsync
		}
		nextDispatchTTL := current.DispatchLeaseTTLSec
		if p.DispatchLeaseTTLSec > 0 {
			nextDispatchTTL = p.DispatchLeaseTTLSec
		}
		nextAcceptedTTL := current.AcceptedLeaseTTLSec
		if p.AcceptedLeaseTTLSec > 0 {
			nextAcceptedTTL = p.AcceptedLeaseTTLSec
		}
		nextExpirePolicy := firstNonEmpty(expirePolicy, current.AcceptedExpirePolicy)
		nextStatus := firstNonEmpty(status, current.Status)

		nextTrigger := current.NextTriggerAt
		if nextScheduleType == ScheduleTypeCron {
			if _, parseErr := ParseCronSchedule(nextCronExpr, nextTimezone); parseErr != nil {
				return parseErr
			}
			needRecalc := nextStatus == JobStatusEnabled && nextTrigger == nil
			if p.CronExpr != "" || p.Timezone != "" || (status == JobStatusEnabled && current.Status != JobStatusEnabled) {
				needRecalc = needRecalc || nextStatus == JobStatusEnabled
			}
			if needRecalc {
				calculated, calcErr := NextCronOccurrence(nextCronExpr, nextTimezone, s.currentTime())
				if calcErr != nil {
					return fmt.Errorf("scheduler: 计算任务下次触发时间失败: %w", calcErr)
				}
				nextTrigger = &calculated
			}
		} else {
			nextTrigger = nil
		}

		updated, err = scanJobDefinition(tx.QueryRow(ctx, `
UPDATE job_definitions
SET name = $3,
    target_path = $4,
    http_method = $5,
    schedule_type = $6,
    cron_expr = $7,
    timezone = $8,
    payload = $9,
    max_retries = $10,
    allow_async = $11,
    dispatch_lease_ttl_sec = $12,
    accepted_lease_ttl_sec = $13,
    accepted_expire_policy = $14,
    status = $15,
    next_trigger_at = $16,
    updated_at = NOW()
WHERE id = $1
  AND project_id = $2
RETURNING id, project_id, job_key, name, target_path, http_method, schedule_type,
  cron_expr, timezone, payload, max_retries, allow_async, dispatch_lease_ttl_sec,
  accepted_lease_ttl_sec, accepted_expire_policy, status, next_trigger_at, created_at, updated_at
`, current.ID, current.ProjectID, nextName, nextTargetPath, nextMethod, nextScheduleType,
			nextCronExpr, nextTimezone, string(nextPayload), nextMaxRetries, nextAllowAsync,
			nextDispatchTTL, nextAcceptedTTL, nextExpirePolicy, nextStatus, timePtrArg(nextTrigger),
		))
		if err != nil {
			return fmt.Errorf("scheduler: 更新任务定义失败: %w", err)
		}
		return nil
	})
	if err != nil {
		return JobDefinition{}, err
	}
	return updated, nil
}

// GetJobDefinition 按项目与任务键查询任务定义。
func (s *Store) GetJobDefinition(ctx context.Context, projectID, jobKey string) (JobDefinition, error) {
	if s == nil || s.pool == nil {
		return JobDefinition{}, errors.New("scheduler: 存储未初始化")
	}
	def, err := scanJobDefinition(s.pool.QueryRow(ctx, `
SELECT id, project_id, job_key, name, target_path, http_method, schedule_type,
  cron_expr, timezone, payload, max_retries, allow_async, dispatch_lease_ttl_sec,
  accepted_lease_ttl_sec, accepted_expire_policy, status, next_trigger_at, created_at, updated_at
FROM job_definitions
WHERE project_id = $1 AND job_key = $2
`, projectID, jobKey))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return JobDefinition{}, fmt.Errorf("scheduler: 查询任务定义失败: %w", ErrNotFound)
		}
		return JobDefinition{}, fmt.Errorf("scheduler: 查询任务定义失败: %w", err)
	}
	return def, nil
}

// ListJobDefinitions 按主键顺序查询全部任务定义。
func (s *Store) ListJobDefinitions(ctx context.Context) ([]JobDefinition, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("scheduler: 存储未初始化")
	}
	rows, err := s.pool.Query(ctx, `
SELECT id, project_id, job_key, name, target_path, http_method, schedule_type,
  cron_expr, timezone, payload, max_retries, allow_async, dispatch_lease_ttl_sec,
  accepted_lease_ttl_sec, accepted_expire_policy, status, next_trigger_at, created_at, updated_at
FROM job_definitions
ORDER BY id
`)
	if err != nil {
		return nil, fmt.Errorf("scheduler: 查询任务定义列表失败: %w", err)
	}
	defer rows.Close()

	defs := make([]JobDefinition, 0)
	for rows.Next() {
		def, scanErr := scanJobDefinition(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scheduler: 扫描任务定义失败: %w", scanErr)
		}
		defs = append(defs, def)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("scheduler: 遍历任务定义失败: %w", err)
	}
	return defs, nil
}

// ToggleJobDefinitionStatus 在 ENABLED 与 DISABLED 之间切换任务定义状态并返回更新后的记录。
// 当 Cron 任务从禁用恢复为启用时，会以当前时间为基准重新计算 next_trigger_at。
func (s *Store) ToggleJobDefinitionStatus(ctx context.Context, projectID, jobKey string) (JobDefinition, error) {
	if s == nil || s.pool == nil {
		return JobDefinition{}, errors.New("scheduler: 存储未初始化")
	}
	if strings.TrimSpace(projectID) == "" || strings.TrimSpace(jobKey) == "" {
		return JobDefinition{}, errors.New("scheduler: 切换任务定义状态缺少 project_id 或 job_key")
	}
	var updated JobDefinition
	err := s.withTx(ctx, func(tx pgx.Tx) error {
		def, err := scanJobDefinition(tx.QueryRow(ctx, `
SELECT id, project_id, job_key, name, target_path, http_method, schedule_type,
  cron_expr, timezone, payload, max_retries, allow_async, dispatch_lease_ttl_sec,
  accepted_lease_ttl_sec, accepted_expire_policy, status, next_trigger_at, created_at, updated_at
FROM job_definitions
WHERE project_id = $1 AND job_key = $2
FOR UPDATE
`, projectID, jobKey))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("scheduler: 切换任务定义状态失败: %w", ErrNotFound)
			}
			return fmt.Errorf("scheduler: 查询任务定义失败: %w", err)
		}

		newStatus := JobStatusEnabled
		if def.Status == JobStatusEnabled {
			newStatus = JobStatusDisabled
		}
		nextTrigger := def.NextTriggerAt
		if newStatus == JobStatusEnabled && def.ScheduleType == ScheduleTypeCron {
			calculated, calcErr := NextCronOccurrence(def.CronExpr, def.Timezone, s.currentTime())
			if calcErr != nil {
				return fmt.Errorf("scheduler: 重新启用 Cron 任务时计算下次触发时间失败: %w", calcErr)
			}
			nextTrigger = &calculated
		}

		updated, err = scanJobDefinition(tx.QueryRow(ctx, `
UPDATE job_definitions
SET status = $2,
    next_trigger_at = $3,
    updated_at = NOW()
WHERE id = $1
RETURNING id, project_id, job_key, name, target_path, http_method, schedule_type,
  cron_expr, timezone, payload, max_retries, allow_async, dispatch_lease_ttl_sec,
  accepted_lease_ttl_sec, accepted_expire_policy, status, next_trigger_at, created_at, updated_at
`, def.ID, newStatus, timePtrArg(nextTrigger)))
		if err != nil {
			return fmt.Errorf("scheduler: 切换任务定义状态失败: %w", err)
		}
		return nil
	})
	if err != nil {
		return JobDefinition{}, err
	}
	return updated, nil
}

// PlanDueJobs 扫描到期的 ENABLED Cron 任务定义并生成 PENDING 的 job_runs。
//
// 事务内使用 FOR UPDATE SKIP LOCKED 避免多调度器实例重复规划，idempotency_key 冲突时忽略，
// 并计算下一次 next_trigger_at 写回任务定义。返回本次实际新建的 job_runs 数量。
func (s *Store) PlanDueJobs(ctx context.Context, now time.Time, limit int) (int, error) {
	if s == nil || s.pool == nil {
		return 0, errors.New("scheduler: 存储未初始化")
	}
	if limit <= 0 {
		return 0, nil
	}
	if now.IsZero() {
		now = s.currentTime()
	} else {
		now = now.UTC()
	}

	type dueDefinition struct {
		id            int64
		projectID     string
		jobKey        string
		cronExpr      string
		timezone      string
		payload       []byte
		maxRetries    int
		expirePolicy  string
		nextTriggerAt time.Time
	}

	created := 0
	err := s.withTx(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
SELECT id, project_id, job_key, cron_expr, timezone, payload, max_retries, accepted_expire_policy, next_trigger_at
FROM job_definitions
WHERE status = 'ENABLED'
  AND schedule_type = 'CRON'
  AND next_trigger_at IS NOT NULL
  AND next_trigger_at <= $1
ORDER BY next_trigger_at ASC, id ASC
LIMIT $2
FOR UPDATE SKIP LOCKED
`, now, limit)
		if err != nil {
			return fmt.Errorf("scheduler: 扫描到期任务定义失败: %w", err)
		}

		due := make([]dueDefinition, 0)
		for rows.Next() {
			var (
				item        dueDefinition
				payloadText string
			)
			if scanErr := rows.Scan(
				&item.id, &item.projectID, &item.jobKey, &item.cronExpr, &item.timezone,
				&payloadText, &item.maxRetries, &item.expirePolicy, &item.nextTriggerAt,
			); scanErr != nil {
				rows.Close()
				return fmt.Errorf("scheduler: 扫描到期任务定义失败: %w", scanErr)
			}
			item.payload = []byte(payloadText)
			due = append(due, item)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return fmt.Errorf("scheduler: 遍历到期任务定义失败: %w", err)
		}
		rows.Close()

		for i := range due {
			item := &due[i]
			schedule, parseErr := ParseCronSchedule(item.cronExpr, item.timezone)
			if parseErr != nil {
				slog.Default().WarnContext(ctx, "任务定义的 Cron 表达式非法，已停止后续自动触发",
					slog.String("project_id", item.projectID),
					slog.String("job_key", item.jobKey),
					slog.String("error", parseErr.Error()),
				)
				if _, updateErr := tx.Exec(ctx,
					`UPDATE job_definitions SET next_trigger_at = NULL, updated_at = NOW() WHERE id = $1`,
					item.id,
				); updateErr != nil {
					return fmt.Errorf("scheduler: 清理非法 Cron 任务定义失败: %w", updateErr)
				}
				continue
			}

			nextTrigger := schedule.Next(now)
			if nextTrigger.IsZero() {
				if _, updateErr := tx.Exec(ctx,
					`UPDATE job_definitions SET next_trigger_at = NULL, updated_at = NOW() WHERE id = $1`,
					item.id,
				); updateErr != nil {
					return fmt.Errorf("scheduler: 清理无后续触发时间的任务定义失败: %w", updateErr)
				}
				continue
			}
			nextTrigger = nextTrigger.UTC()

			scheduledAt := item.nextTriggerAt.UTC()
			idempotencyKey := fmt.Sprintf("%s:%s:%s", item.projectID, item.jobKey, scheduledAt.Format("200601021504"))
			runID, runIDErr := NewRunID()
			if runIDErr != nil {
				return runIDErr
			}
			payload := item.payload
			if len(payload) == 0 {
				payload = []byte("{}")
			}
			expirePolicy, policyErr := normalizeAcceptedExpirePolicy(item.expirePolicy)
			if policyErr != nil {
				return policyErr
			}
			tag, insertErr := tx.Exec(ctx, `
INSERT INTO job_runs (
  run_id, project_id, job_key, idempotency_key, status, attempt, max_retries,
  scheduled_at, next_run_at, payload, trace_id, is_replay, accepted_expire_policy
)
VALUES ($1, $2, $3, $4, 'PENDING', 0, $5, $6, $7, $8, $9, FALSE, $10)
ON CONFLICT (idempotency_key) DO NOTHING
`,
				runID, item.projectID, item.jobKey, idempotencyKey, item.maxRetries,
				scheduledAt, now, string(payload), observability.NewTraceID(), expirePolicy,
			)
			if insertErr != nil {
				return fmt.Errorf("scheduler: 创建计划执行记录失败: %w", insertErr)
			}
			if tag.RowsAffected() > 0 {
				created++
			}

			if _, updateErr := tx.Exec(ctx,
				`UPDATE job_definitions SET next_trigger_at = $2, updated_at = NOW() WHERE id = $1`,
				item.id, nextTrigger,
			); updateErr != nil {
				return fmt.Errorf("scheduler: 更新任务下次触发时间失败: %w", updateErr)
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return created, nil
}
