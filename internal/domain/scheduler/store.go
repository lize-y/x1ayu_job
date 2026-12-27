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
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lize-y/x1ayu_job/internal/platform/observability"
	"github.com/lize-y/x1ayu_job/pkg/contract"
)

// AlertEnqueuer 抽象在状态流转事务内原子入队告警事件的队列能力。
// 该接口按消费端最小依赖定义，生产环境由 internal/domain/queue.Enqueuer 实现。
type AlertEnqueuer interface {
	EnqueueAlertTx(ctx context.Context, tx pgx.Tx, event AlertEvent) error
}

// Store 是基于 pgxpool 的调度核心 PostgreSQL 持久化实现，所有 SQL 均显式手写并参数化。
type Store struct {
	pool          *pgxpool.Pool
	alertEnqueuer AlertEnqueuer
}

// NewStore 创建基于 pgx 连接池的调度存储。
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// NewStoreWithAlertEnqueuer 创建同时注入事务入队器的调度存储。
func NewStoreWithAlertEnqueuer(pool *pgxpool.Pool, enqueuer AlertEnqueuer) *Store {
	return &Store{pool: pool, alertEnqueuer: enqueuer}
}

// SetAlertEnqueuer 注入可选的事务入队器；为 nil 时仅推进状态不入队告警。
func (s *Store) SetAlertEnqueuer(enqueuer AlertEnqueuer) {
	if s == nil {
		return
	}
	s.alertEnqueuer = enqueuer
}

func (s *Store) enqueueAlertTx(ctx context.Context, tx pgx.Tx, event AlertEvent) error {
	if s == nil || s.alertEnqueuer == nil {
		return nil
	}
	if event.OccurredAt.IsZero() {
		event.OccurredAt = time.Now().UTC()
	} else {
		event.OccurredAt = event.OccurredAt.UTC()
	}
	if event.TraceID == "" {
		event.TraceID = observability.TraceIDFromContext(ctx)
	}
	if err := s.alertEnqueuer.EnqueueAlertTx(ctx, tx, event); err != nil {
		return fmt.Errorf("scheduler: 事务内入队告警事件失败: %w", err)
	}
	return nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanJobRun(scanner rowScanner) (JobRun, error) {
	var (
		run         JobRun
		payloadText string
	)
	if err := scanner.Scan(
		&run.ID,
		&run.RunID,
		&run.ParentRunID,
		&run.ProjectID,
		&run.JobKey,
		&run.IdempotencyKey,
		&run.Status,
		&run.Attempt,
		&run.MaxRetries,
		&run.ScheduledAt,
		&run.NextRunAt,
		&run.LeaseUntil,
		&run.CallbackTokenHash,
		&payloadText,
		&run.TraceID,
		&run.IsReplay,
		&run.LastHTTPStatus,
		&run.LastError,
		&run.FinishedAt,
		&run.CreatedAt,
		&run.UpdatedAt,
	); err != nil {
		return JobRun{}, err
	}
	run.Payload = []byte(payloadText)
	return run, nil
}

func scanClaimedRun(scanner rowScanner) (ClaimedRun, error) {
	var (
		run          JobRun
		payloadText  string
		leaseSeconds int
	)
	if err := scanner.Scan(
		&run.ID,
		&run.RunID,
		&run.ParentRunID,
		&run.ProjectID,
		&run.JobKey,
		&run.IdempotencyKey,
		&run.Status,
		&run.Attempt,
		&run.MaxRetries,
		&run.ScheduledAt,
		&run.NextRunAt,
		&run.LeaseUntil,
		&run.CallbackTokenHash,
		&payloadText,
		&run.TraceID,
		&run.IsReplay,
		&run.LastHTTPStatus,
		&run.LastError,
		&run.FinishedAt,
		&run.CreatedAt,
		&run.UpdatedAt,
		&leaseSeconds,
	); err != nil {
		return ClaimedRun{}, err
	}
	run.Payload = []byte(payloadText)
	if leaseSeconds <= 0 {
		leaseSeconds = int(DefaultDispatchLeaseTTL / time.Second)
	}
	return ClaimedRun{JobRun: run, DispatchLeaseTTL: time.Duration(leaseSeconds) * time.Second}, nil
}

func scanEndpoint(scanner rowScanner) (ProjectEndpoint, error) {
	var ep ProjectEndpoint
	if err := scanner.Scan(
		&ep.ID,
		&ep.ProjectID,
		&ep.Name,
		&ep.BaseURL,
		&ep.ActiveKeyID,
		&ep.ActiveSecret,
		&ep.SecondaryKeyID,
		&ep.SecondarySecret,
		&ep.HTTPTimeoutMS,
		&ep.Status,
		&ep.AlertMode,
		&ep.AlertWebhookURL,
		&ep.AlertSecret,
		&ep.CreatedAt,
		&ep.UpdatedAt,
	); err != nil {
		return ProjectEndpoint{}, err
	}
	return ep, nil
}

func scanJobDefinition(scanner rowScanner) (JobDefinition, error) {
	var (
		def         JobDefinition
		payloadText string
	)
	if err := scanner.Scan(
		&def.ID,
		&def.ProjectID,
		&def.JobKey,
		&def.Name,
		&def.TargetPath,
		&def.HTTPMethod,
		&def.ScheduleType,
		&def.CronExpr,
		&def.Timezone,
		&payloadText,
		&def.MaxRetries,
		&def.AllowAsync,
		&def.DispatchLeaseTTLSec,
		&def.AcceptedLeaseTTLSec,
		&def.Status,
		&def.NextTriggerAt,
		&def.CreatedAt,
		&def.UpdatedAt,
	); err != nil {
		return JobDefinition{}, err
	}
	def.Payload = []byte(payloadText)
	return def, nil
}

func (s *Store) withTx(ctx context.Context, fn func(tx pgx.Tx) error) error {
	if s == nil || s.pool == nil {
		return errors.New("scheduler: 存储未初始化")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("scheduler: 开启事务失败: %w", err)
	}
	defer func() {
		if rollbackErr := tx.Rollback(ctx); rollbackErr != nil && !errors.Is(rollbackErr, pgx.ErrTxClosed) {
			slog.Default().WarnContext(ctx, "回滚调度事务失败", slog.String("error", rollbackErr.Error()))
		}
	}()
	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("scheduler: 提交事务失败: %w", err)
	}
	return nil
}

func mapWriteError(prefix string, err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return fmt.Errorf("%s: %w", prefix, ErrDuplicate)
	}
	return fmt.Errorf("%s: %w", prefix, err)
}

func ensureStateUpdated(tag pgconn.CommandTag, err error, operation string) error {
	if err != nil {
		return fmt.Errorf("scheduler: %s失败: %w", operation, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("scheduler: %s失败: %w", operation, ErrStateConflict)
	}
	return nil
}

// CreateEndpoint 创建接入点配置，返回落库后的完整记录。
func (s *Store) CreateEndpoint(ctx context.Context, p CreateEndpointParams) (ProjectEndpoint, error) {
	if s == nil || s.pool == nil {
		return ProjectEndpoint{}, errors.New("scheduler: 存储未初始化")
	}
	if strings.TrimSpace(p.ProjectID) == "" || strings.TrimSpace(p.Name) == "" ||
		strings.TrimSpace(p.BaseURL) == "" || strings.TrimSpace(p.ActiveKeyID) == "" || p.ActiveSecret == "" {
		return ProjectEndpoint{}, errors.New("scheduler: 接入点缺少必要参数")
	}
	status := strings.TrimSpace(p.Status)
	if status == "" {
		status = EndpointStatusActive
	}
	if status != EndpointStatusActive && status != EndpointStatusDisabled {
		return ProjectEndpoint{}, errors.New("scheduler: 接入点状态非法")
	}
	timeoutMS := p.HTTPTimeoutMS
	if timeoutMS <= 0 {
		timeoutMS = DefaultHTTPTimeoutMS
	}
	alertMode, err := normalizeAlertMode(p.AlertMode)
	if err != nil {
		return ProjectEndpoint{}, err
	}

	ep, err := scanEndpoint(s.pool.QueryRow(ctx, `
INSERT INTO project_endpoints (
  project_id, name, base_url, active_key_id, active_secret,
  secondary_key_id, secondary_secret, http_timeout_ms, status,
  alert_mode, alert_webhook_url, alert_secret
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
RETURNING id, project_id, name, base_url, active_key_id, active_secret,
  secondary_key_id, secondary_secret, http_timeout_ms, status, alert_mode, alert_webhook_url, alert_secret, created_at, updated_at
`,
		p.ProjectID, p.Name, p.BaseURL, p.ActiveKeyID, p.ActiveSecret,
		p.SecondaryKeyID, p.SecondarySecret, timeoutMS, status,
		alertMode, strings.TrimSpace(p.AlertWebhookURL), p.AlertSecret,
	))
	if err != nil {
		return ProjectEndpoint{}, mapWriteError("scheduler: 创建接入点失败", err)
	}
	return ep, nil
}

// UpdateEndpoint 更新接入点配置；除 ProjectID 外的空字段保留原值，避免覆盖已保存的密钥与告警配置。
func (s *Store) UpdateEndpoint(ctx context.Context, p UpdateEndpointParams) (ProjectEndpoint, error) {
	if s == nil || s.pool == nil {
		return ProjectEndpoint{}, errors.New("scheduler: 存储未初始化")
	}
	projectID := strings.TrimSpace(p.ProjectID)
	if projectID == "" {
		return ProjectEndpoint{}, errors.New("scheduler: 更新接入点缺少 project_id")
	}
	status := strings.TrimSpace(p.Status)
	if status != "" && status != EndpointStatusActive && status != EndpointStatusDisabled {
		return ProjectEndpoint{}, errors.New("scheduler: 接入点状态非法")
	}
	alertMode := ""
	if strings.TrimSpace(p.AlertMode) != "" {
		normalized, err := normalizeAlertMode(p.AlertMode)
		if err != nil {
			return ProjectEndpoint{}, err
		}
		alertMode = normalized
	}
	timeoutMS := p.HTTPTimeoutMS
	if timeoutMS < 0 {
		return ProjectEndpoint{}, errors.New("scheduler: 接入点超时时间不能为负数")
	}

	ep, err := scanEndpoint(s.pool.QueryRow(ctx, `
UPDATE project_endpoints
SET name = CASE WHEN $2 = '' THEN name ELSE $2 END,
    base_url = CASE WHEN $3 = '' THEN base_url ELSE $3 END,
    active_key_id = CASE WHEN $4 = '' THEN active_key_id ELSE $4 END,
    active_secret = CASE WHEN $5 = '' THEN active_secret ELSE $5 END,
    secondary_key_id = CASE WHEN $6 = '' THEN secondary_key_id ELSE $6 END,
    secondary_secret = CASE WHEN $7 = '' THEN secondary_secret ELSE $7 END,
    http_timeout_ms = CASE WHEN $8 <= 0 THEN http_timeout_ms ELSE $8 END,
    status = CASE WHEN $9 = '' THEN status ELSE $9 END,
    alert_mode = CASE WHEN $10 = '' THEN alert_mode ELSE $10 END,
    alert_webhook_url = CASE WHEN $11 = '' THEN alert_webhook_url ELSE $11 END,
    alert_secret = CASE WHEN $12 = '' THEN alert_secret ELSE $12 END,
    updated_at = NOW()
WHERE project_id = $1
RETURNING id, project_id, name, base_url, active_key_id, active_secret,
  secondary_key_id, secondary_secret, http_timeout_ms, status, alert_mode, alert_webhook_url, alert_secret, created_at, updated_at
`,
		projectID, strings.TrimSpace(p.Name), strings.TrimSpace(p.BaseURL),
		strings.TrimSpace(p.ActiveKeyID), p.ActiveSecret,
		strings.TrimSpace(p.SecondaryKeyID), p.SecondarySecret,
		timeoutMS, status, alertMode, strings.TrimSpace(p.AlertWebhookURL), p.AlertSecret,
	))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ProjectEndpoint{}, fmt.Errorf("scheduler: 更新接入点失败: %w", ErrNotFound)
		}
		return ProjectEndpoint{}, mapWriteError("scheduler: 更新接入点失败", err)
	}
	return ep, nil
}

// RotateEndpointKey 原子轮换接入点主密钥：将当前主密钥降级为备密钥并启用新的主密钥。
//
// 新 Key ID 与当前主 Key ID 相同时拒绝轮换；整个切换由单条 UPDATE 完成，避免出现主密钥空窗。
func (s *Store) RotateEndpointKey(ctx context.Context, projectID, newKeyID, newSecret string) (ProjectEndpoint, error) {
	if s == nil || s.pool == nil {
		return ProjectEndpoint{}, errors.New("scheduler: 存储未初始化")
	}
	projectID = strings.TrimSpace(projectID)
	newKeyID = strings.TrimSpace(newKeyID)
	if projectID == "" {
		return ProjectEndpoint{}, errors.New("scheduler: 轮换密钥缺少 project_id")
	}
	if newKeyID == "" || strings.TrimSpace(newSecret) == "" {
		return ProjectEndpoint{}, errors.New("scheduler: 轮换密钥缺少新 Key ID 或新 Secret")
	}

	ep, err := scanEndpoint(s.pool.QueryRow(ctx, `
UPDATE project_endpoints
SET secondary_key_id = active_key_id,
    secondary_secret = active_secret,
    active_key_id = $2,
    active_secret = $3,
    updated_at = NOW()
WHERE project_id = $1
  AND active_key_id <> $2
RETURNING id, project_id, name, base_url, active_key_id, active_secret,
  secondary_key_id, secondary_secret, http_timeout_ms, status, alert_mode, alert_webhook_url, alert_secret, created_at, updated_at
`, projectID, newKeyID, newSecret))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			var currentKeyID string
			checkErr := s.pool.QueryRow(ctx, `
SELECT active_key_id FROM project_endpoints WHERE project_id = $1
`, projectID).Scan(&currentKeyID)
			if checkErr != nil {
				if errors.Is(checkErr, pgx.ErrNoRows) {
					return ProjectEndpoint{}, fmt.Errorf("scheduler: 轮换密钥失败: %w", ErrNotFound)
				}
				return ProjectEndpoint{}, fmt.Errorf("scheduler: 轮换密钥失败: %w", checkErr)
			}
			return ProjectEndpoint{}, errors.New("scheduler: 新 Key ID 不能与当前主 Key 相同")
		}
		return ProjectEndpoint{}, fmt.Errorf("scheduler: 轮换密钥失败: %w", err)
	}
	return ep, nil
}

// ClearEndpointSecondaryKey 清理接入点过渡期备密钥，仅保留当前主密钥。
func (s *Store) ClearEndpointSecondaryKey(ctx context.Context, projectID string) (ProjectEndpoint, error) {
	if s == nil || s.pool == nil {
		return ProjectEndpoint{}, errors.New("scheduler: 存储未初始化")
	}
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return ProjectEndpoint{}, errors.New("scheduler: 清理备密钥缺少 project_id")
	}

	ep, err := scanEndpoint(s.pool.QueryRow(ctx, `
UPDATE project_endpoints
SET secondary_key_id = '',
    secondary_secret = '',
    updated_at = NOW()
WHERE project_id = $1
RETURNING id, project_id, name, base_url, active_key_id, active_secret,
  secondary_key_id, secondary_secret, http_timeout_ms, status, alert_mode, alert_webhook_url, alert_secret, created_at, updated_at
`, projectID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ProjectEndpoint{}, fmt.Errorf("scheduler: 清理备密钥失败: %w", ErrNotFound)
		}
		return ProjectEndpoint{}, fmt.Errorf("scheduler: 清理备密钥失败: %w", err)
	}
	return ep, nil
}

func normalizeAlertMode(raw string) (string, error) {
	mode := strings.ToUpper(strings.TrimSpace(raw))
	if mode == "" {
		return AlertModeGlobal, nil
	}
	switch mode {
	case AlertModeGlobal, AlertModeCustom, AlertModeDisabled:
		return mode, nil
	default:
		return "", errors.New("scheduler: 接入点告警模式仅支持 GLOBAL、CUSTOM 或 DISABLED")
	}
}

// GetEndpointByProjectID 按项目标识查询接入点配置。
func (s *Store) GetEndpointByProjectID(ctx context.Context, projectID string) (ProjectEndpoint, error) {
	if s == nil || s.pool == nil {
		return ProjectEndpoint{}, errors.New("scheduler: 存储未初始化")
	}
	ep, err := scanEndpoint(s.pool.QueryRow(ctx, `
SELECT id, project_id, name, base_url, active_key_id, active_secret,
  secondary_key_id, secondary_secret, http_timeout_ms, status, alert_mode, alert_webhook_url, alert_secret, created_at, updated_at
FROM project_endpoints
WHERE project_id = $1
`, projectID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ProjectEndpoint{}, fmt.Errorf("scheduler: 查询接入点失败: %w", ErrNotFound)
		}
		return ProjectEndpoint{}, fmt.Errorf("scheduler: 查询接入点失败: %w", err)
	}
	return ep, nil
}

// ListEndpoints 按主键顺序查询全部接入点配置。
func (s *Store) ListEndpoints(ctx context.Context) ([]ProjectEndpoint, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("scheduler: 存储未初始化")
	}
	rows, err := s.pool.Query(ctx, `
SELECT id, project_id, name, base_url, active_key_id, active_secret,
  secondary_key_id, secondary_secret, http_timeout_ms, status, alert_mode, alert_webhook_url, alert_secret, created_at, updated_at
FROM project_endpoints
ORDER BY id
`)
	if err != nil {
		return nil, fmt.Errorf("scheduler: 查询接入点列表失败: %w", err)
	}
	defer rows.Close()

	endpoints := make([]ProjectEndpoint, 0)
	for rows.Next() {
		ep, scanErr := scanEndpoint(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scheduler: 扫描接入点失败: %w", scanErr)
		}
		endpoints = append(endpoints, ep)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("scheduler: 遍历接入点失败: %w", err)
	}
	return endpoints, nil
}

// ToggleEndpointStatus 在 ACTIVE 与 DISABLED 之间切换接入点状态并返回更新后的记录。
func (s *Store) ToggleEndpointStatus(ctx context.Context, projectID string) (ProjectEndpoint, error) {
	if s == nil || s.pool == nil {
		return ProjectEndpoint{}, errors.New("scheduler: 存储未初始化")
	}
	if strings.TrimSpace(projectID) == "" {
		return ProjectEndpoint{}, errors.New("scheduler: 切换接入点状态缺少 project_id")
	}
	ep, err := scanEndpoint(s.pool.QueryRow(ctx, `
UPDATE project_endpoints
SET status = CASE WHEN status = 'ACTIVE' THEN 'DISABLED' ELSE 'ACTIVE' END,
    updated_at = NOW()
WHERE project_id = $1
RETURNING id, project_id, name, base_url, active_key_id, active_secret,
  secondary_key_id, secondary_secret, http_timeout_ms, status, alert_mode, alert_webhook_url, alert_secret, created_at, updated_at
`, projectID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ProjectEndpoint{}, fmt.Errorf("scheduler: 切换接入点状态失败: %w", ErrNotFound)
		}
		return ProjectEndpoint{}, fmt.Errorf("scheduler: 切换接入点状态失败: %w", err)
	}
	return ep, nil
}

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
		if _, err := ParseCronSchedule(p.CronExpr, timezone); err != nil {
			return JobDefinition{}, err
		}
		if nextTrigger == nil {
			calculated, calcErr := NextCronOccurrence(p.CronExpr, timezone, time.Now().UTC())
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
  accepted_lease_ttl_sec, status, next_trigger_at
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
RETURNING id, project_id, job_key, name, target_path, http_method, schedule_type,
  cron_expr, timezone, payload, max_retries, allow_async, dispatch_lease_ttl_sec,
  accepted_lease_ttl_sec, status, next_trigger_at, created_at, updated_at
`,
		p.ProjectID, p.JobKey, p.Name, p.TargetPath, method, scheduleType, p.CronExpr,
		timezone, string(payload), p.MaxRetries, p.AllowAsync, dispatchTTL,
		acceptedTTL, status, timePtrArg(nextTrigger),
	))
	if err != nil {
		return JobDefinition{}, mapWriteError("scheduler: 创建任务定义失败", err)
	}
	return def, nil
}

// GetJobDefinition 按项目与任务键查询任务定义。
func (s *Store) GetJobDefinition(ctx context.Context, projectID, jobKey string) (JobDefinition, error) {
	if s == nil || s.pool == nil {
		return JobDefinition{}, errors.New("scheduler: 存储未初始化")
	}
	def, err := scanJobDefinition(s.pool.QueryRow(ctx, `
SELECT id, project_id, job_key, name, target_path, http_method, schedule_type,
  cron_expr, timezone, payload, max_retries, allow_async, dispatch_lease_ttl_sec,
  accepted_lease_ttl_sec, status, next_trigger_at, created_at, updated_at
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
  accepted_lease_ttl_sec, status, next_trigger_at, created_at, updated_at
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
  accepted_lease_ttl_sec, status, next_trigger_at, created_at, updated_at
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
			calculated, calcErr := NextCronOccurrence(def.CronExpr, def.Timezone, time.Now().UTC())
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
  accepted_lease_ttl_sec, status, next_trigger_at, created_at, updated_at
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
  finished_at, created_at, updated_at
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
		now = time.Now().UTC()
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
		nextTriggerAt time.Time
	}

	created := 0
	err := s.withTx(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
SELECT id, project_id, job_key, cron_expr, timezone, payload, max_retries, next_trigger_at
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
				&payloadText, &item.maxRetries, &item.nextTriggerAt,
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
			tag, insertErr := tx.Exec(ctx, `
INSERT INTO job_runs (
  run_id, project_id, job_key, idempotency_key, status, attempt, max_retries,
  scheduled_at, next_run_at, payload, trace_id, is_replay
)
VALUES ($1, $2, $3, $4, 'PENDING', 0, $5, $6, $7, $8, $9, FALSE)
ON CONFLICT (idempotency_key) DO NOTHING
`,
				runID, item.projectID, item.jobKey, idempotencyKey, item.maxRetries,
				scheduledAt, now, string(payload), observability.NewTraceID(),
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
  jr.is_replay, jr.last_http_status, jr.last_error, jr.finished_at, jr.created_at,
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
		dispatchedAt = time.Now().UTC()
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
		finishedAt = time.Now().UTC()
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
// 租约到期时间统一在 PostgreSQL 侧以 NOW() + make_interval(secs => $5) 计算，避免多节点时钟偏移。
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
		finishedAt = time.Now().UTC()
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
		finishedAt = time.Now().UTC()
	} else {
		finishedAt = finishedAt.UTC()
	}

	var result CallbackResult
	err := s.withTx(ctx, func(tx pgx.Tx) error {
		run, err := scanJobRun(tx.QueryRow(ctx, `
SELECT id, run_id, parent_run_id, project_id, job_key, idempotency_key,
  status, attempt, max_retries, scheduled_at, next_run_at, lease_until,
  callback_token_hash, payload, trace_id, is_replay, last_http_status, last_error,
  finished_at, created_at, updated_at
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

// ReclaimExpiredLeases 按默认退避策略回收到期租约，返回本次实际处理的记录数。
func (s *Store) ReclaimExpiredLeases(ctx context.Context, limit int) (int, error) {
	return s.ReclaimExpiredLeasesWithPolicy(ctx, limit, DefaultBackoffPolicy())
}

// ReclaimExpiredLeasesWithPolicy 使用指定退避策略回收 DISPATCHING 与 ACCEPTED 到期租约。
//
// 事务内通过 FOR UPDATE SKIP LOCKED 锁定候选记录，再用 UPDATE ... RETURNING 原子流转状态：
// attempt 未达上限退回 RETRY_WAIT，否则转入 DEAD，并同步将对应 job_attempts 记为 LEASE_EXPIRED。
func (s *Store) ReclaimExpiredLeasesWithPolicy(ctx context.Context, limit int, policy BackoffPolicy) (int, error) {
	if s == nil || s.pool == nil {
		return 0, errors.New("scheduler: 存储未初始化")
	}
	if limit <= 0 {
		return 0, nil
	}
	now := time.Now().UTC()
	reclaimed := 0
	err := s.withTx(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
SELECT id, run_id, parent_run_id, project_id, job_key, idempotency_key,
  status, attempt, max_retries, scheduled_at, next_run_at, lease_until,
  callback_token_hash, payload, trace_id, is_replay, last_http_status, last_error,
  finished_at, created_at, updated_at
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
			var (
				newStatus     string
				retryDelaySec *float64
				finishedAt    *time.Time
				errorReason   string
			)
			if run.Attempt < run.MaxRetries {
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
				errorReason = fmt.Sprintf("租约超时且已达最大尝试次数（%s）", run.Status)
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
			reclaimed++
		}
		return nil
	})
	if err != nil {
		return 0, err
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
		scheduledAt = time.Now().UTC()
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

	run, err := scanJobRun(s.pool.QueryRow(ctx, `
INSERT INTO job_runs (
  run_id, parent_run_id, project_id, job_key, idempotency_key, status, attempt,
  max_retries, scheduled_at, next_run_at, payload, trace_id, is_replay
)
VALUES ($1, $2, $3, $4, $5, 'PENDING', 0, $6, $7, $7, $8, $9, $10)
RETURNING id, run_id, parent_run_id, project_id, job_key, idempotency_key,
  status, attempt, max_retries, scheduled_at, next_run_at, lease_until,
  callback_token_hash, payload, trace_id, is_replay, last_http_status, last_error,
  finished_at, created_at, updated_at
`,
		runID, stringPtrArg(p.ParentRunID), p.ProjectID, p.JobKey, idempotencyKey,
		def.MaxRetries, scheduledAt, string(payload), traceID, p.IsReplay,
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
  finished_at, created_at, updated_at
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

		replayed, err = scanJobRun(tx.QueryRow(ctx, `
INSERT INTO job_runs (
  run_id, parent_run_id, project_id, job_key, idempotency_key, status, attempt,
  max_retries, scheduled_at, next_run_at, payload, trace_id, is_replay
)
VALUES ($1, $2, $3, $4, $5, 'PENDING', 0, $6, NOW(), NOW(), $7, $8, TRUE)
RETURNING id, run_id, parent_run_id, project_id, job_key, idempotency_key,
  status, attempt, max_retries, scheduled_at, next_run_at, lease_until,
  callback_token_hash, payload, trace_id, is_replay, last_http_status, last_error,
  finished_at, created_at, updated_at
`, newRunID, original.RunID, original.ProjectID, original.JobKey, idempotencyKey,
			original.MaxRetries, string(payload), traceID))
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

// GetRunByRunID 按 run_id 查询单条执行记录。
func (s *Store) GetRunByRunID(ctx context.Context, runID string) (JobRun, error) {
	if s == nil || s.pool == nil {
		return JobRun{}, errors.New("scheduler: 存储未初始化")
	}
	run, err := scanJobRun(s.pool.QueryRow(ctx, `
SELECT id, run_id, parent_run_id, project_id, job_key, idempotency_key,
  status, attempt, max_retries, scheduled_at, next_run_at, lease_until,
  callback_token_hash, payload, trace_id, is_replay, last_http_status, last_error,
  finished_at, created_at, updated_at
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

func timePtrArg(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UTC()
}

func stringPtrArg(s *string) any {
	if s == nil {
		return nil
	}
	return *s
}
