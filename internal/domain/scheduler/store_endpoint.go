package scheduler

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
)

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
