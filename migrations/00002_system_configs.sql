-- +goose Up
-- =============================================================================
-- 通用运行时动态配置表 system_configs（按模块分 Key 存储 JSONB 文档）。
-- 敏感凭证（如全局钉钉机器人 Webhook/Secret）由环境变量注入；本表仅承载允许
-- 运行时热生效的非敏感业务策略（如告警策略与聚合退避参数、后续 IP 白名单等）。
-- =============================================================================

CREATE TABLE system_configs (
  config_key  TEXT PRIMARY KEY,
  value       JSONB NOT NULL DEFAULT '{}'::jsonb,
  description TEXT NOT NULL DEFAULT '',
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 从既有 alert_settings 迁移告警开关策略至 system_configs['alert.policy']，
-- 并初始化告警聚合与指数退避默认参数。
INSERT INTO system_configs (config_key, value, description, updated_at)
SELECT
  'alert.policy',
  jsonb_build_object(
    'enabled', s.enabled,
    'notify_on_dead', s.notify_on_dead,
    'notify_on_lease_expired', s.notify_on_lease_expired,
    'notify_on_consecutive_fail', s.notify_on_consecutive_fail,
    'notify_on_db_error', TRUE,
    'agg_enabled', TRUE,
    'agg_window_sec', 15,
    'backoff_base_sec', 60,
    'backoff_max_sec', 1800,
    'backoff_reset_sec', 1800
  ),
  '全局告警开关、聚合窗口与指数退避策略配置',
  s.updated_at
FROM alert_settings s
WHERE s.id = 1
ON CONFLICT (config_key) DO NOTHING;

-- 若 alert_settings 无初始行，则写入一套安全默认值。
INSERT INTO system_configs (config_key, value, description)
VALUES (
  'alert.policy',
  '{
    "enabled": true,
    "notify_on_dead": true,
    "notify_on_lease_expired": true,
    "notify_on_consecutive_fail": true,
    "notify_on_db_error": true,
    "agg_enabled": true,
    "agg_window_sec": 15,
    "backoff_base_sec": 60,
    "backoff_max_sec": 1800,
    "backoff_reset_sec": 1800
  }'::jsonb,
  '全局告警开关、聚合窗口与指数退避策略配置'
)
ON CONFLICT (config_key) DO NOTHING;

-- +goose Down
DROP TABLE IF EXISTS system_configs;
