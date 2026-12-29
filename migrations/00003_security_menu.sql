-- +goose Up
-- =============================================================================
-- 在系统管理分组下新增「安全配置（IP 白名单）」菜单与按钮权限，并初始化
-- system_configs['security.ip_allowlist'] 默认策略（默认关闭，不阻断现有流量）。
-- =============================================================================

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '安全配置', 'MENU', 'security:read', '/security', 45, 'ACTIVE'
FROM menus WHERE perm_code = 'system:manage'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '编辑安全配置', 'BUTTON', 'security:write', '', 46, 'ACTIVE'
FROM menus WHERE perm_code = 'security:read'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO role_menus (role_id, menu_id)
SELECT r.id, m.id
FROM roles r
JOIN menus m ON m.perm_code IN ('security:read', 'security:write')
WHERE r.code = 'super_admin'
ON CONFLICT (role_id, menu_id) DO NOTHING;

INSERT INTO system_configs (config_key, value, description)
VALUES (
  'security.ip_allowlist',
  '{
    "admin_enabled": false,
    "admin_cidrs": [],
    "metrics_enabled": false,
    "metrics_cidrs": []
  }'::jsonb,
  '管理台与 /metrics 访问 IP/CIDR 白名单配置'
)
ON CONFLICT (config_key) DO NOTHING;

-- +goose Down
DELETE FROM system_configs WHERE config_key = 'security.ip_allowlist';
DELETE FROM menus WHERE perm_code IN ('security:write', 'security:read');
