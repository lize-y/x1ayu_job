-- +goose Up
-- 全局钉钉告警配置为单例表，仅允许存在 id = 1 的一行。
CREATE TABLE alert_settings (
  id SMALLINT PRIMARY KEY CHECK (id = 1),
  enabled BOOLEAN NOT NULL DEFAULT TRUE,
  webhook_url TEXT NOT NULL DEFAULT '',
  secret TEXT NOT NULL DEFAULT '',
  notify_on_dead BOOLEAN NOT NULL DEFAULT TRUE,
  notify_on_lease_expired BOOLEAN NOT NULL DEFAULT TRUE,
  notify_on_consecutive_fail BOOLEAN NOT NULL DEFAULT TRUE,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 初始化默认全局配置行，未配置 Webhook 时由 Worker 安全降级为跳过告警。
INSERT INTO alert_settings (id, enabled, webhook_url, secret, notify_on_dead, notify_on_lease_expired, notify_on_consecutive_fail)
VALUES (1, TRUE, '', '', TRUE, TRUE, TRUE)
ON CONFLICT (id) DO NOTHING;

-- 接入点级告警覆盖配置：GLOBAL 跟随全局，CUSTOM 使用专属机器人，DISABLED 关闭告警。
ALTER TABLE project_endpoints
  ADD COLUMN alert_mode VARCHAR(16) NOT NULL DEFAULT 'GLOBAL'
    CHECK (alert_mode IN ('GLOBAL', 'CUSTOM', 'DISABLED')),
  ADD COLUMN alert_webhook_url TEXT NOT NULL DEFAULT '',
  ADD COLUMN alert_secret TEXT NOT NULL DEFAULT '';

-- 调整根分组排序与路径，与左侧导航栏一致：调度中心在前，系统管理在后，父分组无独立页面路径。
UPDATE menus
SET sort_order = 10, path = '', updated_at = NOW()
WHERE perm_code = 'scheduler:manage';

UPDATE menus
SET sort_order = 200, path = '', updated_at = NOW()
WHERE perm_code = 'system:manage';

-- 预置告警配置菜单与按钮权限，并挂载到系统管理分组。
INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '告警配置', 'MENU', 'alert:read', '/alerts', 40, 'ACTIVE'
FROM menus
WHERE perm_code = 'system:manage'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '编辑告警配置', 'BUTTON', 'alert:write', '', 41, 'ACTIVE'
FROM menus
WHERE perm_code = 'alert:read'
ON CONFLICT (perm_code) DO NOTHING;

-- 审计日志升级为独立菜单页面，排在告警配置之后；若历史迁移已插入 BUTTON 占位则原地升级。
INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '审计日志', 'MENU', 'audit:read', '/audit', 50, 'ACTIVE'
FROM menus
WHERE perm_code = 'system:manage'
ON CONFLICT (perm_code) DO NOTHING;

UPDATE menus
SET parent_id = (SELECT id FROM menus WHERE perm_code = 'system:manage'),
    name = '审计日志',
    type = 'MENU',
    path = '/audit',
    sort_order = 50,
    status = 'ACTIVE',
    updated_at = NOW()
WHERE perm_code = 'audit:read'
  AND (type <> 'MENU' OR path <> '/audit' OR sort_order <> 50);

-- 幂等绑定新增权限到 super_admin 角色。
INSERT INTO role_menus (role_id, menu_id)
SELECT r.id, m.id
FROM roles r
CROSS JOIN menus m
WHERE r.code = 'super_admin'
  AND m.perm_code IN ('alert:read', 'alert:write', 'audit:read')
ON CONFLICT (role_id, menu_id) DO NOTHING;

-- +goose Down
DELETE FROM role_menus
WHERE menu_id IN (
  SELECT id FROM menus WHERE perm_code IN ('alert:read', 'alert:write')
);

DELETE FROM menus
WHERE perm_code IN ('alert:read', 'alert:write');

UPDATE menus
SET parent_id = (SELECT id FROM menus WHERE perm_code = 'system:manage'),
    name = '查看审计日志',
    type = 'BUTTON',
    path = '',
    sort_order = 40,
    status = 'ACTIVE',
    updated_at = NOW()
WHERE perm_code = 'audit:read';

ALTER TABLE project_endpoints
  DROP COLUMN IF EXISTS alert_secret,
  DROP COLUMN IF EXISTS alert_webhook_url,
  DROP COLUMN IF EXISTS alert_mode;

DROP TABLE IF EXISTS alert_settings;
