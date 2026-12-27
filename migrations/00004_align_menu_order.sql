-- +goose Up
-- 对齐菜单权限树排序与分组，确保与左侧导航栏一致：调度中心在前，系统管理在后，父分组无独立路由路径。
UPDATE menus
SET sort_order = 10, path = '', updated_at = NOW()
WHERE perm_code = 'scheduler:manage';

UPDATE menus
SET sort_order = 200, path = '', updated_at = NOW()
WHERE perm_code = 'system:manage';

UPDATE menus
SET parent_id = (SELECT id FROM menus WHERE perm_code = 'system:manage'),
    sort_order = 40,
    updated_at = NOW()
WHERE perm_code = 'alert:read';

UPDATE menus
SET parent_id = (SELECT id FROM menus WHERE perm_code = 'alert:read'),
    sort_order = 41,
    updated_at = NOW()
WHERE perm_code = 'alert:write';

UPDATE menus
SET parent_id = (SELECT id FROM menus WHERE perm_code = 'system:manage'),
    name = '审计日志',
    type = 'MENU',
    path = '/audit',
    sort_order = 50,
    updated_at = NOW()
WHERE perm_code = 'audit:read';

-- +goose Down
UPDATE menus
SET sort_order = 100, path = '/scheduler', updated_at = NOW()
WHERE perm_code = 'scheduler:manage';

UPDATE menus
SET sort_order = 0, path = '/', updated_at = NOW()
WHERE perm_code = 'system:manage';
