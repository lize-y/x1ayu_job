-- +goose Up
-- =============================================================================
-- 下线数据库动态菜单表（menus / role_menus），改为代码静态权限目录 + role_permissions。
-- 超级管理员（super_admin）在代码层自动拥有全部权限；其余角色通过 role_permissions
-- 绑定具体 perm_code。
-- =============================================================================

CREATE TABLE role_permissions (
  role_id    BIGINT NOT NULL REFERENCES roles (id) ON DELETE CASCADE,
  perm_code  TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (role_id, perm_code)
);

CREATE INDEX idx_role_permissions_perm_code ON role_permissions (perm_code);

-- 将历史 role_menus 中绑定的有效权限码迁移到 role_permissions（剔除已下线的 menu:*）。
INSERT INTO role_permissions (role_id, perm_code)
SELECT DISTINCT rm.role_id, m.perm_code
FROM role_menus rm
JOIN menus m ON m.id = rm.menu_id
WHERE m.status = 'ACTIVE'
  AND m.perm_code NOT IN ('menu:read', 'menu:write')
ON CONFLICT (role_id, perm_code) DO NOTHING;

DROP TABLE IF EXISTS role_menus;
DROP TABLE IF EXISTS menus;

-- +goose Down
CREATE TABLE menus (
  id BIGSERIAL PRIMARY KEY,
  parent_id BIGINT REFERENCES menus (id) ON DELETE SET NULL,
  name TEXT NOT NULL,
  type TEXT NOT NULL CHECK (type IN ('MENU', 'BUTTON')),
  perm_code TEXT NOT NULL UNIQUE,
  path TEXT NOT NULL DEFAULT '',
  sort_order INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'DISABLED')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE role_menus (
  role_id BIGINT NOT NULL REFERENCES roles (id) ON DELETE CASCADE,
  menu_id BIGINT NOT NULL REFERENCES menus (id) ON DELETE CASCADE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (role_id, menu_id)
);

DROP TABLE IF EXISTS role_permissions;
