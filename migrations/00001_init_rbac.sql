-- +goose Up
CREATE TABLE users (
  id BIGSERIAL PRIMARY KEY,
  username TEXT NOT NULL UNIQUE,
  password_hash TEXT NOT NULL,
  display_name TEXT NOT NULL DEFAULT '',
  status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'DISABLED')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE roles (
  id BIGSERIAL PRIMARY KEY,
  code TEXT NOT NULL UNIQUE,
  name TEXT NOT NULL,
  description TEXT NOT NULL DEFAULT '',
  status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'DISABLED')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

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

CREATE INDEX idx_menus_parent_id ON menus (parent_id);
CREATE INDEX idx_menus_sort_order ON menus (sort_order, id);

CREATE TABLE user_roles (
  user_id BIGINT NOT NULL REFERENCES users (id) ON DELETE CASCADE,
  role_id BIGINT NOT NULL REFERENCES roles (id) ON DELETE CASCADE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (user_id, role_id)
);

CREATE TABLE role_menus (
  role_id BIGINT NOT NULL REFERENCES roles (id) ON DELETE CASCADE,
  menu_id BIGINT NOT NULL REFERENCES menus (id) ON DELETE CASCADE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (role_id, menu_id)
);

CREATE TABLE user_sessions (
  id BIGSERIAL PRIMARY KEY,
  user_id BIGINT NOT NULL REFERENCES users (id) ON DELETE CASCADE,
  token_hash TEXT NOT NULL UNIQUE,
  csrf_token TEXT NOT NULL,
  expires_at TIMESTAMPTZ NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_user_sessions_user_id ON user_sessions (user_id);
CREATE INDEX idx_user_sessions_expires_at ON user_sessions (expires_at);

CREATE TABLE audit_logs (
  id BIGSERIAL PRIMARY KEY,
  actor_user_id BIGINT REFERENCES users (id) ON DELETE SET NULL,
  actor_username TEXT NOT NULL DEFAULT '',
  action TEXT NOT NULL,
  target_type TEXT NOT NULL,
  target_id TEXT NOT NULL DEFAULT '',
  detail JSONB NOT NULL DEFAULT '{}'::jsonb,
  trace_id TEXT NOT NULL DEFAULT '',
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_audit_logs_created_at ON audit_logs (created_at DESC);
CREATE INDEX idx_audit_logs_actor_user_id ON audit_logs (actor_user_id);
CREATE INDEX idx_audit_logs_action ON audit_logs (action);

-- 预置默认菜单与按钮权限码。
INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
VALUES (NULL, '系统管理', 'MENU', 'system:manage', '/', 0, 'ACTIVE')
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '用户管理', 'MENU', 'user:read', '/users', 10, 'ACTIVE'
FROM menus
WHERE perm_code = 'system:manage'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '创建/编辑用户', 'BUTTON', 'user:write', '', 11, 'ACTIVE'
FROM menus
WHERE perm_code = 'user:read'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '角色管理', 'MENU', 'role:read', '/roles', 20, 'ACTIVE'
FROM menus
WHERE perm_code = 'system:manage'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '创建/编辑角色', 'BUTTON', 'role:write', '', 21, 'ACTIVE'
FROM menus
WHERE perm_code = 'role:read'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '菜单权限', 'MENU', 'menu:read', '/menus', 30, 'ACTIVE'
FROM menus
WHERE perm_code = 'system:manage'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '创建/编辑菜单', 'BUTTON', 'menu:write', '', 31, 'ACTIVE'
FROM menus
WHERE perm_code = 'menu:read'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '查看审计日志', 'BUTTON', 'audit:read', '', 40, 'ACTIVE'
FROM menus
WHERE perm_code = 'system:manage'
ON CONFLICT (perm_code) DO NOTHING;

-- 预置超级管理员角色并绑定全部默认菜单与按钮权限。
INSERT INTO roles (code, name, description, status)
VALUES ('super_admin', '超级管理员', '拥有系统全部菜单与按钮权限', 'ACTIVE')
ON CONFLICT (code) DO NOTHING;

INSERT INTO role_menus (role_id, menu_id)
SELECT r.id, m.id
FROM roles r
CROSS JOIN menus m
WHERE r.code = 'super_admin'
ON CONFLICT (role_id, menu_id) DO NOTHING;

-- +goose Down
DROP TABLE IF EXISTS audit_logs;
DROP TABLE IF EXISTS user_sessions;
DROP TABLE IF EXISTS role_menus;
DROP TABLE IF EXISTS user_roles;
DROP TABLE IF EXISTS menus;
DROP TABLE IF EXISTS roles;
DROP TABLE IF EXISTS users;
