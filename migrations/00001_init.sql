-- +goose Up
-- =============================================================================
-- x1ayu_job v0.1.0 基线业务表迁移（RBAC、审计、调度核心双表与告警配置）
-- River 内部队列表由 rivermigrate 独立管理。
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 1. RBAC 用户、角色、菜单/按钮权限、会话与审计日志
-- -----------------------------------------------------------------------------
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

-- -----------------------------------------------------------------------------
-- 2. 调度核心表（接入点、任务定义、执行实例 job_runs 与投递明细 job_attempts）
-- -----------------------------------------------------------------------------
CREATE TABLE project_endpoints (
  id BIGSERIAL PRIMARY KEY,
  project_id TEXT NOT NULL UNIQUE,
  name TEXT NOT NULL,
  base_url TEXT NOT NULL,
  active_key_id TEXT NOT NULL,
  active_secret TEXT NOT NULL,
  secondary_key_id TEXT NOT NULL DEFAULT '',
  secondary_secret TEXT NOT NULL DEFAULT '',
  http_timeout_ms INTEGER NOT NULL DEFAULT 5000 CHECK (http_timeout_ms > 0),
  status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'DISABLED')),
  -- 接入点级告警覆盖配置：GLOBAL 跟随全局，CUSTOM 使用专属机器人，DISABLED 关闭告警。
  alert_mode VARCHAR(16) NOT NULL DEFAULT 'GLOBAL'
    CHECK (alert_mode IN ('GLOBAL', 'CUSTOM', 'DISABLED')),
  alert_webhook_url TEXT NOT NULL DEFAULT '',
  alert_secret TEXT NOT NULL DEFAULT '',
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE job_definitions (
  id BIGSERIAL PRIMARY KEY,
  project_id TEXT NOT NULL REFERENCES project_endpoints (project_id) ON DELETE CASCADE ON UPDATE CASCADE,
  job_key TEXT NOT NULL,
  name TEXT NOT NULL,
  target_path TEXT NOT NULL,
  http_method TEXT NOT NULL DEFAULT 'POST' CHECK (http_method IN ('POST', 'PUT')),
  schedule_type TEXT NOT NULL DEFAULT 'CRON' CHECK (schedule_type IN ('CRON', 'MANUAL')),
  cron_expr TEXT NOT NULL DEFAULT '',
  timezone TEXT NOT NULL DEFAULT 'UTC',
  payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  max_retries INTEGER NOT NULL DEFAULT 3 CHECK (max_retries >= 0),
  allow_async BOOLEAN NOT NULL DEFAULT FALSE,
  dispatch_lease_ttl_sec INTEGER NOT NULL DEFAULT 60 CHECK (dispatch_lease_ttl_sec > 0),
  accepted_lease_ttl_sec INTEGER NOT NULL DEFAULT 300 CHECK (accepted_lease_ttl_sec > 0),
  -- 异步回调超时策略：DEAD 表示超时直接转入死信并告警，不自动起新 attempt；RETRY 表示按 max_retries 退回重试。
  accepted_expire_policy TEXT NOT NULL DEFAULT 'DEAD'
    CHECK (accepted_expire_policy IN ('DEAD', 'RETRY')),
  status TEXT NOT NULL DEFAULT 'ENABLED' CHECK (status IN ('ENABLED', 'DISABLED')),
  next_trigger_at TIMESTAMPTZ NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (project_id, job_key)
);

CREATE INDEX idx_job_definitions_next_trigger_at ON job_definitions (next_trigger_at);

CREATE TABLE job_runs (
  id BIGSERIAL PRIMARY KEY,
  run_id TEXT NOT NULL UNIQUE,
  parent_run_id TEXT NULL,
  project_id TEXT NOT NULL REFERENCES project_endpoints (project_id) ON DELETE CASCADE ON UPDATE CASCADE,
  job_key TEXT NOT NULL,
  idempotency_key TEXT NOT NULL UNIQUE,
  status TEXT NOT NULL DEFAULT 'PENDING'
    CHECK (status IN ('PENDING', 'RETRY_WAIT', 'DISPATCHING', 'ACCEPTED', 'SUCCEEDED', 'DEAD', 'CANCELED')),
  attempt INTEGER NOT NULL DEFAULT 0 CHECK (attempt >= 0),
  max_retries INTEGER NOT NULL DEFAULT 3 CHECK (max_retries >= 0),
  scheduled_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  next_run_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  lease_until TIMESTAMPTZ NULL,
  callback_token_hash TEXT NOT NULL DEFAULT '',
  payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  trace_id TEXT NOT NULL DEFAULT '',
  is_replay BOOLEAN NOT NULL DEFAULT FALSE,
  last_http_status INTEGER NULL,
  last_error TEXT NOT NULL DEFAULT '',
  finished_at TIMESTAMPTZ NULL,
  -- 创建实例时快照任务定义的 accepted_expire_policy；accepted_at 用于心跳续租总存活时长上限控制。
  accepted_expire_policy TEXT NOT NULL DEFAULT 'DEAD'
    CHECK (accepted_expire_policy IN ('DEAD', 'RETRY')),
  accepted_at TIMESTAMPTZ NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_job_runs_status_next_run_at ON job_runs (status, next_run_at);
CREATE INDEX idx_job_runs_status_lease_until ON job_runs (status, lease_until);

CREATE TABLE job_attempts (
  id BIGSERIAL PRIMARY KEY,
  run_id TEXT NOT NULL REFERENCES job_runs (run_id) ON DELETE CASCADE ON UPDATE CASCADE,
  attempt INTEGER NOT NULL CHECK (attempt > 0),
  outcome TEXT NOT NULL DEFAULT 'SENT'
    CHECK (outcome IN ('SENT', 'ACCEPTED_202', 'SUCCEEDED', 'RETRYABLE_ERR', 'PERMANENT_ERR', 'LEASE_EXPIRED')),
  http_status INTEGER NOT NULL DEFAULT 0,
  duration_ms BIGINT NOT NULL DEFAULT 0 CHECK (duration_ms >= 0),
  response_summary TEXT NOT NULL DEFAULT '',
  error_message TEXT NOT NULL DEFAULT '',
  dispatched_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  callback_at TIMESTAMPTZ NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (run_id, attempt)
);

-- -----------------------------------------------------------------------------
-- 3. 全局异常告警配置（单例表，仅允许 id = 1）
-- -----------------------------------------------------------------------------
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

INSERT INTO alert_settings (
  id, enabled, webhook_url, secret, notify_on_dead, notify_on_lease_expired, notify_on_consecutive_fail
)
VALUES (1, TRUE, '', '', TRUE, TRUE, TRUE)
ON CONFLICT (id) DO NOTHING;

-- -----------------------------------------------------------------------------
-- 4. 默认菜单权限树与超级管理员角色种子数据（与左侧导航栏顺序一致）
-- -----------------------------------------------------------------------------

-- 调度中心分组（sort_order = 10，父分组无独立路由）
INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
VALUES (NULL, '调度中心', 'MENU', 'scheduler:manage', '', 10, 'ACTIVE')
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '接入点管理', 'MENU', 'endpoint:read', '/endpoints', 110, 'ACTIVE'
FROM menus WHERE perm_code = 'scheduler:manage'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '创建/编辑接入点', 'BUTTON', 'endpoint:write', '', 111, 'ACTIVE'
FROM menus WHERE perm_code = 'endpoint:read'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '任务定义', 'MENU', 'job:read', '/jobs', 120, 'ACTIVE'
FROM menus WHERE perm_code = 'scheduler:manage'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '创建/编辑任务', 'BUTTON', 'job:write', '', 121, 'ACTIVE'
FROM menus WHERE perm_code = 'job:read'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '手动触发任务', 'BUTTON', 'job:trigger', '', 122, 'ACTIVE'
FROM menus WHERE perm_code = 'job:read'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '执行记录', 'MENU', 'run:read', '/runs', 130, 'ACTIVE'
FROM menus WHERE perm_code = 'scheduler:manage'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '死信重放', 'BUTTON', 'run:replay', '', 131, 'ACTIVE'
FROM menus WHERE perm_code = 'run:read'
ON CONFLICT (perm_code) DO NOTHING;

-- 系统管理分组（sort_order = 200，父分组无独立路由）
INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
VALUES (NULL, '系统管理', 'MENU', 'system:manage', '', 200, 'ACTIVE')
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '用户管理', 'MENU', 'user:read', '/users', 10, 'ACTIVE'
FROM menus WHERE perm_code = 'system:manage'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '创建/编辑用户', 'BUTTON', 'user:write', '', 11, 'ACTIVE'
FROM menus WHERE perm_code = 'user:read'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '角色管理', 'MENU', 'role:read', '/roles', 20, 'ACTIVE'
FROM menus WHERE perm_code = 'system:manage'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '创建/编辑角色', 'BUTTON', 'role:write', '', 21, 'ACTIVE'
FROM menus WHERE perm_code = 'role:read'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '菜单权限', 'MENU', 'menu:read', '/menus', 30, 'ACTIVE'
FROM menus WHERE perm_code = 'system:manage'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '创建/编辑菜单', 'BUTTON', 'menu:write', '', 31, 'ACTIVE'
FROM menus WHERE perm_code = 'menu:read'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '告警配置', 'MENU', 'alert:read', '/alerts', 40, 'ACTIVE'
FROM menus WHERE perm_code = 'system:manage'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '编辑告警配置', 'BUTTON', 'alert:write', '', 41, 'ACTIVE'
FROM menus WHERE perm_code = 'alert:read'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '审计日志', 'MENU', 'audit:read', '/audit', 50, 'ACTIVE'
FROM menus WHERE perm_code = 'system:manage'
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
DROP TABLE IF EXISTS alert_settings;
DROP TABLE IF EXISTS job_attempts;
DROP TABLE IF EXISTS job_runs;
DROP TABLE IF EXISTS job_definitions;
DROP TABLE IF EXISTS project_endpoints;
DROP TABLE IF EXISTS audit_logs;
DROP TABLE IF EXISTS user_sessions;
DROP TABLE IF EXISTS role_menus;
DROP TABLE IF EXISTS user_roles;
DROP TABLE IF EXISTS menus;
DROP TABLE IF EXISTS roles;
DROP TABLE IF EXISTS users;
