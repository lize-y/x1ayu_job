-- +goose Up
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

-- 预置调度中心菜单与按钮权限码。
INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
VALUES (NULL, '调度中心', 'MENU', 'scheduler:manage', '/scheduler', 100, 'ACTIVE')
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '接入点管理', 'MENU', 'endpoint:read', '/endpoints', 110, 'ACTIVE'
FROM menus
WHERE perm_code = 'scheduler:manage'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '创建/编辑接入点', 'BUTTON', 'endpoint:write', '', 111, 'ACTIVE'
FROM menus
WHERE perm_code = 'endpoint:read'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '任务定义', 'MENU', 'job:read', '/jobs', 120, 'ACTIVE'
FROM menus
WHERE perm_code = 'scheduler:manage'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '创建/编辑任务', 'BUTTON', 'job:write', '', 121, 'ACTIVE'
FROM menus
WHERE perm_code = 'job:read'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '手动触发任务', 'BUTTON', 'job:trigger', '', 122, 'ACTIVE'
FROM menus
WHERE perm_code = 'job:read'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '执行记录', 'MENU', 'run:read', '/runs', 130, 'ACTIVE'
FROM menus
WHERE perm_code = 'scheduler:manage'
ON CONFLICT (perm_code) DO NOTHING;

INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
SELECT id, '死信重放', 'BUTTON', 'run:replay', '', 131, 'ACTIVE'
FROM menus
WHERE perm_code = 'run:read'
ON CONFLICT (perm_code) DO NOTHING;

-- 幂等绑定新权限到 super_admin 角色。
INSERT INTO roles (code, name, description, status)
VALUES ('super_admin', '超级管理员', '拥有系统全部菜单与按钮权限', 'ACTIVE')
ON CONFLICT (code) DO NOTHING;

INSERT INTO role_menus (role_id, menu_id)
SELECT r.id, m.id
FROM roles r
CROSS JOIN menus m
WHERE r.code = 'super_admin'
  AND m.perm_code IN (
    'scheduler:manage',
    'endpoint:read',
    'endpoint:write',
    'job:read',
    'job:write',
    'job:trigger',
    'run:read',
    'run:replay'
  )
ON CONFLICT (role_id, menu_id) DO NOTHING;

-- +goose Down
DELETE FROM role_menus
WHERE menu_id IN (
  SELECT id FROM menus WHERE perm_code IN (
    'scheduler:manage',
    'endpoint:read',
    'endpoint:write',
    'job:read',
    'job:write',
    'job:trigger',
    'run:read',
    'run:replay'
  )
);

DELETE FROM menus
WHERE perm_code IN (
  'scheduler:manage',
  'endpoint:read',
  'endpoint:write',
  'job:read',
  'job:write',
  'job:trigger',
  'run:read',
  'run:replay'
);

DROP TABLE IF EXISTS job_attempts;
DROP TABLE IF EXISTS job_runs;
DROP TABLE IF EXISTS job_definitions;
DROP TABLE IF EXISTS project_endpoints;
