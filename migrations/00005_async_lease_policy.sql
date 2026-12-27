-- +goose Up
-- 异步回调超时策略：DEAD 表示回调超时直接转入死信并告警，不自动起新 attempt；RETRY 表示按 attempt < max_retries 退回重试。
ALTER TABLE job_definitions
  ADD COLUMN accepted_expire_policy TEXT NOT NULL DEFAULT 'DEAD'
    CHECK (accepted_expire_policy IN ('DEAD', 'RETRY'));

-- job_runs 在创建实例时快照任务定义的 accepted_expire_policy，确保后续修改定义不影响在途实例；
-- accepted_at 在进入 ACCEPTED 时由 PostgreSQL NOW() 写入，用于心跳续租的总存活时长上限控制。
ALTER TABLE job_runs
  ADD COLUMN accepted_expire_policy TEXT NOT NULL DEFAULT 'DEAD'
    CHECK (accepted_expire_policy IN ('DEAD', 'RETRY')),
  ADD COLUMN accepted_at TIMESTAMPTZ NULL;

-- +goose Down
ALTER TABLE job_runs
  DROP COLUMN IF EXISTS accepted_at,
  DROP COLUMN IF EXISTS accepted_expire_policy;

ALTER TABLE job_definitions
  DROP COLUMN IF EXISTS accepted_expire_policy;
