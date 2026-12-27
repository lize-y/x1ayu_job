---
name: x1ayu-job-sql-river
description: >-
  在 x1ayu_job 中编写或修改 PostgreSQL 迁移脚本、job_runs 状态机 SQL（抢占、流转、回调防乱序、租约回收）
  以及 River InsertTx 事务型异步任务与 Worker 时使用。
---

# PostgreSQL 状态机与 River 事务队列工作流

## 权威参考文档
- 表结构与阶段范围：[docs/roadmap.md](../../../docs/roadmap.md)
- SQL 与 River 规范：[docs/style-guide.md](../../../docs/style-guide.md)
- 状态码与回调语义：[docs/contract.md](../../../docs/contract.md)

## 强制执行步骤

1. **数据库迁移（`migrations/`，使用 `goose`）**：
   - 统一使用 `pressly/goose/v3`，纯 SQL 迁移文件命名为 `00001_<description>.sql`（包含 `-- +goose Up` 与 `-- +goose Down`），必要时支持 Go 迁移；支持 CLI 独立运行与服务启动按需校验/执行。
   - 所有时间列必须使用 `TIMESTAMPTZ`，状态列使用显式 `CHECK` 约束。
   - 严禁手写 River 内部队列表，统一交由 `rivermigrate` 管理。

2. **显式状态机 SQL（`internal/domain/scheduler/`）**：
   - **任务抢占**：使用 `WITH cte AS (SELECT id FROM job_runs WHERE ... ORDER BY next_run_at LIMIT $1 FOR UPDATE SKIP LOCKED) UPDATE job_runs SET status = 'DISPATCHING', attempt = attempt + 1, lease_until = ... FROM cte WHERE job_runs.id = cte.id RETURNING ...`。
   - **回调更新**：条件必须包含 `WHERE run_id = $1 AND project_id = $2 AND attempt = $3 AND status = 'ACCEPTED'`。若影响行数为 0，需查询当前记录以区分过期 `attempt`/已终态（幂等返回 `200`）与记录不存在（返回 `404`）。
   - **租约回收**：同时扫描 `DISPATCHING` 与 `ACCEPTED` 阶段中 `lease_until <= NOW()` 的记录；若 `attempt < max_retries`，按指数退避 + Jitter 转入 `RETRY_WAIT`，否则转入 `DEAD`，同时将超时对应的 `job_attempts.outcome` 标记为 `LEASE_EXPIRED`。

3. **River 同事务入队（`internal/platform/queue/` 与 `internal/domain/alert/`）**：
   - 当事务将 `job_runs` 推进至 `DEAD` 或触发领域事件时，必须在**同一个 `pgx.Tx`** 中调用 `riverClient.InsertTx(ctx, tx, args, opts)`。
   - 在 River `JobArgs` 中完整透传 `trace_id`、`project_id`、`job_key`、`run_id`、`attempt`。
   - 严禁在关键状态事务提交之后再异步入队。

4. **验证要求**：
   - 使用 `TEST_DATABASE_URL` 编写 PostgreSQL 集成测试，覆盖：
     - 多 goroutine 并发抢占（零重复抢占）。
     - 过期 `attempt` 回调被安全拦截，不覆盖最新状态。
     - 数据库事务回滚时，验证 River 任务不会入队。
   - 执行 `make check`（`go vet`、`golangci-lint`、`go test -race`）。
