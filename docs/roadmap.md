# x1ayu_job 演进计划路线图（Roadmap）

本文档定义 `x1ayu_job` 从工程底座到可演示、可量化复盘的完整演进路线。原则：**先定规范与契约，再跑通最小闭环，再加固故障边界，最后做可观测性与演练收口**。

---

## 阶段总览

| 阶段 | 周期估算 | 核心目标 | 关键产出 |
| :--- | :--- | :--- | :--- |
| **Phase 0：工程底座与规范** | Day 0.5 | 统一风格、锁死门禁、定好契约与路线图 | 规范文档、CI/CD、Git Hooks、`contract.md` |
| **Phase 1：MVP 闭环** | 3~4 天 | 单机可跑、能下发、能防并发双发、能留痕 | PG 5 张业务表 DDL、状态机与抢占 SQL、调度闭环、Mock 网关、最小 htmx 管理台 |
| **Phase 2：可靠性与边界加固** | 4~5 天 | 扛住断网、慢响应、假死、乱序回调与死信重放 | `202` 异步回调、两阶段租约回收、River `InsertTx` 事务队列、双 Key 轮换、htmx 死信重放与审计 |
| **Phase 3：可观测性与压测收口** | 3~4 天 | 可量化指标、故障演练沉淀、简历/演示收口 | TraceID 全链路、Prometheus 指标与面板、3 组故障演练报告 |

---

## Phase 0：工程底座与规范（已完成）

**目标**：在不写业务代码前，把工程质量门禁、数据库选型（PostgreSQL 16）、编码规范与接口契约一次定死，避免中途返工。

### 任务清单
- [x] 确定技术栈：htmx + Go 1.26 + PostgreSQL 16 + goose + River（零 Redis、单库事务内入队）。
- [x] 建立工程治理与强约束：`AGENTS.md`、`.agents/skills/`（按需项目 Skill）。
- [x] 建立本地门禁：`.golangci.yml`（v2）、`.editorconfig`、`Makefile`、`.githooks/pre-commit`、`.githooks/commit-msg`。
- [x] 建立 CI/CD：`.github/workflows/ci.yml`（含 PostgreSQL 16 测试服务）、`.github/workflows/release.yml`、PR 模板。
- [x] 编写 `docs/style-guide.md`（基于 GoCN《Google Go 编程风格指南》）。
- [x] 编写 `docs/roadmap.md`（本路线图）。
- [x] 编写 `docs/contract.md`（HTTP 触发/回调契约、状态码语义与 HMAC 签名规则）。

### 验收标准（DoD）
- `golangci-lint config verify` 通过。
- `make setup-hooks && make check` 本地可执行通过。
- 文档与 CI 配置无缺失，推送 GitHub 后 CI 绿灯通过。

---

## Phase 1：MVP 闭环（约 3~4 天）——能调通、能防重

**目标**：完成“注册接入点 → 创建任务 → 定时/手动触发 → HTTP 下发 → 落库留痕”的端到端最小闭环，并确保多实例并发不双发。

### 里程碑与任务清单
1. **本地配置与数据库 Schema**
   - [x] 初始化 `go.mod` 与 `.env.example`（通过 `.env` 直连外部 PostgreSQL 16，不内置数据库编排）。
   - [x] 使用 **goose** 编写 `migrations/00001_init_rbac.sql`（用户、角色、菜单/按钮权限、会话、审计表及默认种子数据）。
   - [x] 使用 **goose** 编写调度核心表迁移（`project_endpoints`、`job_definitions`、`job_runs`、`job_attempts`；River 队列表由 `rivermigrate` 自动管理）。
2. **对外契约库、执行方 SDK 与 Mock 网关**
   - [x] 实现 `pkg/contract`（纯标准库：Header 常量、触发/回调 DTO、状态码分类函数、HMAC-SHA256 9 行 Canonical 签名与双 Key 验签）。
   - [x] 实现 `pkg/jobsdk`（纯标准库 + `pkg/contract`：执行方入站验签中间件、`200/202` 响应辅助与异步回调客户端）。
   - [x] 实现 `scripts/mock-gateway`（基于 `pkg/jobsdk`，支持模拟 `200` / `202` / `400` / `429` / `500` / 慢响应 / 超时）。
3. **状态机与 PostgreSQL 抢占内核**
   - [x] 设计并实现 `job_runs` 状态机流转规则。
   - [x] 实现基于 PostgreSQL `FOR UPDATE SKIP LOCKED` + `UPDATE ... RETURNING` 的批量抢占 SQL。
   - [x] 编写多 goroutine 并发抢占集成测试（确保同一 `run_id` 仅被抢占一次）。
4. **调度执行与最小 htmx 管理台**
   - [x] 实现单进程多角色入口 `cmd/admin-api`（`RUN_MODE=all|admin|scheduler`）：调度器后台 Runner 后台定时规划/抢占下发循环与优雅停机。
   - [x] 实现 htmx 管理台 `web/templates/`：接入点管理、任务定义管理、手动触发、执行记录列表与投递明细（htmx 局部刷新 + RBAC 中间件 + 审计日志）。

### 验收标准（DoD）
- 配置 `.env` 连接 PostgreSQL 16，按 `RUN_MODE` 启动 `mock-gateway` 与 `admin-api`（`all` 同时跑管理台与调度器，或分别以 `admin`/`scheduler` 拆分），通过 API/htmx 完成接入点注册、任务创建与定时/手动触发。
- `job_runs` 与 `job_attempts` 完整记录下发状态、耗时与响应摘要。
- 启动 2 个 `RUN_MODE=scheduler` 进程并发扫描同一批到期任务，无重复下发（集成测试与实测均验证通过）。

---

## Phase 2：可靠性与边界加固（约 4~5 天）——扛得住故障追问

**目标**：把“正常能跑”升级为“断网、慢响应、假死、乱序回调、死信堆积都能兜底”。

### 里程碑与任务清单
1. **异步受理（`202`）与安全回调**
   - [x] 实现回调入口 `POST /api/v1/callbacks/runs/{run_id}`。
   - [x] 实现回调归属与防乱序校验：`project_id` + `run_id` + `attempt` + 当前状态（`ACCEPTED`），重复回调幂等返回 `200`，过期 `attempt` 回调安全丢弃并记录日志。
   - [x] 校验独立 Callback Token（SHA-256 哈希 + 常量时间比对）。
2. **两阶段租约超时回收与退避策略**
   - [x] 区分 `DISPATCHING` 租约（防调度器崩溃）与 `ACCEPTED` 租约（防下游长任务假死）。
   - [x] 实现租约回收扫描器：到期后按 `attempt < max_retries` 退回 `RETRY_WAIT`（带指数退避 + Jitter），超限转入 `DEAD`。
   - [x] 异步回调超时与自动重试解耦（`accepted_expire_policy` 默认 `DEAD`，可选 `RETRY`）与异步任务心跳续租（`POST /api/v1/callbacks/runs/{run_id}/heartbeat` + `pkg/jobsdk` `ExtendLease`）。
3. **River 事务型异步队列（取代自研 Outbox）**
   - [x] 集成 `riverqueue/river`（复用 `pgxpool`），在 `job_runs` 进入 `DEAD` 或关键状态变更的**同一 `pgx.Tx` 事务**内调用 `InsertTx` 原子入队（无需手写 Outbox 表和轮询 Relay）。
   - [x] 实现 `internal/platform/queue`（River 基础能力）与 `internal/domain/alert`（告警领域）及 `RUN_MODE=worker`：消费 River 异步任务，完成告警通知/死信补偿事件投递，支持 River 内置重试、唯一键防重与优雅停机。
4. **双 Key 轮换、htmx 死信重放与审计**
   - [x] 支持 `project_endpoints` 双 Key（`active_key` + `secondary_key`）平滑轮换校验与备 Key 清理。
   - [x] 实现死信筛选、预览、单条/批量重放接口及 htmx 交互界面：新建 `job_runs`（关联 `parent_run_id`，携带 `X-Replay: true` 与原业务幂等键）并走同一幂等与限流保护。
   - [x] 实现 `internal/domain/audit`：对接入点密钥变更、任务启停、死信重放等高危操作落库审计日志。

### 验收标准（DoD）
- 模拟调度器强杀（`kill -9`）后，滞留的 `DISPATCHING` 任务在租约到期后被另一实例自动回收并重试。
- 模拟 `202` 后旧 `attempt` 迟到回调到达，不覆盖新 `attempt` 状态。
- 任务进入 `DEAD` 时 `job_runs` 更新与 River `InsertTx` 具备同一数据库事务原子性（事务回滚则任务不会入队），Worker 稳定消费告警。
- 双 Key 切换期间不中断业务校验；htmx 界面可完成死信筛选与批量重放，并有完整审计记录。

---

## Phase 3：可观测性与压测收口（约 3~4 天，当前待推进）——能出图、能写简历

**目标**：建立完整可观测性，通过 3 组可控故障演练沉淀量化数据，输出可演示成果。

### 里程碑与任务清单
1. **链路追踪与指标体系**
   - [ ] 全链路透传 `X-Trace-ID`（htmx 管理台 → PostgreSQL → 调度器 → 下游网关 → 回调 → River Job Args → Worker）。
   - [ ] 暴露 Prometheus `/metrics` 指标：
     - `x1ayu_job_runs_backlog`（待调度积压数）
     - `x1ayu_job_dispatch_duration_seconds`（投递耗时直方图 P50/P95/P99）
     - `x1ayu_job_dispatch_total{status,http_code}`（投递计数与重试率）
     - `x1ayu_job_lease_reclaimed_total{stage,action}`（租约回收次数，按阶段与回收动作区分）
     - `x1ayu_job_river_jobs_pending`（River 异步队列积压数）
2. **三组标准化故障演练（基于 `mock-gateway`）**
   - [ ] **演练 A（基准吞吐）**：正常 `200` 并发下发，记录 QPS、P99 延迟、零双发结果。
   - [ ] **演练 B（长任务与节点强杀）**：`202` 异步受理 + 模拟调度器强杀/下游假死，记录租约回收耗时与乱序回调拦截日志。
   - [ ] **演练 C（下游雪崩与死信闭环）**：注入 `500`/超时，验证指数退避、进 `DEAD`、River 事务内告警投递与 htmx 批量重放恢复。
3. **成果沉淀**
   - [ ] 在 `docs/` 中沉淀演练报告与监控截图，更新 `README.md` 演示说明。

### 验收标准（DoD）
- 三组演练可一键复现，具备清晰的指标数据与日志链路截图。
- `make check` 与 GitHub Actions CI 全绿，打首个演示 Tag（`v0.1.0`）。
