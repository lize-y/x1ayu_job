# x1ayu_job 架构导读与核心流程全解

本文档面向开发者与面试/评审阅读，系统说明 `x1ayu_job` 的**架构分层、目录导航、多角色运行模型、核心调度主流程**以及**分布式边界与异常场景的处理逻辑**。

---

## 一、设计定位与核心取舍

`x1ayu_job` 是一个**多项目轻量级 HTTP 任务调度中心**，固定技术栈为：

> **htmx + Go 1.26 + PostgreSQL 16（`pgx/v5` + `goose`）+ River（`riverqueue/river`）**

架构上的三个关键取舍：
1. **单一 PostgreSQL 扛起状态机与事务队列（零 Redis、零分布式锁组件）**：
   - 主调度使用 `job_runs` + `job_attempts` 双表与 `FOR UPDATE SKIP LOCKED` 实现强一致抢占与审计留痕；
   - 异步副作用（如死信告警）通过 River `InsertTx` 在**同一个 `pgx.Tx`** 内原子入队，替代手写 Outbox 表和轮询中继器。
2. **主调度用进程内协程，异步告警用 River Worker**：
   - 主任务有 `job_runs` 持久化账本与两阶段租约兜底，进程崩溃后其他节点会按租约回收重试；
   - 告警没有独立业务状态机，若只用裸协程在进程重启或钉钉限流时会直接丢告警，因此必须走 River 同事务落盘与退避重试。
3. **对外契约纯标准库（零传递依赖污染）**：
   - `pkg/contract` 与 `pkg/jobsdk` 严禁引入任何第三方库或 `internal/*`，外部 Go 业务服务可直接 `import` 集成验签、响应与异步回调/心跳续租。

---

## 二、分层架构与目录导读

代码严格遵循 **`cmd -> transport -> domain -> platform`** 单向依赖，并由 `.golangci.yml` 中的 `depguard` 规则在 CI 中强制拦截违规引用：

```mermaid
flowchart TB
  subgraph External["外部对外复用库（仅 Go 标准库）"]
    Contract["pkg/contract\n契约 DTO / Header / HMAC 双 Key 签密"]
    SDK["pkg/jobsdk\n验签中间件 / 200-202 响应 / 回调与心跳客户端"]
    SDK --> Contract
  end

  Cmd["cmd/admin-api\n进程入口 / 配置加载 / DI 装配 / RUN_MODE / 优雅停机"]

  subgraph Transport["internal/transport（所有入站 HTTP 与模板渲染）"]
    Admin["httpadmin\n管理台 htmx + JSON API\nSession / RBAC / CSRF 中间件"]
    Callback["httpcallback\n外部网关回调与心跳续租\nX-Callback-Token 鉴权（无 Session/CSRF）"]
  end

  subgraph Domain["internal/domain（核心领域层，domain 之间互不 import）"]
    Perm["perm\nRBAC 权限码常量"]
    Auth["auth\n用户/角色/菜单/会话领域（零 net/http）"]
    Scheduler["scheduler\n双表状态机 / Cron 规划 / 抢占 / 出站下发 / 租约回收"]
    Alert["alert\n全局告警配置 / River JobArgs & Worker 路由"]
    Audit["audit\n高危操作审计日志"]
  end

  subgraph Platform["internal/platform（基础设施层，严禁反向依赖）"]
    Config["config\n环境变量与 .env"]
    DB["db\npgxpool 与 goose 迁移"]
    Queue["queue\nRiver 迁移与 Client 构造"]
    Notify["notify\n钉钉发送器 / 公共告警事件 DTO"]
    I18n["i18n\n中英文文案字典"]
    Obs["observability\nslog JSON 日志与 TraceID"]
    Metrics["metrics\nPrometheus 隔离包（独立 Registry + /metrics）"]
  end

  Cmd --> Transport
  Cmd --> Domain
  Cmd --> Platform
  Transport --> Domain
  Transport --> Platform
  Domain --> Platform
  Domain --> Contract
```

### 快速代码入口导航

| 想看什么 | 去哪里看 |
| :--- | :--- |
| 进程启动、多角色装配与优雅停机 | `cmd/admin-api/main.go` |
| 对外 HTTP 触发、回调、心跳与 HMAC 签名契约 | `docs/contract.md`、`pkg/contract/`、`pkg/jobsdk/` |
| 数据库基线表结构（RBAC / 审计 / 调度双表 / 告警 / 回调超时策略） | `migrations/00001_init.sql`（River 内部表由 `rivermigrate` 管理） |
| 任务规划、抢占、状态流转、租约回收、死信重放 SQL | `internal/domain/scheduler/store_*.go` |
| HTTP 签名投递与状态码分支处理 | `internal/domain/scheduler/dispatcher.go` |
| 后台 3 循环（规划 / 抢占下发 / 租约回收） | `internal/domain/scheduler/runner.go` |
| 外部网关异步回调与心跳续租入口 | `internal/transport/httpcallback/` |
| 管理台页面、htmx 局部刷新、Session/RBAC/CSRF 中间件 | `internal/transport/httpadmin/`、`web/templates/` |
| River 事务内告警入队与钉钉路由 Worker | `internal/platform/queue/`、`internal/domain/alert/`、`internal/platform/notify/` |

---

## 三、单进程多角色运行模型（`RUN_MODE`）

`cmd/admin-api` 是唯一编译产物，通过环境变量 `RUN_MODE` 控制单进程内启动哪些角色，兼顾开发期单进程零负担与生产期独立扩缩容：

| `RUN_MODE` | HTTP 管理台 + 回调入口 | 调度器后台 3 循环（Runner） | River 告警 Worker | 适用场景 |
| :--- | :---: | :---: | :---: | :--- |
| `all`（默认） | 开启 | 开启 | 开启（同进程协程池） | 本地开发、单机/轻量部署 |
| `admin` | 开启 | 关闭 | 仅 Insert-Only 客户端 | 独立扩容管理台与回调接入层 |
| `scheduler` | 关闭 | 开启 | 仅 Insert-Only 客户端 | 多副本水平扩展调度抢占与下发 |
| `worker` | 关闭 | 关闭 | 开启（独立进程消费） | 独立扩容异步告警/副作用消费 |

---

## 四、核心调度主流程

### 1. 双表数据模型（1 : N）

- **`job_runs`（执行实例总账）**：代表**一次调度触发**的生命周期，负责幂等去重（`idempotency_key` 唯一键）、总状态机、当前尝试序号（`attempt`）、重试上限（`max_retries`）、租约到期时间（`lease_until`）、异步回调策略快照（`accepted_expire_policy`）及死信重放血缘（`parent_run_id`、`is_replay`）。
- **`job_attempts`（每次投递明细流水）**：记录第 `1..N` 次尝试的 HTTP 状态码、耗时、响应摘要、错误信息、投递时间、回调时间及结果枚举（`SENT` / `ACCEPTED_202` / `SUCCEEDED` / `RETRYABLE_ERR` / `PERMANENT_ERR` / `LEASE_EXPIRED`）。每次重试新增一条记录，永不覆盖历史排障现场。

### 2. 状态机全景图

```mermaid
stateDiagram-v2
  [*] --> PENDING: Cron 到期规划 / 手动触发 / 死信重放
  PENDING --> DISPATCHING: FOR UPDATE SKIP LOCKED 抢占\n(attempt+1, 写 DISPATCHING 租约)
  RETRY_WAIT --> DISPATCHING: next_run_at 到期再次抢占\n(attempt+1, 写 DISPATCHING 租约)

  DISPATCHING --> SUCCEEDED: 下游返回 200（同步完成）
  DISPATCHING --> ACCEPTED: 下游返回 202（异步受理）\n写 accepted_at & 独立回调租约
  DISPATCHING --> RETRY_WAIT: 429/5xx/超时 或 DISPATCHING 租约过期\n且 attempt < max_retries
  DISPATCHING --> DEAD: 4xx 不可重试 或 达到 max_retries\n(同事务 River InsertTx 告警)

  ACCEPTED --> ACCEPTED: 心跳续租 /heartbeat\n(校验 Token + 总存活上限)
  ACCEPTED --> SUCCEEDED: 异步回调 status=SUCCEEDED
  ACCEPTED --> RETRY_WAIT: 异步回调可重试失败\n或 ACCEPTED 租约过期且策略=RETRY
  ACCEPTED --> DEAD: 异步回调永久失败 / 超限\n或 ACCEPTED 租约过期且策略=DEAD(默认)\n(同事务 River InsertTx 告警)

  DEAD --> [*]: 人工单条/批量重放 → 新建 PENDING 实例\n(parent_run_id 关联，原 DEAD 现场不可变)
  SUCCEEDED --> [*]
```

### 3. 后台三循环协同（`Runner`）

调度器启动后在后台并行运行 3 个独立定时器循环（均受 `ctx` 控制优雅停机）：
1. **Cron 规划循环（默认 `1s`）**：扫描 `job_definitions` 中 `status = 'ENABLED' AND next_trigger_at <= NOW()` 的定义，按 `(project_id, job_key, scheduled_at)` 生成唯一 `idempotency_key` 插入 `PENDING` 状态的 `job_runs`（`ON CONFLICT DO NOTHING` 幂等防重），并把定义快照的 `accepted_expire_policy` 写入 `job_runs`，同时推进 `next_trigger_at` 到下一触发点。
2. **抢占与有界并发下发循环（默认 `500ms`）**：
   - 先按有界信号量剩余槽位 `min(claimBatchSize, cap(sem)-len(sem))` 计算本轮可抢占条数（避免抢出来却在内存里排队空耗租约）；
   - 执行单条 SQL `FOR UPDATE SKIP LOCKED` + `UPDATE ... RETURNING` 将到期 `PENDING`/`RETRY_WAIT` 原子切换为 `DISPATCHING`（`attempt = attempt + 1`，`lease_until = NOW() + dispatch_lease_ttl`）；
   - 每条实例交由独立协程通过 `Dispatcher` 签名发起 HTTP 请求，按响应状态码收敛为 `SUCCEEDED` / `ACCEPTED` / `RETRY_WAIT` / `DEAD`。
3. **两阶段租约回收循环（默认 `5s`）**：扫描 `status IN ('DISPATCHING', 'ACCEPTED') AND lease_until <= NOW()` 的超时实例，按不同阶段与策略推进状态并记录 `LEASE_EXPIRED`。

---

## 五、关键边角条件与工程护栏

| 边角场景 | 潜在风险 | `x1ayu_job` 的处理机制 |
| :--- | :--- | :--- |
| **多调度节点并发抢占** | 同一任务被两个节点重复下发 | 严格使用 PostgreSQL `FOR UPDATE SKIP LOCKED` + `UPDATE ... RETURNING`，行锁级互斥，零双发。 |
| **跨节点时钟漂移** | 不同容器本地时间不一致导致租约提前误回收或重试提前触发 | 所有租约与重试时间（`lease_until`、`next_run_at`、`accepted_at`、`finished_at`）统一由 PostgreSQL `NOW() + make_interval(secs => ...)` 计算，以数据库为唯一时钟源。 |
| **HTTP 超时与租约冲突** | HTTP 还没超时返回，调度租约已过期导致另一节点提前重跑 | 强制超时预算：`http_timeout <= 0.5 * dispatch_lease_ttl`，超配时自动钳制。 |
| **慢异步任务被误杀（`ACCEPTED` 超时）** | 下游已回 `202` 正在执行长任务，盲目重试会引发双份并发与雪崩 | 将 `DISPATCHING` 与 `ACCEPTED` 回收解耦：`DISPATCHING` 过期按 `max_retries` 重试；`ACCEPTED` 过期按 `accepted_expire_policy` 处理，**默认 `DEAD`**（转死信 + River 同事务告警，由人工确认后带 `X-Replay: true` 重放），仅可重入任务显式配 `RETRY`。 |
| **超长异步任务续命与防僵尸** | 跑几十分钟的异步任务容易超过初始租约；但无限制续租又会导致僵尸任务永不结束 | 提供 `POST /api/v1/callbacks/runs/{run_id}/heartbeat`（`pkg/jobsdk` `ExtendLease`），复用 Callback Token 刷新 `lease_until`；同时基于 `accepted_at` 限制最大总存活时长 `max(accepted_lease_ttl * 6, 3600s)`，超限返回 `409`。 |
| **旧 `attempt` 迟到回调乱序到达** | 第 1 次尝试延迟回调覆盖第 2 次尝试的新状态 | 回调与心跳更新 SQL 严格匹配 `run_id + project_id + attempt + status = 'ACCEPTED'`；过期 `attempt` 或已终态的重复回调幂等返回 `200`（`ignored_stale` / `duplicate`），绝不回退状态。 |
| **状态流转与告警一致性** | 先改库再发告警会因崩溃丢告警；事务内发 HTTP 会拖死数据库 | 在进入 `DEAD` 或 `LEASE_EXPIRED` 的**同一个 `pgx.Tx`** 内调用 River `InsertTx` 原子入队（<1ms 本地写入）；事务提交则告警必达，回滚则不误报；且 `AlertEnqueuer` 为必填依赖，杜绝静默丢告警。 |
| **密钥轮换停机窗口** | 直接替换 Secret 会导致在途请求全部验签失败 | 支持双 Key（`active_key` + `secondary_key`）平滑轮换：单条原子 `UPDATE` 将旧主 Key 降级为备 Key，过渡期新旧双 Key 同时验签通过；下游切换后一键清理备 Key。 |
| **死信重放污染排障现场** | 直接改原 `DEAD` 记录会抹掉原始失败原因与历史 attempts | 单条/批量（上限 50 条）死信重放只允许 `status = 'DEAD'`，**新建一条 `PENDING` 的 `job_runs`**（`parent_run_id` 关联原记录，`is_replay = true`，下发透传 `X-Replay: true`），原 `DEAD` 记录完全不可变。 |
| **敏感信息泄露** | 日志、错误响应或审计记录打印 Secret/Token/Webhook | 所有密钥、Callback Token、Webhook URL 在日志、错误文本、前端视图和 `audit_logs` 中强制脱敏或仅记录 Key ID，严禁落盘明文。 |

---

## 六、可观测性：TraceID 全链路与 Prometheus 指标

### 1. `X-Trace-ID` 全链路透传

`X-Trace-ID` 从入站请求开始一路透传至异步告警 Worker，任一跳丢失都会导致排障断链，因此每个环节都遵循“**读取已有 TraceID，缺失则生成，写入 context 并向下游透传**”的统一规则：

| 链路环节 | 位置 | 行为 |
| :--- | :--- | :--- |
| HTTP 入口中间件 | `internal/platform/observability` | `TraceWithLogger` / `RequestLogger` 读取请求头 `X-Trace-ID`（非法则生成 32 位十六进制），写入 `context` 并回写响应头。 |
| htmx/HTTP 管理台 | `internal/transport/httpadmin` | 手动触发时将 `context` 中 TraceID 写入 `CreateManualRunParams.TraceID`；高危操作审计 `audit_logs.trace_id` 同步落库。 |
| 定时规划 / 重放 | `internal/domain/scheduler/store_job.go`、`store_run.go` | 规划与死信重放分别生成新的 `trace_id` 落库 `job_runs.trace_id`。 |
| 调度下发 | `internal/domain/scheduler/dispatcher.go` | 读取 `job_runs.trace_id`（缺失时回退 context / 新生成），写入出站请求头 `X-Trace-ID`。 |
| 下游网关 | `pkg/jobsdk/middleware.go` | 验签中间件读取 `X-Trace-ID` 写入 `TriggerContext.TraceID`，供业务处理器使用。 |
| 异步回调 / 心跳 | `pkg/jobsdk/callback.go` | `Report` 与 `ExtendLease` 透传 `X-Trace-ID`：显式参数优先，留空时回退读取 `ctx` 中 `TriggerContext.TraceID`。 |
| 回调 / 心跳入口 | `internal/transport/httpcallback/handler.go` | 读取 `X-Trace-ID` 写入 context 并回写响应头，日志与领域层均携带 `trace_id`。 |
| River 告警 | `internal/domain/scheduler/store*.go`、`internal/domain/alert/args.go`、`worker.go` | 状态流转事务内入队的 `AlertEvent.TraceID` 透传至 `alert.JobArgs.TraceID`，Worker 日志与钉钉告警文案均输出 `Trace ID`。 |

要点：`pkg/jobsdk` 与 `pkg/contract` 保持仅依赖 Go 标准库或 `pkg/contract`，不引入任何 `internal/*` 包。

### 2. Prometheus `/metrics` 指标体系

`internal/platform/metrics` 是独占 `github.com/prometheus/client_golang` 依赖的隔离包（`depguard` 遵守 `internal/platform` 单向边界），每次构造都创建独立的 `*prometheus.Registry`，不污染全局 `DefaultRegisterer`，避免测试冲突：

| 指标 | 类型 | 标签 | 说明 |
| :--- | :--- | :--- | :--- |
| `x1ayu_job_runs_backlog` | Gauge | `status`（`PENDING` / `RETRY_WAIT`） | 待调度积压数，抓取时由 `Store.CountBacklog` 单条 SQL 实时查询。 |
| `x1ayu_job_dispatch_duration_seconds` | Histogram | `status`、`http_code` | 单次 HTTP 投递耗时分布，用于计算 P50/P95/P99。 |
| `x1ayu_job_dispatch_total` | Counter | `status`、`http_code` | HTTP 投递总数，区分最终状态（`SUCCEEDED` / `ACCEPTED` / `RETRY_WAIT` / `DEAD`）与 HTTP 状态码。 |
| `x1ayu_job_lease_reclaimed_total` | Counter | `stage`、`action` | 两阶段租约回收计数（stage: `DISPATCHING`/`ACCEPTED`；action: `RETRY_WAIT`/`DEAD`）。 |
| `x1ayu_job_river_jobs_pending` | Gauge | 无 | River 异步队列待处理任务积压数（`available`/`retryable`/`scheduled`）。 |

设计要点：
- **抓取时实时采集**：积压指标通过轻量 `Collector`（注入 `BacklogSnapshotProvider`）在 `/metrics` 被抓取时实时查询，内置 2 秒查询超时，查询失败或超时会记录降级日志并保留上一次成功的 Gauge 值，无需额外后台轮询循环。
- **消费端最小接口**：`internal/domain/scheduler` 按 Google Go 风格在消费端定义最小 `MetricsRecorder` 接口（`ObserveDispatch` / `IncLeaseReclaimed`），生产环境由 `metrics.Recorder` 实现；`Dispatcher` 仅在状态终态落定后记录投递指标，`Store.ReclaimExpiredLeasesWithPolicy` 仅在事务提交成功后按原始 stage 与目标 action 递增回收计数，避免事务回滚导致指标虚增。
- **路由与开关**：`/metrics` 直接挂在根 `ServeMux`，不经过管理台 Session/CSRF 中间件；由环境变量 `METRICS_ENABLED` 控制（默认 `true`）。
