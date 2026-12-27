# Phase 3 标准化故障演练报告

本报告记录 `x1ayu_job` Phase 3.2 三组标准化故障演练的实测结果。演练由 `scripts/drill` 一键复现（`make drill`），全程使用真实的 PostgreSQL 16、goose 业务迁移、River 队列、调度领域 `Store`、`httpcallback` 路由、Prometheus `/metrics` 以及基于 `pkg/jobsdk` 的可控下游网关，不使用任何 Mock 存储或内存替身。

> 安全说明：本报告不包含任何真实 `DATABASE_URL`、数据库密码、Token 或 HMAC Secret；演练接入点密钥每次运行随机生成，日志与报告均不输出明文。

---

## 一、演练环境与复现方式

### 1. 运行环境

| 项目 | 说明 |
| :--- | :--- |
| 操作系统 / Go | Linux amd64，Go 1.26.0 |
| 数据库 | PostgreSQL 16（复用主仓 `.env` 中的 `DATABASE_URL`） |
| 迁移 | 启动自动执行 goose 业务迁移（`migrations/`）与 River `rivermigrate` 迁移 |
| 调度内核 | 真实 `scheduler.Store` + `scheduler.Dispatcher` + `scheduler.Runner`（真实 `FOR UPDATE SKIP LOCKED` 抢占） |
| 回调入口 | 进程内本地随机端口启动真实 `httpcallback.NewHandler(...).Routes()`（`/api/v1/callbacks/runs/{run_id}` 与 `/heartbeat`） |
| 指标 | 真实 `metrics.NewRecorder` 独立 Registry，本地挂载 `GET /metrics` |
| 下游网关 | 基于 `pkg/jobsdk.VerifyMiddleware` 的可控网关，支持动态切换 `200` / `202`（回调 + 心跳续租）/ `500`，并精确统计每个 `idempotency_key` 的收包次数 |
| 演练隔离 | 每次演练使用独立 `drill-<ts>` 项目标识，结束自动清理 `job_attempts` / `job_runs` / `job_definitions` / `project_endpoints` / `river_job` 中的演练数据 |

### 2. 一键复现命令

```bash
# 一键执行全部三组演练（默认 -drill=all -count=100）
make drill

# 也可单独或自定义规模
go run ./scripts/drill -drill=all -count=100
go run ./scripts/drill -drill=A -count=100
go run ./scripts/drill -drill=B
go run ./scripts/drill -drill=C
```

> 脚本复用 `internal/platform/config.LoadDotEnv` 读取 `.env`；当前工作目录（如 git worktree）无 `.env` 时会向上查找主仓根目录 `.env`。也支持直接通过环境变量 `DATABASE_URL` 覆盖。

---

## 二、演练指标汇总表

### 演练 A：基准并发吞吐与零双发

条件：创建 100 条 `PENDING` 执行记录，启动 **2 个并发 `scheduler.Runner`** 共同抢占下发，下游固定返回 `200`。

| 指标 | 实测值 | 验收结论 |
| :--- | :--- | :--- |
| 任务总数 | 100 | — |
| 网关总收包次数 | 100 | 与任务数一致 |
| 重复下发数 | **0** | ✅ 零双发（每个 `idempotency_key` 精确收包 1 次） |
| 总耗时 | 334ms | — |
| 实际 QPS | **299.27 req/s**（多次运行波动区间约 224~300 req/s，同机回环实测） | — |
| 单次投递延迟 P50 | 0ms（亚毫秒级，`duration_ms` 取整） | — |
| 单次投递延迟 P95 | 1ms | — |
| 单次投递延迟 P99 | 1ms | — |
| `x1ayu_job_dispatch_total{status="SUCCEEDED",http_code="200"}` | 100（校验通过） | ✅ |
| `x1ayu_job_dispatch_duration_seconds` 直方图 | 100 个样本落入 `le="0.005"` 分桶（校验通过） | ✅ |
| `X-Trace-ID` 全链路一致 | 100 / 100 | ✅ |

### 演练 B：长任务心跳续租、DEAD 超时策略、强杀租约回收与乱序回调拦截

| 子场景 | 条件与动作 | 实测结果 | 验收结论 |
| :--- | :--- | :--- | :--- |
| **B1 心跳续租保活** | `202` 异步受理，`accepted_lease_ttl=2s`；下游在第 0.5s / 1.0s / 1.5s 通过 `jobsdk.CallbackClient.ExtendLease` 续租 3 次，2.4s 后回调 `SUCCEEDED` | 任务耗时 **2.586s** 跨越 2s 初始租约，心跳成功 **3 次**，终态 `SUCCEEDED`、`attempt=1`（未被误回收） | ✅ |
| **B2 ACCEPTED 超时默认 DEAD** | `202` 异步受理，`accepted_expire_policy=DEAD`，`accepted_lease_ttl=1s`，下游延迟不回调；租约到期回收 | 回收耗时 **1.191s** 后直接 `DEAD`；`attempt=1`（绝不自动起 `attempt=2`）；`job_attempts.outcome=LEASE_EXPIRED`；River `scheduler.alert` 同事务入队 **1 条**；晚到回调返回 `already_finalized` 且原 `DEAD` 终态不变 | ✅ |
| **B2 `/metrics` 校验** | 抓取 `/metrics` | `x1ayu_job_lease_reclaimed_total{action="DEAD",stage="ACCEPTED"} 1` 命中 | ✅ |
| **B3 DISPATCHING 强杀回收与乱序回调** | 首次抢占 `DISPATCHING`（1s 租约）后不调用 Dispatcher（模拟调度器崩溃）；租约到期由巡检器回收；二次抢占 `attempt=2` 进入 `ACCEPTED`；先以旧 `attempt=1` 迟到回调，再以 `attempt=2` 正常回调 | 回收 `RETRY_WAIT` 耗时 **1.139s**；旧 `attempt=1` 迟到回调返回 `ignored_stale_attempt` 且不覆盖新状态（仍 `ACCEPTED`、`attempt=2`）；`attempt=2` 回调收敛 `SUCCEEDED` | ✅ |

### 演练 C：下游雪崩、退避死信、River 事务告警与批量重放闭环

条件：下游切换为 `500` 故障，批量触发 10 条任务，`max_retries=2`，短退避策略（base 250ms / max 2s / Jitter 0.2）加快演练。

| 阶段 | 实测值 | 验收结论 |
| :--- | :--- | :--- |
| 批量任务数 | 10 | — |
| 每条失败重试次数（attempts） | 2（`attempt=1` 失败 → `RETRY_WAIT`；`attempt=2` 失败达上限 → `DEAD`） | ✅ 指数退避重试后全部转入 `DEAD` |
| 退避死信总耗时 | 550ms | — |
| `river_job` 中 `scheduler.alert` 同事务入队数 | **10 条** | ✅ 与 10 条 `DEAD` 一一对应 |
| 下游恢复 `200` 后 `Store.ReplayDeadRunsBatch` | 新建 `PENDING` 重放记录 **10 条**（`is_replay=true`，`parent_run_id` 指向原 `DEAD`） | ✅ |
| 重放下发收敛终态 | 10 条全部 `SUCCEEDED`，重放耗时 310ms，每条重放请求仅下发 1 次且透传 `X-Replay: true` | ✅ |
| 原 10 条 `DEAD` 现场不可变 | 被修改 **0 条**（原 DEAD 记录无额外下发） | ✅ |
| `X-Trace-ID` 贯通（`job_runs` ↔ `river_job` 告警 `args->>'trace_id'`） | 10 / 10 | ✅ |

---

## 三、`/metrics` 真实输出摘录

以下为演练 A/B/C 结束后从本地 `GET /metrics` 抓取的真实输出摘录（Prometheus 文本格式，非注释行）：

```text
# 演练 A：x1ayu_job_dispatch_total 与 x1ayu_job_dispatch_duration_seconds 校验
x1ayu_job_dispatch_duration_seconds_bucket{http_code="200",status="SUCCEEDED",le="0.005"} 100
x1ayu_job_dispatch_duration_seconds_bucket{http_code="200",status="SUCCEEDED",le="0.01"} 100
x1ayu_job_dispatch_duration_seconds_bucket{http_code="200",status="SUCCEEDED",le="0.025"} 100
x1ayu_job_dispatch_duration_seconds_bucket{http_code="200",status="SUCCEEDED",le="0.05"} 100
x1ayu_job_dispatch_duration_seconds_bucket{http_code="200",status="SUCCEEDED",le="0.1"} 100
x1ayu_job_dispatch_duration_seconds_bucket{http_code="200",status="SUCCEEDED",le="0.25"} 100
x1ayu_job_dispatch_duration_seconds_bucket{http_code="200",status="SUCCEEDED",le="0.5"} 100
x1ayu_job_dispatch_duration_seconds_bucket{http_code="200",status="SUCCEEDED",le="1"} 100
x1ayu_job_dispatch_duration_seconds_bucket{http_code="200",status="SUCCEEDED",le="2.5"} 100
x1ayu_job_dispatch_duration_seconds_bucket{http_code="200",status="SUCCEEDED",le="5"} 100
x1ayu_job_dispatch_duration_seconds_bucket{http_code="200",status="SUCCEEDED",le="10"} 100
x1ayu_job_dispatch_duration_seconds_bucket{http_code="200",status="SUCCEEDED",le="+Inf"} 100

# 演练 B：两阶段租约回收计数
x1ayu_job_lease_reclaimed_total{action="DEAD",stage="ACCEPTED"} 1
x1ayu_job_lease_reclaimed_total{action="RETRY_WAIT",stage="DISPATCHING"} 1

# 演练 C：全链路累积投递计数与积压指标
x1ayu_job_dispatch_total{http_code="200",status="SUCCEEDED"} 110
x1ayu_job_dispatch_total{http_code="202",status="ACCEPTED"} 3
x1ayu_job_dispatch_total{http_code="500",status="DEAD"} 10
x1ayu_job_dispatch_total{http_code="500",status="RETRY_WAIT"} 10
x1ayu_job_river_jobs_pending 12
x1ayu_job_runs_backlog{status="PENDING"} 0
x1ayu_job_runs_backlog{status="RETRY_WAIT"} 0
```

> 说明：`x1ayu_job_river_jobs_pending 12` 由同一次演练进程内入队的告警任务累积而来（演练 B2 死信告警 1 条 + B3 租约过期告警 1 条 + 演练 C 死信告警 10 条），演练进程不启动 River 消费 Worker，因此这些任务在清理阶段随演练数据一并删除，不会污染开发库；`x1ayu_job_dispatch_total{status="SUCCEEDED",http_code="200"}` 的累计 110 = 演练 A 的 100 + 演练 C 重放的 10。

---

## 四、TraceID 贯通证据摘录

以下为演练日志文件中以 `drill-<ts>-b1-0001` 为 `trace_id` 的真实结构化日志摘录（已省略时间戳；日志由 `log/slog` JSON 输出）。该 TraceID 从触发下发 → 验签网关 → 心跳续租 → 异步回调 → 状态收敛全链路保持一致：

```json
{"level":"INFO","msg":"drill 可控网关收到触发","trace_id":"drill-20261227130156-b1-0001","project_id":"drill-20261227130156","job_key":"drill-b1-heartbeat","run_id":"3c78d45a-e760-4551-a643-1f1a0370c490","attempt":1,"idempotency_key":"drill-20261227130156:drill-b1-heartbeat:b1:...","replay":false,"mode":"202"}
{"level":"INFO","msg":"异步任务已受理，等待业务回调","trace_id":"drill-20261227130156-b1-0001","project_id":"drill-20261227130156","job_key":"drill-b1-heartbeat","run_id":"3c78d45a-e760-4551-a643-1f1a0370c490","attempt":1,"http_status":202,"accepted_lease_ttl":2000000000,"duration_ms":1}
{"level":"INFO","msg":"异步任务心跳续租成功","trace_id":"drill-20261227130156-b1-0001","project_id":"drill-20261227130156","job_key":"drill-b1-heartbeat","run_id":"3c78d45a-e760-4551-a643-1f1a0370c490","attempt":1,"result":"extended","run_status":"ACCEPTED"}
{"level":"INFO","msg":"异步回调已推进执行状态","trace_id":"drill-20261227130156-b1-0001","project_id":"drill-20261227130156","job_key":"drill-b1-heartbeat","run_id":"3c78d45a-e760-4551-a643-1f1a0370c490","attempt":1,"callback_status":"SUCCEEDED","result":"succeeded","run_status":"SUCCEEDED"}
```

演练 B3 旧 `attempt` 迟到回调被拦截的真实日志（`result=ignored_stale_attempt`）：

```json
{"level":"WARN","msg":"忽略过期 attempt 的异步回调","trace_id":"drill-20261227130156-b3-0001","project_id":"drill-20261227130156","job_key":"drill-b3-dispatching-reclaim","run_id":"...","attempt":1,"current_attempt":2,"callback_status":"FAILED","result":"ignored_stale_attempt","run_status":"ACCEPTED"}
```

演练 C 原 `DEAD` 记录与其 `river_job` 告警任务 `args->>'trace_id'` 的比对由脚本内 `countMatchedAlertTraces` 断言为 `10 / 10`，证明 `DEAD` 状态流转与 River `InsertTx` 同事务入队的告警携带同一 `TraceID`。

---

## 五、关键验收结论

1. **并发零双发**：2 个并发 `scheduler.Runner` 共同抢占 100 条到期任务，下游按 `X-Idempotency-Key` 精确收包 100 次，重复下发数为 **0**，验证 `FOR UPDATE SKIP LOCKED` + `UPDATE ... RETURNING` 原子抢占的强互斥性。
2. **异步长任务可控**：B1 通过 `pkg/jobsdk.CallbackClient.ExtendLease` 心跳续租成功跨越初始租约并正常收敛；B2 在 `accepted_expire_policy=DEAD` 下租约到期直接转 `DEAD`，不自动起新 `attempt`，River 告警同事务入队，晚到回调幂等返回且原 `DEAD` 不变；B3 `DISPATCHING` 租约过期回收为 `RETRY_WAIT` 后二次抢占，旧 `attempt` 迟到回调被 `attempt + status='ACCEPTED'` 条件拦截并返回 `ignored_stale_attempt`，新 `attempt` 回调正常收敛。
3. **雪崩与死信闭环**：下游 `500` 雪崩触发指数退避重试并全部进入 `DEAD`，`river_job` 中存在与 10 条 `DEAD` 一一对应的 10 条 `scheduler.alert` 同事务入队记录；下游恢复后 `Store.ReplayDeadRunsBatch` 新建 10 条 `is_replay=true`、`parent_run_id` 指向原 `DEAD` 的 `PENDING` 记录并全部收敛 `SUCCEEDED`，原 10 条 `DEAD` 现场完全不可变。
4. **指标与链路可观测**：演练全程 `/metrics` 真实输出 `x1ayu_job_dispatch_total`、`x1ayu_job_dispatch_duration_seconds`、`x1ayu_job_lease_reclaimed_total{stage,action}`、`x1ayu_job_runs_backlog`、`x1ayu_job_river_jobs_pending`；`X-Trace-ID` 从触发、验签、心跳、回调到 River 告警 `JobArgs` 全链路一致。
5. **数据隔离**：演练结束后数据库中 `drill-%` 项目的 `job_runs` / `job_definitions` / `project_endpoints` / `river_job` 记录数均为 0，未污染开发库。

> 注：公式口径 P50/P95/P99 取自 `job_attempts.duration_ms`（真实 HTTP 投递耗时，毫秒取整），故在本机回环场景呈现 0~2ms 的取整结果；定量趋势以同一口径横向对比即可。
