# HTTP 网关触发与回调契约规范（v1）

本文档定义 `x1ayu_job` 调度中心与各业务项目 HTTP 网关之间的**触发请求、响应语义、异步回调、HMAC 签名校验与错误码规范**。所有调度内核、`mock-gateway` 与业务接入方均以此契约为唯一真相源（Single Source of Truth）。

---

## 一、 通用约定

- **协议与编码**：HTTP/1.1+（生产环境强制 HTTPS），请求/响应体统一使用 `Content-Type: application/json; charset=utf-8`。
- **时间格式**：时间戳请求头使用 Unix 秒（十进制整数字符串）；JSON 字段中的时间统一使用 RFC 3339 UTC（如 `2026-12-26T06:30:00Z`）。
- **幂等性要求**：调度器提供 **At-Least-Once（至少一次）** 投递语义；业务网关必须基于 `X-Idempotency-Key`（或 `X-Run-ID`）实现业务幂等。
- **超时预算约束**：
  - 调度器单次触发 HTTP 超时（`http_timeout`）必须严格小于 `DISPATCHING` 阶段租约时长（`dispatch_lease_ttl`），默认建议：`http_timeout <= 0.5 * dispatch_lease_ttl`。
  - `202` 异步任务受任务定义的 `accepted_lease_ttl` 约束，超时未回调由调度器回收并按 `accepted_expire_policy` 策略（默认 `DEAD`，可选 `RETRY`）处理；执行期间可通过心跳续租接口延长租约。

---

## 二、 调度触发请求（Scheduler → Business Gateway）

### 1. 请求方法与路径
- 由接入点 `project_endpoints.base_url` 与任务定义的 `target_path` 拼接，默认方法 `POST`（支持配置 `POST` / `PUT`）。

### 2. 标准请求头

| Header | 必填 | 说明 |
| :--- | :---: | :--- |
| `Content-Type` | 是 | 固定 `application/json; charset=utf-8` |
| `X-Project-ID` | 是 | 接入项目唯一标识（如 `order-center`） |
| `X-Key-ID` | 是 | 本次签名使用的密钥版本号，用于双 Key 平滑轮换（如 `k_202612_v1`） |
| `X-Timestamp` | 是 | 请求发出的 Unix 秒时间戳（防重放，允许时钟偏移 `±300s`） |
| `X-Nonce` | 是 | 单次请求随机唯一串（UUIDv4 或 16 字节十六进制），配合时间窗防重放 |
| `X-Signature` | 是 | `v1=<hex(HMAC-SHA256)>`，计算规则见第三节 |
| `X-Run-ID` | 是 | 本次执行实例全局唯一 ID（UUID/ULID） |
| `X-Attempt` | 是 | 当前投递尝试序号（从 `1` 开始递增），**异步回调必须原样回传以防乱序覆盖** |
| `X-Idempotency-Key` | 是 | 业务幂等键，默认规则：`<project_id>:<job_key>:<schedule_bucket>` |
| `X-Trace-ID` | 是 | 全链路追踪 ID，网关应透传至日志与回调头 |
| `X-Replay` | 否 | 死信重放时显式携带 `true`，普通调度不带或为 `false` |
| `X-Callback-URL` | 否 | 当任务允许 `202` 异步受理时携带，指向调度中心回调入口 |
| `X-Callback-Token` | 否 | 与 `X-Run-ID` + `X-Attempt` 绑定的回调鉴权令牌（仅允许 `202` 时携带） |

### 3. 请求体（JSON）

```json
{
  "run_id": "01JFV8K9X2Q7M3N4P5R6S7T8U9",
  "project_id": "order-center",
  "job_key": "close-unpaid-orders",
  "attempt": 1,
  "idempotency_key": "order-center:close-unpaid-orders:202612261430",
  "scheduled_at": "2026-12-26T06:30:00Z",
  "replay": false,
  "payload": {
    "batch_size": 200,
    "timeout_minutes": 30
  }
}
```

---

## 三、 HMAC-SHA256 签名与双 Key 轮换规范

### 1. Canonical String（签名原文）
按以下固定顺序以 `\n` 拼接，**不含末尾多余换行**：

```text
<HTTP_METHOD>\n
<REQUEST_PATH_WITH_QUERY>\n
<X-Project-ID>\n
<X-Key-ID>\n
<X-Timestamp>\n
<X-Nonce>\n
<X-Run-ID>\n
<X-Attempt>\n
<HEX_SHA256_OF_RAW_BODY>
```

- `HTTP_METHOD`：全大写（如 `POST`）。
- `REQUEST_PATH_WITH_QUERY`：仅路径与查询串（如 `/internal/jobs/execute?mode=fast`，不含 scheme/host）。
- `HEX_SHA256_OF_RAW_BODY`：原始请求体字节流的小写十六进制 SHA-256 摘要（空请求体取空串的 SHA-256）。

### 2. 签名计算与校验
- `X-Signature = "v1=" + hex.EncodeToString(HMAC_SHA256(secret_by_key_id, canonical_string))`
- 验签端必须使用常量时间比较（`hmac.Equal`）。
- **双 Key 轮换**：每个 `project_endpoints` 维护 `active_key` 与可选 `secondary_key`；调度器始终使用 `active_key` 签名，业务网关按 `X-Key-ID` 查找对应密钥验签，从而支持零停机轮换。
- **防重放**：校验 `|now - X-Timestamp| <= 300s`，并建议在网关侧（进程内 TTL 缓存或数据库唯一索引）对 `(X-Project-ID, X-Nonce)` 做 `TTL = 600s` 的去重校验。

---

## 四、 触发响应与 HTTP 状态码语义

业务网关返回的响应体（建议不超过 4 KB，调度器仅截断保存摘要至 `job_attempts.response_summary`）：

```json
{
  "code": "OK",
  "message": "accepted for async processing",
  "data": {}
}
```

### 状态码与 `job_runs` 状态机映射

| HTTP 状态码 / 异常 | 语义分类 | 是否重试 | `job_runs` 目标状态 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| **`200 OK`** | 同步执行成功 | 否 | `SUCCEEDED` | 任务立即终结 |
| **`202 Accepted`** | 异步受理成功 | 否（等待回调） | `ACCEPTED` | 刷新 `lease_until = now + accepted_lease_ttl`，等待业务回调 |
| **`429 Too Many Requests`** | 下游限流 | **是** | `RETRY_WAIT`（超限则 `DEAD`） | 优先遵循 `Retry-After` 头，否则按指数退避 |
| **其他 `4xx`**（400/401/403/404/422 等） | 客户端/契约错误 | **否** | `DEAD` | 不可自动恢复，直接进死信并通过 River `InsertTx` 事务内触发告警 |
| **`5xx`**（500/502/503/504 等） | 下游服务端异常 | **是** | `RETRY_WAIT`（超限则 `DEAD`） | 指数退避 + Jitter，`attempt` 达上限后进 `DEAD` |
| **连接失败 / DNS / 读超时** | 网络或响应超时 | **是** | `RETRY_WAIT`（超限则 `DEAD`） | 无法确认下游是否已执行，重发时保持原 `X-Idempotency-Key` |

> **说明**：如果某个任务未启用异步模式却收到 `202`，调度器应视为契约不匹配并记为 `DEAD`（或在 Phase 2 中统一支持 `202`）。

---

## 五、 异步结果回调（Business Gateway → x1ayu_job）

仅当触发阶段返回 `202 Accepted` 时，业务网关在任务实际完成后调用调度中心回调接口。

### 1. 回调端点
`POST /api/v1/callbacks/runs/{run_id}`

### 2. 回调请求头

| Header | 必填 | 说明 |
| :--- | :---: | :--- |
| `Content-Type` | 是 | `application/json; charset=utf-8` |
| `X-Project-ID` | 是 | 与触发时一致的 `project_id` |
| `X-Callback-Token` | 是 | 触发请求头下发的 `X-Callback-Token` |
| `X-Trace-ID` | 建议 | 透传触发时的 `X-Trace-ID` |

### 3. 回调请求体（JSON）

```json
{
  "run_id": "01JFV8K9X2Q7M3N4P5R6S7T8U9",
  "attempt": 1,
  "status": "SUCCEEDED",
  "code": "OK",
  "message": "closed 142 expired orders",
  "finished_at": "2026-12-26T06:30:18Z"
}
```

- `status` 仅允许枚举值：
  - `SUCCEEDED`：业务执行成功，推进 `job_runs` 至 `SUCCEEDED`。
  - `FAILED`：业务执行失败；可附加布尔字段 `"retryable": true|false`（默认 `true`），决定按退避重试还是直接转入 `DEAD`。

### 5. 回调超时策略（`accepted_expire_policy`）

任务定义可通过 `accepted_expire_policy` 配置 `202` 异步受理租约超时后的处理方式，创建执行实例时快照到 `job_runs`，修改定义不影响在途实例：

| 取值 | 说明 |
| :--- | :--- |
| `DEAD`（默认） | `ACCEPTED` 租约到期仍未收到回调时，无论 `attempt` 是否小于 `max_retries` 直接转入 `DEAD`，写入 `job_attempts.outcome = LEASE_EXPIRED`，并在同一事务内入队告警；绝不自动起新 `attempt`，避免异步长任务被重复触发。 |
| `RETRY` | 仅当 `attempt < max_retries` 时按退避策略退回 `RETRY_WAIT`，否则转入 `DEAD`。 |

> 说明：`DISPATCHING` 阶段租约过期（调度器崩溃或下发超时）不受该策略影响，仍按 `attempt < max_retries` 自动重试或进入 `DEAD`。

### 6. 心跳续租（Heartbeat）

对预计耗时可能超过 `accepted_lease_ttl` 的异步任务，业务网关可在任务执行期间周期性调用心跳接口延长 `ACCEPTED` 租约，避免误判超时。

- **端点**：`POST /api/v1/callbacks/runs/{run_id}/heartbeat`
- **鉴权与请求头**：与回调端点一致，需携带 `X-Project-ID` 与 `X-Callback-Token`；不经过管理台 Session/CSRF。
- **请求体（JSON）**：

```json
{
  "run_id": "01JFV8K9X2Q7M3N4P5R6S7T8U9",
  "project_id": "order-center",
  "job_key": "close-unpaid-orders",
  "attempt": 1,
  "extend_seconds": 120,
  "progress_message": "processed 50%"
}
```

  - `run_id` 必须与路径一致；`attempt` 必须与当前 `job_runs.attempt` 一致；`project_id` 若填写必须与 `X-Project-ID` 一致。
  - `extend_seconds`：续租步长，`<= 0` 时使用任务定义的 `accepted_lease_ttl`；`> 0` 时钳制在 `[1, accepted_lease_ttl]`。
  - `progress_message`：可选，写入 `job_runs.last_error` 作为最近进度（不超过 1 KiB）。
  - **总存活时长保护**：自 `accepted_at` 起累计存活时长（含本次续租步长）不得超过 `max(accepted_lease_ttl * 6, 3600s)`，超限返回 `409 CONFLICT`，防止僵尸任务无限续命。

- **成功响应（`200 OK`）**：

```json
{
  "code": "OK",
  "message": "heartbeat processed",
  "lease_until": "2026-12-26T06:35:00Z",
  "result": "extended",
  "run_status": "ACCEPTED",
  "attempt": 1
}
```

- **幂等与防乱序**：若 `job_runs` 已处于终态（`SUCCEEDED` / `DEAD` / `CANCELED`）或心跳来自旧 `attempt`（`attempt < 当前 attempt`），返回 `200 OK` 且 `result = "ignored_stale"`（附 `run_status` 与 `current_attempt`），**严禁回退或修改当前状态**。
- **错误响应**：`400 INVALID_ARGUMENT`（请求体/参数非法）、`401 UNAUTHORIZED`（Callback Token 无效）、`403 FORBIDDEN`（项目归属不匹配）、`404 NOT_FOUND`（`run_id` 不存在）、`409 CONFLICT`（超过总存活时长上限或 `attempt` 超前于当前记录）。

> 说明：`pkg/jobsdk` 提供 `CallbackClient.ExtendLease(ctx, callbackURL, projectID, callbackToken, req)`，支持传入原 `X-Callback-URL`（自动拼接 `/heartbeat`）或直接传入心跳 URL。

### 4. 回调归属、幂等与防乱序规则（核心）
调度中心收到回调后，必须按顺序执行以下校验：
1. **归属校验**：验证 `X-Project-ID`、`run_id` 与 `X-Callback-Token` 绑定关系，不匹配返回 `401` / `403`。
2. **防乱序校验（Attempt Guard）**：SQL 更新条件强制携带 `WHERE run_id = $1 AND project_id = $2 AND attempt = $3 AND status = 'ACCEPTED'`。
   - 若回调的 `attempt < 当前 job_runs.attempt`：说明这是旧重试的迟到回调，**严禁覆盖当前状态**，记录告警日志并返回 `200 OK`（附 `ignored_stale_attempt`），避免下游无意义重试。
3. **幂等响应**：若 `job_runs` 已处于终态（`SUCCEEDED` / `DEAD`）且 `attempt` 匹配，直接返回 `200 OK`（附 `already_finalized`）。

---

## 六、 调度中心标准错误码（Admin API & Callback）

| HTTP 状态码 | `code` | 含义 |
| :--- | :--- | :--- |
| `400` | `INVALID_ARGUMENT` | 请求参数缺失、格式错误或非法状态枚举 |
| `401` | `UNAUTHORIZED` | 签名无效、时间戳超窗、Callback Token 失效 |
| `403` | `FORBIDDEN` | RBAC 权限不足或 `project_id` 归属不匹配 |
| `404` | `NOT_FOUND` | 接入点、任务定义或 `run_id` 不存在 |
| `409` | `CONFLICT` | 幂等键冲突或非法状态机流转 |
| `429` | `RATE_LIMITED` | 触发或重放频次超限 |
| `500` | `INTERNAL_ERROR` | 调度中心内部错误 |
