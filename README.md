# x1ayu_job

多项目轻量级 HTTP 任务调度中心（Multi-Project Lightweight HTTP Task Scheduler）。

核心目标：基于 **htmx + Go + PostgreSQL + River**，以单一 PostgreSQL 数据库同时承担强一致任务状态机与事务型异步队列（`InsertTx`），零 Redis 依赖、零跨库分布式事务，提供面向多业务项目的定时/延迟/手动 HTTP 任务下发、异步回调、租约超时回收、死信重放与审计能力。

## 架构概览

```mermaid
flowchart LR
  Browser["Browser (htmx UI)"] --> Admin["Admin API + htmx SSR\n(RBAC / Audit / Replay / Callback)"]
  Admin --> PG[("PostgreSQL 16\n(Business Tables + River Queue)")]
  Scheduler["Scheduler\n(Claim / Dispatch / Lease Reclaim)"] -- "pgx.Tx + River InsertTx" --> PG
  Scheduler -- "HTTP + HMAC-SHA256" --> Gateway["Business Gateway / Mock Gateway"]
  Gateway -- "202 Async Callback" --> Admin
  PG -- "River Listen/Poll" --> Worker["River Worker\n(Alerts / Dead-letter / Events)"]
```

## 技术栈

- **后端语言**：Go 1.26+
- **管理台前端**：htmx + Go `html/template`（服务端渲染，无独立前端构建链）
- **存储与队列**：PostgreSQL 16 + `pgx/v5` + **River**（`FOR UPDATE SKIP LOCKED` 抢占 + 同事务 `InsertTx` 异步入队，无 Redis 依赖）
- **可观测性**：`log/slog`（TraceID 透传）+ Prometheus 指标
- **质量门禁**：`golangci-lint` v2 + `go vet` + `go test -race` + Git Hooks + GitHub Actions

## 仓库结构

```text
x1ayu_job/
├── cmd/
│   └── admin-api/          # 单进程多角色入口（RUN_MODE=all|admin|scheduler|worker）：管理台 + 调度器后台循环 + River Worker
├── pkg/
│   ├── contract/           # 对外复用网关契约：Header 常量、DTO、状态码分类、HMAC-SHA256 签密（仅标准库）
│   └── jobsdk/             # 对外复用 Go 执行方 SDK：入站验签中间件、200/202 响应与异步回调客户端（仅标准库）
├── internal/
│   ├── transport/          # 传输接入层：调用 domain 与 platform，不反向被依赖
│   │   ├── httpadmin/      # 管理台 HTTP/htmx 路由处理器、Session/RBAC/CSRF 中间件与模板渲染（package httpadmin）
│   │   └── httpcallback/   # 外部网关异步回调与心跳续租入口（X-Callback-Token 鉴权，无 Session/CSRF）
│   ├── domain/             # 核心领域层：只依赖 platform 与 pkg
│   │   ├── perm/           # 统一 RBAC 菜单/按钮权限码常量（与迁移脚本一致）
│   │   ├── auth/           # 管理台登录会话、RBAC 权限管控（零 net/http 依赖）
│   │   ├── scheduler/      # 状态机流转、PostgreSQL 抢占、Cron 触发、租约扫描、指数退避
│   │   │   ├── store.go         # Store 构造、事务、告警入队与通用扫描/错误映射
│   │   │   ├── store_endpoint.go # 接入点 CRUD、启停、双 Key 轮换与清理
│   │   │   ├── store_job.go      # 任务定义 CRUD、启停与 PlanDueJobs
│   │   │   └── store_run.go      # 抢占、流转、回调、心跳、租约回收、死信重放与查询
│   │   ├── alert/          # 告警领域：全局 alert_settings 读写与脱敏、AlertStore、AlertWorker、事务内入队器 Enqueuer
│   │   └── audit/          # 高危操作审计日志
│   └── platform/           # 基础设施层：严禁反依赖 domain 或 transport
│       ├── config/         # 环境变量与 .env 加载
│       ├── db/             # pgx 连接池与 goose 迁移执行
│       ├── queue/          # 纯 River 基础设施：rivermigrate 迁移与通用 River Client 构造辅助
│       ├── i18n/           # 多语言文案（i18n.go / catalog_zh.go / catalog_en.go）
│       ├── notify/         # 通知发送（钉钉机器人）与公共告警事件模型 AlertEvent
│       └── observability/  # 结构化日志、TraceID、Prometheus 指标
├── web/
│   ├── templates/          # htmx + Go html/template 页面与局部片段
│   └── static/             # 静态资源（CSS / htmx.min.js）
├── design/                 # OpenPencil 设计稿（x1ayu_job_ui.fig）、Design Tokens（tokens.css）与预览图（previews/）
├── migrations/             # goose 业务表迁移脚本（00001~00005：RBAC、调度核心、告警配置、菜单排序对齐、异步回调超时策略与心跳；River 内部表由 rivermigrate 管理）
├── .env.example            # 本地环境变量配置模板（复制为 .env 连接外部 PostgreSQL 16）
├── scripts/
│   ├── mock-gateway/       # Mock 业务网关（模拟 200/202/500/超时/重放）
│   └── drill/              # Phase 3 标准化故障演练工具（一键复现演练 A/B/C 并沉淀量化指标）
└── docs/
    ├── architecture.md     # 架构导读与核心流程全解（分层、RUN_MODE、状态机、边角场景）
    ├── style-guide.md      # 项目 Go 工程规范（基于 GoCN Google Go 风格指南）
    ├── roadmap.md          # 分阶段演进路线图与验收标准
    ├── contract.md         # 网关触发与回调契约规范
    └── drill-report.md     # Phase 3 三组标准化故障演练实测报告
```

## 文档与工程治理索引

本项目采用三层治理分工：**强约束进规则/Skill，完整说明留 `docs/`，硬门禁交给 Linter/CI**。

- **强约束（Agent 规则与项目 Skill）**：
  - [AGENTS.md](AGENTS.md)：项目常驻强约束（技术栈锁定、模块边界、状态机/River/htmx 不变量、安全红线）
  - [.agents/skills/x1ayu-job-sql-river/SKILL.md](.agents/skills/x1ayu-job-sql-river/SKILL.md)：PostgreSQL 状态机 SQL 与 River `InsertTx` 工作流
  - [.agents/skills/x1ayu-job-htmx-admin/SKILL.md](.agents/skills/x1ayu-job-htmx-admin/SKILL.md)：htmx + Go 管理台与审计工作流
  - [.agents/skills/x1ayu-job-gateway-contract/SKILL.md](.agents/skills/x1ayu-job-gateway-contract/SKILL.md)：网关触发/回调契约与 Mock 演练工作流
- **完整说明（`docs/`）**：
  - [架构导读与核心流程全解](docs/architecture.md)
  - [项目工程规范与 Go 风格指南](docs/style-guide.md)
  - [分阶段计划路线图](docs/roadmap.md)
  - [HTTP 网关触发与回调契约](docs/contract.md)
  - [Phase 3 三组标准化故障演练报告](docs/drill-report.md)
- **硬门禁**：[.golangci.yml](.golangci.yml)、[.githooks/](.githooks/)、[.github/workflows/ci.yml](.github/workflows/ci.yml)

## 单进程多角色运行（RUN_MODE）

`cmd/admin-api` 同时承担进程入口与依赖装配，通过 `RUN_MODE` 控制单进程内启动的角色：

| RUN_MODE | 启动内容 |
| :--- | :--- |
| `all`（默认） | 管理台 HTTP 服务 + 调度器后台 Runner（定时规划与抢占下发循环）+ River Worker（消费异步告警） |
| `admin` | 仅启动管理台 HTTP 服务 |
| `scheduler` | 仅启动调度器后台 Runner |
| `worker` | 仅启动 River Worker（消费事务内入队的异步告警任务） |

调度器后台参数通过环境变量配置（模板见 [.env.example](.env.example)）：

- `SCHEDULER_PLAN_INTERVAL`（默认 `1s`）：Cron 到期任务规划间隔。
- `SCHEDULER_POLL_INTERVAL`（默认 `500ms`）：到期执行记录抢占轮询间隔。
- `SCHEDULER_PLAN_BATCH_SIZE`（默认 `50`）：单次规划生成上限。
- `SCHEDULER_CLAIM_BATCH_SIZE`（默认 `20`）：单次抢占上限。
- `SCHEDULER_CONCURRENCY`（默认 `8`）：并发下发有界池大小。
- `SCHEDULER_DISPATCH_LEASE_TTL`（默认 `60s`）：`DISPATCHING` 阶段默认投递租约时长，需满足 `http_timeout <= 0.5 * dispatch_lease_ttl`。
- `SCHEDULER_RECLAIM_INTERVAL`（默认 `5s`）：两阶段租约过期回收扫描间隔。
- `SCHEDULER_RECLAIM_BATCH_SIZE`（默认 `20`）：单次租约过期回收上限。
- `SCHEDULER_CALLBACK_BASE_URL`（默认空）：异步任务回调入口前缀，例如 `http://127.0.0.1:8080/api/v1/callbacks/runs`。

本地启动示例：

```bash
# 同时启动管理台、调度器与 River Worker（默认 all）
go run ./cmd/admin-api

# 或拆分为不同进程角色
RUN_MODE=admin go run ./cmd/admin-api
RUN_MODE=scheduler go run ./cmd/admin-api
RUN_MODE=worker go run ./cmd/admin-api
```

管理台页面入口：`/`（概览）、`/endpoints`（接入点管理）、`/jobs`（任务定义与手动触发）、`/runs`（执行记录与投递明细）、`/users`（用户管理）、`/roles`（角色管理）、`/menus`（菜单权限）、`/alerts`（告警配置）、`/audit`（审计日志）。

## 快速启动与演练演示

### 1. 快速启动

```bash
# 1) 复制配置模板并填入 PostgreSQL 16 连接串与初始管理员密码
cp .env.example .env

# 2) 启动单进程多角色（管理台 + 调度器 + River Worker），AUTO_MIGRATE=true 时自动执行业务与 River 迁移
go run ./cmd/admin-api

# 3) 另起终端启动 Mock 业务网关（模拟 200 / 202 / 500 / 慢响应 / 超时）
go run ./scripts/mock-gateway
```

### 2. 查看 Prometheus /metrics

`METRICS_ENABLED=true`（默认）时，`/metrics` 直接挂在管理台同一端口且不经过 Session/CSRF 中间件，暴露 5 项核心指标：

```bash
curl -s http://127.0.0.1:8080/metrics | grep '^x1ayu_job_'
# x1ayu_job_runs_backlog{status="PENDING"} ...
# x1ayu_job_runs_backlog{status="RETRY_WAIT"} ...
# x1ayu_job_dispatch_duration_seconds_bucket{...} / _sum / _count
# x1ayu_job_dispatch_total{http_code="200",status="SUCCEEDED"} ...
# x1ayu_job_lease_reclaimed_total{action="DEAD",stage="ACCEPTED"} ...
# x1ayu_job_river_jobs_pending ...
```

### 3. 一键复现三组标准化故障演练

`scripts/drill` 会自动读取 `.env`（或 `DATABASE_URL`）连接 PostgreSQL 16，执行迁移，在进程内启动真实 `httpcallback` + `/metrics` 服务与基于 `pkg/jobsdk` 的可控下游网关，依次完成三组演练并在结束时自动清理演练数据（独立 `drill-<ts>` 项目，不污染开发库）：

```bash
# 一键执行全部三组（默认 -drill=all -count=100）
make drill

# 也可按需单独执行或调整规模
go run ./scripts/drill -drill=A -count=100   # 演练 A：基准并发吞吐与零双发
go run ./scripts/drill -drill=B              # 演练 B：心跳续租 / DEAD 超时策略 / 租约回收 / 乱序回调拦截
go run ./scripts/drill -drill=C              # 演练 C：下游雪崩 / 退避死信 / River 事务告警 / 批量重放闭环
```

完整实测指标、`/metrics` 真实摘录与 TraceID 贯通证据见 [docs/drill-report.md](docs/drill-report.md)。

## 本地门禁初始化

```bash
# 启用本地 Git Hooks（pre-commit 与 commit-msg）
make setup-hooks

# 校验配置与执行本地全量门禁
make check
```
