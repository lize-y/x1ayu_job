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

## 规划仓库结构

> 以下为分阶段演进的目标目录结构，各业务目录将在对应 Phase 落地时按需创建，不预留空目录。

```text
x1ayu_job/
├── cmd/
│   ├── worker/             # River 消费者：处理事务内入队的告警、死信补偿、下游事件
│   └── admin-api/          # 单进程多角色入口（RUN_MODE=all|admin|scheduler）：管理台 + 调度器后台循环
├── pkg/
│   ├── contract/           # 对外复用网关契约：Header 常量、DTO、状态码分类、HMAC-SHA256 签密（仅标准库）
│   └── jobsdk/             # 对外复用 Go 执行方 SDK：入站验签中间件、200/202 响应与异步回调客户端（仅标准库）
├── internal/
│   ├── transport/          # 传输接入层：调用 domain 与 platform，不反向被依赖
│   │   └── httpadmin/      # 管理台 HTTP/htmx 路由处理器与模板渲染（package httpadmin）
│   ├── domain/             # 核心领域层：只依赖 platform 与 pkg
│   │   ├── perm/           # 统一 RBAC 菜单/按钮权限码常量（与迁移脚本一致）
│   │   ├── auth/           # 管理台登录会话、RBAC 权限管控与 CSRF 中间件
│   │   ├── scheduler/      # 状态机流转、PostgreSQL 抢占、Cron 触发、租约扫描、指数退避
│   │   ├── audit/          # 高危操作审计日志
│   │   └── queue/          # （规划）River 客户端封装、事务入队（InsertTx）与 Worker 定义
│   └── platform/           # 基础设施层：严禁反依赖 domain 或 transport
│       ├── config/         # 环境变量与 .env 加载
│       ├── db/             # pgx 连接池与 goose 迁移执行
│       ├── apperr/         # 统一应用错误模型
│       ├── i18n/           # 多语言文案
│       ├── notify/         # 通知发送
│       └── observability/  # 结构化日志、TraceID、Prometheus 指标
├── web/
│   ├── templates/          # htmx + Go html/template 页面与局部片段
│   └── static/             # 静态资源（CSS / htmx.min.js）
├── migrations/             # goose 业务表迁移脚本（00001_init_rbac.sql，River 内部表由 rivermigrate 管理）
├── .env.example            # 本地环境变量配置模板（复制为 .env 连接外部 PostgreSQL 16）
├── scripts/
│   └── mock-gateway/       # Mock 业务网关（模拟 200/202/500/超时/重放）
└── docs/
    ├── style-guide.md      # 项目 Go 工程规范（基于 GoCN Google Go 风格指南）
    ├── roadmap.md          # 分阶段演进路线图与验收标准
    └── contract.md         # 网关触发与回调契约规范
```

## 文档与工程治理索引

本项目采用三层治理分工：**强约束进规则/Skill，完整说明留 `docs/`，硬门禁交给 Linter/CI**。

- **强约束（Agent 规则与项目 Skill）**：
  - [AGENTS.md](AGENTS.md)：项目常驻强约束（技术栈锁定、模块边界、状态机/River/htmx 不变量、安全红线）
  - [.agents/skills/x1ayu-job-sql-river/SKILL.md](.agents/skills/x1ayu-job-sql-river/SKILL.md)：PostgreSQL 状态机 SQL 与 River `InsertTx` 工作流
  - [.agents/skills/x1ayu-job-htmx-admin/SKILL.md](.agents/skills/x1ayu-job-htmx-admin/SKILL.md)：htmx + Go 管理台与审计工作流
  - [.agents/skills/x1ayu-job-gateway-contract/SKILL.md](.agents/skills/x1ayu-job-gateway-contract/SKILL.md)：网关触发/回调契约与 Mock 演练工作流
- **完整说明（`docs/`）**：
  - [项目工程规范与 Go 风格指南](docs/style-guide.md)
  - [分阶段计划路线图](docs/roadmap.md)
  - [HTTP 网关触发与回调契约](docs/contract.md)
- **硬门禁**：[.golangci.yml](.golangci.yml)、[.githooks/](.githooks/)、[.github/workflows/ci.yml](.github/workflows/ci.yml)

## 单进程多角色运行（RUN_MODE）

`cmd/admin-api` 同时承担进程入口与依赖装配，通过 `RUN_MODE` 控制单进程内启动的角色：

| RUN_MODE | 启动内容 |
| :--- | :--- |
| `all`（默认） | 管理台 HTTP 服务 + 调度器后台 Runner（定时规划与抢占下发循环） |
| `admin` | 仅启动管理台 HTTP 服务 |
| `scheduler` | 仅启动调度器后台 Runner |

调度器后台参数通过环境变量配置（模板见 [.env.example](.env.example)）：

- `SCHEDULER_PLAN_INTERVAL`（默认 `1s`）：Cron 到期任务规划间隔。
- `SCHEDULER_POLL_INTERVAL`（默认 `500ms`）：到期执行记录抢占轮询间隔。
- `SCHEDULER_PLAN_BATCH_SIZE`（默认 `50`）：单次规划生成上限。
- `SCHEDULER_CLAIM_BATCH_SIZE`（默认 `20`）：单次抢占上限。
- `SCHEDULER_CONCURRENCY`（默认 `8`）：并发下发有界池大小。
- `SCHEDULER_RECLAIM_INTERVAL`（默认 `5s`）：两阶段租约过期回收扫描间隔。
- `SCHEDULER_RECLAIM_BATCH_SIZE`（默认 `20`）：单次租约过期回收上限。
- `SCHEDULER_CALLBACK_BASE_URL`（默认空）：异步任务回调入口前缀，例如 `http://127.0.0.1:8080/api/v1/callbacks/runs`。

本地启动示例：

```bash
# 同时启动管理台与调度器（默认 all）
go run ./cmd/admin-api

# 或拆分为不同进程角色
RUN_MODE=admin go run ./cmd/admin-api
RUN_MODE=scheduler go run ./cmd/admin-api
```

管理台页面入口：`/endpoints`（接入点管理）、`/jobs`（任务定义与手动触发）、`/runs`（执行记录与投递明细）。

## 本地门禁初始化

```bash
# 启用本地 Git Hooks（pre-commit 与 commit-msg）
make setup-hooks

# 校验配置与执行本地全量门禁
make check
```
