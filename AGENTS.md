---
description: x1ayu_job 项目不可妥协的架构、状态机、River、htmx、安全与语言强约束。
---

# x1ayu_job 项目强约束规则

完整说明与示例见 `docs/style-guide.md`、`docs/contract.md` 和 `docs/roadmap.md`。
代码格式化、静态检查与风格检查由 `.golangci.yml` 和 `make check` 强制兜底，此处不重复列举 Linter 规则。

## 1. 技术栈锁定
- **固定技术栈**：`htmx + Go + PostgreSQL 16 (pgx/v5) + River (riverqueue/river)`。
- **严禁引入**：禁止引入 Redis、Asynq、自研 `outbox_events` 表/轮询中继器，禁止在核心状态机 SQL 中使用 ORM。
- **前端约束**：管理台统一使用 `web/templates/` 下的服务端渲染 `html/template` + htmx，禁止引入独立前端构建链（Node/Webpack/Vite）。

## 2. 包依赖边界
- `cmd/*`：仅负责进程启动、配置加载、依赖注入与优雅停机，**严禁**包含核心业务逻辑。
- `pkg/contract` 与 `pkg/jobsdk`：对外可复用的网关契约与执行方 SDK，**严禁**引入任何第三方依赖或 `internal/*` 包（仅允许 Go 标准库；`pkg/jobsdk` 可依赖 `pkg/contract`）。
- `internal/*` 内部严格遵循 `cmd -> transport -> domain -> platform` 三层单向依赖：`internal/transport/` 负责 HTTP/htmx 传输接入，可调用 `domain` 与 `platform`；`internal/domain/` 承载核心领域（含 `perm` 统一 RBAC 权限码常量），只依赖 `platform` 与 `pkg`；`internal/platform/` 为基础设施层，严禁反依赖 `domain` 或 `transport`。各包之间禁止循环依赖；遵循 Google Go 风格，在消费端按需定义最小接口（Accept interfaces, return structs）。

## 3. 状态机、PostgreSQL 与 River 不变量
- 所有时间字段必须使用 `TIMESTAMPTZ`（UTC）；所有 SQL 必须使用参数化占位符（`$1, $2`）。
- 任务抢占必须使用显式 PostgreSQL `FOR UPDATE SKIP LOCKED` + `UPDATE ... RETURNING`。
- 凡伴随数据库状态流转触发的异步副作用（如 `DEAD` 告警、死信补偿），必须在**同一个 `pgx.Tx`** 内调用 River `InsertTx(ctx, tx, args, opts)` 原子入队。
- **超时预算**：调度器单次 HTTP 超时必须严格小于 `DISPATCHING` 阶段租约时长（`http_timeout <= 0.5 * dispatch_lease_ttl`）。
- **回调防乱序**：回调更新 SQL 必须同时校验 `run_id`、`project_id`、`attempt` 与 `status = 'ACCEPTED'`，严禁旧 `attempt` 回调覆盖新 `attempt` 状态。
- **死信重放**：必须新建 `job_runs` 记录并通过 `parent_run_id` 关联，同时透传 `X-Replay: true`，严禁破坏原 `DEAD` 记录现场。

## 4. 安全、可观测性与语言红线
- **严禁**在日志或错误信息中泄露密钥、Token、签名原文、Authorization Header 或敏感业务 Payload。
- 统一使用 `log/slog` 输出结构化 JSON 日志；任务执行链路日志必须携带 `trace_id`、`project_id`、`job_key`、`run_id`、`attempt`。
- 所有 htmx 写接口（`POST`/`PUT`/`DELETE`）必须通过 RBAC 鉴权与 CSRF 防护，高危操作（密钥轮换、任务启停、死信重放）必须写入 `audit_logs`。
- **语言规范**：仓库内所有文档、Skill、Markdown 及代码注释统一使用**中文**（Godoc 注释仍以导出符号名开头）。

## 5. 交付验证门禁
- 每次代码改动结束前必须执行 `make check`（`go vet`、`golangci-lint`、`go test -race`），提交信息必须符合 Conventional Commits 规范。
