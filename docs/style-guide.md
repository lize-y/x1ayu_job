# x1ayu_job 工程规范与 Go 编码标准

本规范以 GoCN 社区维护的 **《Google Go 编程风格指南》中文版**（[https://gocn.github.io/styleguide/](https://gocn.github.io/styleguide/)）为基准，结合 `x1ayu_job` 的多项目调度、PostgreSQL 事务状态机与高可靠性要求，制定本仓库的强制规则与最佳实践。

---

## 一、 核心原则（源自 Google Go Style Guide）

按优先级排序，所有代码评审（CR）与设计取舍遵循以下 5 项原则：

1. **清晰（Clarity）**：代码的目的与设计意图对读者应显而易见，既表达“做什么”，也在必要处通过注释说明“为什么”。
2. **简约（Simplicity）**：用最简单、最直接的方式达成目标，拒绝过早抽象和炫技。
3. **简洁（Concision）**：高信噪比，删除无意义的包装、冗余注释与重复逻辑。
4. **可维护性（Maintainability）**：便于后续修改、排查和单测；关键路径（状态机、签密、SQL）必须易于推理。
5. **一致性（Consistency）**：同模块、同仓库内风格统一，不引入与现有代码冲突的个人习惯。

---

## 二、 Go 风格决策（Style Decisions）

### 1. 格式化与导包
- 所有 Go 代码必须通过 `gofmt -s` 和 `goimports` 检查，由 `.golangci.yml` 与 Git Hook 强制执行。
- 导包按三组分隔：标准库、第三方库、本项目内部包，禁止点导入（`dot-imports`）。

### 2. 命名规范（Naming）
- **禁止口吃（Stuttering）**：函数与方法名不得重复包名或接收器类型。
  - Bad：`contract.ContractHeader`、`scheduler.SchedulerClaim`
  - Good：`contract.Header`、`scheduler.Claim`
- **变量名长度与作用域成正比**：
  - 极小作用域（如几行循环、方法接收器）使用 1~2 字符短名（`i`、`ctx`、`tx`、`s`）。
  - 跨越多行或包级导出符号使用清晰、具描述性的名称。
- **缩写词大小写统一**：`ID`、`HTTP`、`URL`、`SQL`、`HMAC`、`JSON`、`TTL` 全大写或全小写（如 `runID`、`ProjectID`、`httpClient`，禁止 `runId`、`HttpClient`）。
- **包名**：简短、全小写、单数名词，禁止无意义的 `util`、`common`、`helper`、`misc`。

### 3. 控制流与错误处理
- **尽早返回（Early Return）**：保持主逻辑靠左对齐，减少 `else` 嵌套（`revive` 的 `indent-error-flow` 与 `superfluous-else` 强制检查）。
- **错误包装原则**：
  - 当调用方需要用 `errors.Is` / `errors.As` 判断底层错误时使用 `fmt.Errorf("...: %w", err)`；
  - 跨越系统边界或不希望暴露内部实现细节时使用 `%v` 或领域哨兵错误（Sentinel Error）。
- **错误字符串**：小写开头、不加结尾标点，携带关键上下文（如 `run_id`、`project_id`），**严禁把密钥、Token、签名原文写入错误信息**。
- **不忽略错误**：除极少数明确注释说明的场景外，禁止 `_ = ...` 静默丢弃错误（`errcheck` 强制检查）。

### 4. 接口与结构体设计
- **按需在消费端定义接口（Accept interfaces, return structs）**：不要为每个结构体预先定义 `FooService` / `FooRepository` 接口；构造函数返回具体结构体指针，由调用方按需定义最小接口。
- **接收器类型一致**：同一类型的所有方法统一使用指针接收器或值接收器；含互斥锁、大结构体或需要修改状态的类型统一使用指针接收器。
- **零值可用**：优先设计零值安全或通过清晰构造函数 `NewXxx(...)` 完成依赖校验的结构体，禁止包级可变全局单例状态。

### 5. Context 与并发安全
- `context.Context` 必须作为函数第一个参数（`ctx context.Context`），**禁止**存放在结构体字段中。
- 所有网络请求（HTTP 下发）、数据库查询、队列操作必须传入 `ctx` 并受超时控制（`noctx`、`contextcheck` 强制检查）。
- **每个 goroutine 都必须有明确的退出路径**：通过 `ctx.Done()`、`errgroup.Group` 或 `sync.WaitGroup` 管理生命周期，禁止无主 goroutine 泄漏。
- 关闭 `http.Response.Body`、`sql.Rows` / `pgx.Rows` 等资源必须使用 `defer` 并检查关闭/迭代错误（`bodyclose`、`rowserrcheck`、`sqlclosecheck` 强制检查）。

### 6. 注释与文档
- **语言统一**：仓库内所有文档、Skill、Markdown 及代码注释统一使用**中文**。
- 所有导出符号按 Godoc 规范编写中文注释，仍以符号名开头（例如：`// Claim 从 PostgreSQL 抢占一批到期任务。`）。
- 注释解释 **Why（为什么这么做、边界假设、不变量）**，而非复述代码字面逻辑（What）。

---

## 三、 x1ayu_job 项目专项规范

### 1. 目录依赖边界
- `cmd/*` 仅负责进程启动、配置加载、依赖注入与优雅停机，**禁止**编写核心业务逻辑。
- `pkg/contract` 与 `pkg/jobsdk` 面向外部 Go 执行方直接复用，**仅允许依赖 Go 标准库**（`pkg/jobsdk` 可依赖 `pkg/contract`），禁止依赖数据库、第三方框架或 `internal/*` 包。
- `internal/*` 严格遵循 `cmd -> transport -> domain -> platform` 三层单向依赖，禁止反向引用与循环依赖：
  - `internal/transport/*`（如 `internal/transport/httpadmin`、`internal/transport/httpcallback`）：传输接入层，只调用 `domain` 与 `platform`；
  - `internal/domain/*`（如 `auth`、`scheduler`、`alert`、`audit`、`perm`）：核心领域层，只依赖 `platform` 与 `pkg`；其中 `internal/domain/auth` 保持零 `net/http` 依赖，HTTP 会话/CSRF 适配统一放在 `internal/transport/httpadmin`；
  - `internal/platform/*`（如 `config`、`db`、`queue`、`i18n`、`observability`、`notify`）：基础设施层，严禁依赖 `domain` 或 `transport`。`internal/domain/scheduler` 与 `internal/domain/alert` 之间通过 `platform/notify` 的公共告警事件与告警模式常量解耦，禁止相互 import。
  - 出站客户端定位：`internal/domain/scheduler` 内的 `Dispatcher` 承担调度中心对业务网关的契约签名 HTTP 出站投递，`internal/platform/notify` 承担钉钉告警出站发送（共享包级 HTTP Client），传输层 `internal/transport/*` 仅处理入站 HTTP；上述边界由 `.golangci.yml` 中的 `depguard` 规则强制拦截。
- 所有 RBAC 权限码必须引用 `internal/domain/perm` 中的常量，严禁在路由与业务代码中硬编码权限码字符串；跨模块协作通过明确定义的最小接口解耦。

### 2. PostgreSQL、SQL 与 River 规范
- 数据库驱动统一使用 `pgx/v5` + 参数化占位符（`$1, $2`），**严禁字符串拼接 SQL**。
- 核心状态机 SQL（抢占、状态推进、回调幂等、租约回收）必须**手写显式 SQL**，不依赖 ORM 隐式生成的更新语句。
- 抢占任务利用 PostgreSQL 的 `FOR UPDATE SKIP LOCKED` + `UPDATE ... RETURNING`，确保多调度器实例并发安全。
- **事务内异步入队（取代自研 Outbox）**：所有需要伴随状态变更触发的异步事件（如 `DEAD` 告警、死信补偿），必须通过 River 的 `InsertTx(ctx, tx, args, opts)` 在**同一个 `pgx.Tx`** 中原子入队，避免分布式事务与额外中继轮询。
- 所有时间字段统一使用 `TIMESTAMPTZ`（UTC 存储），状态字段使用明确枚举或带 `CHECK` 约束的 `TEXT`。
- 业务表迁移统一使用 **goose**（`pressly/goose/v3`），迁移文件放在 `migrations/`，命名格式：`00001_<description>.sql`（使用 `-- +goose Up` / `-- +goose Down`）或 Go 迁移文件，支持 CLI 执行与服务启动时按需校验/执行；River 内部队列表通过 `rivermigrate` 统一管理。

### 3. htmx 与服务端模板规范
- 页面与局部片段模板统一放在 `web/templates/`，通过 `embed.FS` 嵌入二进制或显式加载，使用 Go 标准库 `html/template` 保证自动 HTML 转义（防止 XSS）。
- 模板中**禁止**编写复杂业务逻辑或数据库查询，仅负责展示已组装好的 ViewModel。
- 所有写操作端点（`hx-post` / `hx-put` / `hx-delete`）必须经过 RBAC 鉴权与 CSRF 保护，并在高危操作（密钥轮换、死信重放）时写入 `audit_logs`。
- 局部刷新接口按 `HX-Request: true` 头返回 HTML Fragment，保持路由简洁、可测试。

### 4. 日志、指标与安全
- 统一使用标准库 `log/slog` 输出结构化 JSON 日志。
- 任务执行全链路日志必须携带核心关联字段：`trace_id`、`project_id`、`job_key`、`run_id`、`attempt`。
- **敏感信息红线**：密钥（HMAC Secret）、Callback Token、Authorization Header、完整业务敏感 Payload 严禁明文打日志。
- 时间与超时预算：调度器单次 HTTP 请求超时必须严格小于对应阶段 `lease_ttl`（建议 `http_timeout <= 0.5 * dispatch_lease_ttl`），防止未超时回收前发生双发。

### 5. 测试规范
- 单元测试优先采用 **表驱动测试（Table-Driven Tests）** 与 `t.Run` 子测试。
- 并发、状态机、抢占与退避逻辑必须通过 `go test -race` 验证。
- 涉及 PostgreSQL 锁与事务语义（如 `SKIP LOCKED`、条件更新并发抢占、River `InsertTx` 事务原子性）的代码，必须在 CI 的 PostgreSQL 16 服务下编写集成测试。

---

## 四、 Git、提交规范与门禁要求

### 1. 提交信息（Conventional Commits）
本地 `.githooks/commit-msg` 与 GitHub Actions CI 强制校验提交格式：

```text
<type>(<optional-scope>): <subject>
```

- 允许的 `type`：`feat`、`fix`、`docs`、`style`、`refactor`、`perf`、`test`、`build`、`ci`、`chore`、`revert`。
- `subject` 不超过 72 字符，祈使语气，简洁说明意图。
- 示例：
  - `docs(contract): define gateway trigger and callback headers`
  - `feat(scheduler): implement skip-locked claim query`
  - `test(scheduler): add concurrent claim race test on postgres`

### 2. 分支与 PR 门禁
- `main` 分支受保护，所有变更通过特性分支 + Pull Request 合入（如 `feat/phase1-ddl-and-state-machine`、`docs/init-standards`）。
- 合入 `main` 前必须全部通过以下 CI 门禁（见 `.github/workflows/ci.yml`）：
  1. `Repo & Config Gates`：提交规范与必备文档检查。
  2. `Go Lint & Vet`：`gofmt`、`go vet`、`golangci-lint`（v2 零告警）。
  3. `Unit & Integration Tests`：基于 PostgreSQL 16 的 `go test -race`。
  4. `Build Binaries`：核心二进制编译通过。
