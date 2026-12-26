---
name: x1ayu-job-htmx-admin
description: >-
  在 x1ayu_job 中开发或修改 cmd/admin-api 路由处理器、RBAC 与审计中间件，
  或 web/templates/ 下的 htmx 服务端渲染页面与局部片段时使用。
---

# htmx + Go 管理台与审计工作流

## 权威参考文档
- 工程与 htmx 规范：[docs/style-guide.md](../../../docs/style-guide.md)
- 管理台功能与阶段计划：[docs/roadmap.md](../../../docs/roadmap.md)

## 强制执行步骤

1. **模板与 ViewModel 分离（`web/templates/`）**：
   - 统一使用 Go 标准库 `html/template`（严禁使用 `text/template`），确保自动 HTML 转义以防 XSS。
   - 仅向模板传递显式组装好的 ViewModel 结构体，严禁在模板内执行 SQL 或复杂业务逻辑。
   - 支持局部刷新：当请求头包含 `HX-Request: true` 时仅渲染目标 HTML 片段，否则渲染完整页面布局。

2. **安全鉴权与审计**：
   - 所有写接口（`POST`/`PUT`/`PATCH`/`DELETE`）必须经过 RBAC 权限校验与 CSRF 防护。
   - 高危操作（接入点密钥创建/轮换、任务启停/删除、死信单条/批量重放）必须在同事务内写入 `audit_logs`。
   - 密钥仅在创建/轮换时展示一次，后续页面与接口严禁回显明文 HMAC Secret，仅展示 `key_id` 与脱敏信息。

3. **死信重放交互与接口**：
   - 批量重放前必须提供筛选与预览能力。
   - 重放必须新建 `job_runs` 并通过 `parent_run_id` 关联原记录，同时标记 `X-Replay: true`，保留原 `DEAD` 记录历史。

4. **验证要求**：
   - 编写 `httptest` 处理器单测，覆盖 RBAC 拒绝（`403`）、CSRF 拦截、`HX-Request` 局部片段渲染与 `audit_logs` 落库。
   - 执行 `make check`。
