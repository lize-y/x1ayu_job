---
name: x1ayu-job-gateway-contract
description: >-
  在 x1ayu_job 中实现或修改 pkg/contract、pkg/jobsdk 中的契约 DTO、HMAC-SHA256 签名与双 Key 验签、
  HTTP 触发/回调处理，或 scripts/mock-gateway 故障演练时使用。
---

# 网关触发、回调与 Mock 演练工作流

## 权威参考文档
- 唯一真相源契约：[docs/contract.md](../../../docs/contract.md)
- Phase 3 故障演练要求：[docs/roadmap.md](../../../docs/roadmap.md)

## 强制执行步骤

1. **对外契约与执行方 SDK（`pkg/contract/`、`pkg/jobsdk/`）**：
   - 保持 `pkg/contract` 与 `pkg/jobsdk` **仅依赖 Go 标准库**（`pkg/jobsdk` 可依赖 `pkg/contract`），严禁引入数据库、第三方框架或 `internal/*` 包，确保外部 Go 业务项目可直接 `import` 无依赖污染。
   - 所有请求头常量（`X-Project-ID`、`X-Key-ID`、`X-Timestamp`、`X-Nonce`、`X-Signature`、`X-Run-ID`、`X-Attempt`、`X-Idempotency-Key`、`X-Trace-ID`、`X-Replay`、`X-Callback-URL`、`X-Callback-Token`）与状态码映射（`200`、`202`、`429`、其他 `4xx`、`5xx`、超时）必须严格对齐 `docs/contract.md`。

2. **HMAC-SHA256 与双 Key 轮换（`pkg/contract/`）**：
   - 严格按 `docs/contract.md` 定义的 9 行 `\n` 拼接格式构造 Canonical String（末尾不加多余换行）。
   - 验签必须使用常量时间比较（`hmac.Equal`），拒绝超出 `±300s` 时间窗的请求。
   - 出站签名始终使用 `active_key`；入站验签根据 `X-Key-ID` 同时支持 `active_key` 与 `secondary_key` 查找，保障零停机轮换。

3. **Mock 业务网关（`scripts/mock-gateway/`）**：
   - 直接复用 `pkg/jobsdk` 的验签中间件、响应辅助函数与回调客户端，作为 SDK 的首个真实消费方。
   - 支持可复现模拟模式：`200`、`202`（可配置延迟回调与旧 `attempt` 迟到回调）、`400`、`429`（带 `Retry-After`）、`500` 与读超时。

4. **验证要求**：
   - 编写表驱动单元测试，覆盖 Canonical String 哈希、双 Key 轮换、时间戳超窗拒绝、状态码分类、SDK 验签中间件与回调客户端。
   - 执行 `make check`。
