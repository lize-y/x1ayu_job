---
name: x1ayu-job-gateway-contract
description: >-
  在 x1ayu_job 中实现或修改 internal/contract、internal/auth 中的 HMAC-SHA256 签名与双 Key 验签、
  HTTP 触发/回调处理，或 scripts/mock-gateway 故障演练时使用。
---

# 网关触发、回调与 Mock 演练工作流

## 权威参考文档
- 唯一真相源契约：[docs/contract.md](../../../docs/contract.md)
- Phase 3 故障演练要求：[docs/roadmap.md](../../../docs/roadmap.md)

## 强制执行步骤

1. **契约严格一致（`internal/contract/`）**：
   - 保持 `internal/contract` 纯净，零依赖数据库、HTTP 服务或其他 `internal/*` 包。
   - 所有请求头常量（`X-Project-ID`、`X-Key-ID`、`X-Timestamp`、`X-Nonce`、`X-Signature`、`X-Run-ID`、`X-Attempt`、`X-Idempotency-Key`、`X-Trace-ID`、`X-Replay`、`X-Callback-URL`、`X-Callback-Token`）与状态码映射（`200`、`202`、`429`、其他 `4xx`、`5xx`、超时）必须严格对齐 `docs/contract.md`。

2. **HMAC-SHA256 与双 Key 轮换（`internal/auth/`）**：
   - 严格按 `docs/contract.md` 定义的 9 行 `\n` 拼接格式构造 Canonical String（末尾不加多余换行）。
   - 验签必须使用常量时间比较（`hmac.Equal`），拒绝超出 `±300s` 时间窗的请求。
   - 出站签名始终使用 `active_key`；入站验签根据 `X-Key-ID` 同时支持 `active_key` 与 `secondary_key` 查找，保障零停机轮换。

3. **Mock 业务网关（`scripts/mock-gateway/`）**：
   - 支持可复现模拟模式：`200`、`202`（可配置延迟回调与旧 `attempt` 迟到回调）、`400`、`429`（带 `Retry-After`）、`500` 与读超时。
   - 默认校验入站 HMAC 签名，确保联调阶段即可捕获签名回归问题。

4. **验证要求**：
   - 编写表驱动单元测试，覆盖 Canonical String 哈希、双 Key 轮换、时间戳超窗拒绝及状态码分类。
   - 执行 `make check`。
