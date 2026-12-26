## 变更摘要

- 本次修改了什么？为什么要这样改？
- 关联阶段 / 里程碑（参考 `docs/roadmap.md`）：

## 本地验证

- [ ] 本地已通过 `make check`（`go vet`、`golangci-lint`、`go test -race`）
- [ ] 如涉及契约、架构或表结构变更，已同步更新 `docs/` 与 `README.md`
- [ ] 如涉及数据库迁移，已在 PostgreSQL 16 下验证可重复/可回滚执行

## 工程规范自查（Google Go 风格指南）

- [ ] 命名清晰无口吃，文档/Skill/注释均使用中文
- [ ] 控制流扁平、尽早返回；仅在调用方需判错时使用 `%w` 包装错误
- [ ] 无 goroutine 泄漏；`context.Context` 为首参且受超时/取消控制
- [ ] 无密钥/Token/敏感信息落日志；关键执行链路携带 `trace_id` / `run_id`
