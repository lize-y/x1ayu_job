// Package contract 定义 x1ayu_job 调度中心与业务网关之间的 HTTP 触发与回调契约。
//
// 本包仅依赖 Go 标准库，面向外部业务项目直接复用：包含请求头常量、触发与回调 DTO、
// HTTP 状态码语义分类以及 HMAC-SHA256 签密与双 Key 验签实现，唯一真相源见 docs/contract.md。
package contract
