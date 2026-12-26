// Package jobsdk 提供业务执行方接入 x1ayu_job 调度中心所需的轻量 Go SDK。
//
// 本包仅依赖 Go 标准库与 pkg/contract，包含入站 HMAC-SHA256 验签中间件、响应辅助函数、
// 可选 Nonce 防重放存储与异步回调客户端，业务项目可直接 import 使用而不引入额外依赖。
package jobsdk
