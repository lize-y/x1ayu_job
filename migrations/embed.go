// Package migrations 通过 embed.FS 内嵌 goose SQL 迁移脚本，供服务启动时按需执行。
package migrations

import "embed"

// FS 内嵌 migrations 目录下的全部 SQL 迁移脚本。
//
//go:embed *.sql
var FS embed.FS
