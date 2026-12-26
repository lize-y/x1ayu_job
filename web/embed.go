// Package web 嵌入 htmx 管理台使用的 Go 模板文件。
package web

import "embed"

// Templates 内嵌 web/templates 目录下的全部 HTML 模板。
//
//go:embed templates/*.html
var Templates embed.FS
