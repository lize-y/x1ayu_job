// Package web 嵌入 htmx 管理台使用的 Go 模板与静态资源文件。
package web

import "embed"

// Templates 内嵌 web/templates 目录下的全部 HTML 模板。
//
//go:embed templates/*.html
var Templates embed.FS

// Static 内嵌 web/static 目录下的静态资源（样式表等）。
//
//go:embed static/*
var Static embed.FS
