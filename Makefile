SHELL := /usr/bin/env bash
.DEFAULT_GOAL := help

GO ?= go
GOLANGCI_LINT ?= golangci-lint

.PHONY: help setup-hooks fmt lint vet test test-race check verify-config drill

help: ## 显示可用命令列表
	@awk 'BEGIN {FS = ":.*##"; printf "\n用法:\n  make <target>\n\n目标:\n"} /^[a-zA-Z0-9_-]+:.*?##/ { printf "  %-16s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

setup-hooks: ## 启用本地 Git Hooks（.githooks）
	git config core.hooksPath .githooks
	chmod +x .githooks/pre-commit .githooks/commit-msg
	@echo "已启用本地 Git Hooks（core.hooksPath=.githooks）。"

verify-config: ## 校验 golangci-lint 配置文件
	$(GOLANGCI_LINT) config verify

fmt: ## 使用 gofmt 格式化 Go 代码
	@if [ -f go.mod ]; then \
		gofmt -s -w .; \
	else \
		echo "尚未初始化 go.mod，跳过 gofmt。"; \
	fi

vet: ## 运行 go vet 静态检查
	@if [ -f go.mod ]; then \
		$(GO) vet ./...; \
	else \
		echo "尚未初始化 go.mod，跳过 go vet。"; \
	fi

lint: verify-config ## 运行 golangci-lint 代码检查
	@if [ -f go.mod ]; then \
		$(GOLANGCI_LINT) run ./...; \
	else \
		echo "尚未初始化 go.mod，跳过 golangci-lint run。"; \
	fi

test: ## 运行单元测试
	@if [ -f go.mod ]; then \
		$(GO) test -count=1 ./...; \
	else \
		echo "尚未初始化 go.mod，跳过 go test。"; \
	fi

test-race: ## 运行竞态检测与覆盖率测试
	@if [ -f go.mod ]; then \
		$(GO) test -race -count=1 -coverprofile=coverage.out ./...; \
	else \
		echo "尚未初始化 go.mod，跳过 go test -race。"; \
	fi

check: vet lint test-race ## 执行本地全量质量门禁
	@echo "本地质量门禁全部通过。"

drill: ## 一键复现三组标准化故障演练（-drill=all|A|B|C，-count=100）
	$(GO) run ./scripts/drill -drill=all -count=100
