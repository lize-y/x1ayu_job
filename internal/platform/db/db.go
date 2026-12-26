// Package db 负责 pgxpool 连接池初始化与基于 goose 的内嵌 SQL 迁移执行。
package db

import (
	"context"
	"database/sql"
	"fmt"
	"io/fs"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"
	pgxstdlib "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

// NewPool 创建并校验 PostgreSQL 连接池。
func NewPool(ctx context.Context, databaseURL string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("db: 解析数据库配置失败: %w", err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("db: 创建连接池失败: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("db: 数据库连通性检查失败: %w", err)
	}
	return pool, nil
}

// Migrate 使用 goose 执行给定文件系统中的全部未执行迁移。
func Migrate(ctx context.Context, pool *pgxpool.Pool, migrationsFS fs.FS) error {
	if pool == nil {
		return fmt.Errorf("db: 连接池不能为空")
	}
	if migrationsFS == nil {
		return fmt.Errorf("db: 迁移文件系统不能为空")
	}

	sqlDB := openSQLDB(pool)
	defer func() {
		if err := sqlDB.Close(); err != nil {
			slog.Default().WarnContext(ctx, "关闭迁移用数据库句柄失败", slog.String("error", err.Error()))
		}
	}()

	provider, err := goose.NewProvider(goose.DialectPostgres, sqlDB, migrationsFS)
	if err != nil {
		return fmt.Errorf("db: 初始化 goose provider 失败: %w", err)
	}
	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("db: 执行数据库迁移失败: %w", err)
	}
	return nil
}

func openSQLDB(pool *pgxpool.Pool) *sql.DB {
	return pgxstdlib.OpenDBFromPool(pool)
}
