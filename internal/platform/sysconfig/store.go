// Package sysconfig 提供基于 PostgreSQL system_configs 表的通用运行时动态配置存取能力。
// 配置按模块键（config_key）以 JSONB 文档存储，便于不同业务模块以强类型结构体读写，
// 本包属于 platform 层，严禁依赖 internal/domain 或 internal/transport。
package sysconfig

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Store 封装 system_configs 表的 JSONB 读写操作。
type Store struct {
	pool *pgxpool.Pool
}

// NewStore 基于连接池创建通用动态配置存储。
func NewStore(pool *pgxpool.Pool) (*Store, error) {
	if pool == nil {
		return nil, errors.New("sysconfig: 数据库连接池不能为空")
	}
	return &Store{pool: pool}, nil
}

// GetJSON 按 config_key 读取配置并反序列化到 dest。
// 记录不存在时返回 found=false 且 err=nil，由调用方决定是否使用默认值。
func (s *Store) GetJSON(ctx context.Context, key string, dest any) (bool, time.Time, error) {
	if s == nil || s.pool == nil {
		return false, time.Time{}, errors.New("sysconfig: 配置存储未初始化")
	}
	trimmedKey := strings.TrimSpace(key)
	if trimmedKey == "" {
		return false, time.Time{}, errors.New("sysconfig: config_key 不能为空")
	}
	if dest == nil {
		return false, time.Time{}, errors.New("sysconfig: 反序列化目标不能为空")
	}

	var (
		raw       []byte
		updatedAt time.Time
	)
	err := s.pool.QueryRow(ctx, `
SELECT value, updated_at
FROM system_configs
WHERE config_key = $1
`, trimmedKey).Scan(&raw, &updatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, time.Time{}, nil
		}
		return false, time.Time{}, fmt.Errorf("sysconfig: 读取配置 %q 失败: %w", trimmedKey, err)
	}
	if len(raw) > 0 {
		if unmarshalErr := json.Unmarshal(raw, dest); unmarshalErr != nil {
			return false, time.Time{}, fmt.Errorf("sysconfig: 解析配置 %q JSON 失败: %w", trimmedKey, unmarshalErr)
		}
	}
	return true, updatedAt.UTC(), nil
}

// SetJSON 将 value 序列化为 JSONB 后原子写入（UPSERT）指定 config_key。
func (s *Store) SetJSON(ctx context.Context, key, description string, value any) (time.Time, error) {
	if s == nil || s.pool == nil {
		return time.Time{}, errors.New("sysconfig: 配置存储未初始化")
	}
	trimmedKey := strings.TrimSpace(key)
	if trimmedKey == "" {
		return time.Time{}, errors.New("sysconfig: config_key 不能为空")
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return time.Time{}, fmt.Errorf("sysconfig: 序列化配置 %q JSON 失败: %w", trimmedKey, err)
	}

	var updatedAt time.Time
	err = s.pool.QueryRow(ctx, `
INSERT INTO system_configs (config_key, value, description, updated_at)
VALUES ($1, $2::jsonb, $3, NOW())
ON CONFLICT (config_key) DO UPDATE
SET value = EXCLUDED.value,
    description = CASE WHEN EXCLUDED.description = '' THEN system_configs.description ELSE EXCLUDED.description END,
    updated_at = NOW()
RETURNING updated_at
`, trimmedKey, string(raw), strings.TrimSpace(description)).Scan(&updatedAt)
	if err != nil {
		return time.Time{}, fmt.Errorf("sysconfig: 保存配置 %q 失败: %w", trimmedKey, err)
	}
	return updatedAt.UTC(), nil
}
