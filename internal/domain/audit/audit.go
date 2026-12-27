// Package audit 负责将高危操作审计记录写入 PostgreSQL audit_logs 表。
package audit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
)

const insertAuditSQL = `
INSERT INTO audit_logs (actor_user_id, actor_username, action, target_type, target_id, detail, trace_id)
VALUES ($1, $2, $3, $4, $5, $6, $7)
`

// Execer 抽象审计写入所需的最小数据库执行能力，pgxpool.Pool 与 pgx.Tx 均满足该接口。
type Execer interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
}

// Entry 表示一条审计日志内容。Detail 中严禁写入密码、Token、密钥等敏感信息。
type Entry struct {
	ActorUserID   int64
	ActorUsername string
	Action        string
	TargetType    string
	TargetID      string
	Detail        map[string]any
	TraceID       string
}

// Logger 将审计记录写入 audit_logs 表。
type Logger struct {
	exec  Execer
	query RowQuerier
}

// New 基于给定执行器创建审计日志记录器。
// 当执行器同时实现 RowQuerier 时自动启用审计日志查询能力。
func New(exec Execer) *Logger {
	logger := &Logger{exec: exec}
	if querier, ok := exec.(RowQuerier); ok {
		logger.query = querier
	}
	return logger
}

// Record 写入一条审计日志；Detail 会序列化为 JSONB，不包含任何凭证信息。
func (l *Logger) Record(ctx context.Context, entry Entry) error {
	if l == nil || l.exec == nil {
		return errors.New("audit: 未配置数据库执行器")
	}
	if entry.Action == "" || entry.TargetType == "" {
		return errors.New("audit: action 与 target_type 不能为空")
	}

	detail := "{}"
	if len(entry.Detail) > 0 {
		raw, err := json.Marshal(entry.Detail)
		if err != nil {
			return fmt.Errorf("audit: 序列化审计详情失败: %w", err)
		}
		detail = string(raw)
	}

	var actorID *int64
	if entry.ActorUserID > 0 {
		id := entry.ActorUserID
		actorID = &id
	}

	if _, err := l.exec.Exec(ctx, insertAuditSQL,
		actorID,
		entry.ActorUsername,
		entry.Action,
		entry.TargetType,
		entry.TargetID,
		detail,
		entry.TraceID,
	); err != nil {
		return fmt.Errorf("audit: 写入审计日志失败: %w", err)
	}
	return nil
}
