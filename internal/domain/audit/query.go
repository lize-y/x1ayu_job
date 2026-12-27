package audit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// defaultQueryLimit 为审计日志列表的默认返回条数。
const defaultQueryLimit = 100

// maxQueryLimit 为审计日志列表单次查询允许的最大返回条数。
const maxQueryLimit = 500

const queryAuditSQL = `
SELECT id, actor_user_id, actor_username, action, target_type, target_id, detail, trace_id, created_at
FROM audit_logs
WHERE ($1 = '' OR action = $1)
  AND ($2 = '' OR actor_username ILIKE '%' || $2 || '%'
    OR target_id ILIKE '%' || $2 || '%'
    OR target_type ILIKE '%' || $2 || '%'
    OR action ILIKE '%' || $2 || '%')
ORDER BY created_at DESC, id DESC
LIMIT $3
`

// RowQuerier 抽象审计查询所需的最小数据库查询能力，pgxpool.Pool 与 pgx.Tx 均满足该接口。
type RowQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// Log 表示一条已落库的审计日志视图，供管理台审计日志页面展示。
type Log struct {
	ID            int64
	ActorUserID   *int64
	ActorUsername string
	Action        string
	TargetType    string
	TargetID      string
	Detail        map[string]any
	TraceID       string
	CreatedAt     time.Time
}

// Filter 表示审计日志列表的筛选条件。
type Filter struct {
	Action  string
	Keyword string
	Limit   int
}

// Store 是 Logger 的别名，便于调用方按审计存储语义引用。
type Store = Logger

// List 按动作与关键词筛选查询审计日志，默认按创建时间倒序返回。
func (l *Logger) List(ctx context.Context, filter Filter) ([]Log, error) {
	if l == nil || l.query == nil {
		return nil, errors.New("audit: 未配置支持查询的数据库执行器")
	}
	limit := filter.Limit
	if limit <= 0 {
		limit = defaultQueryLimit
	}
	if limit > maxQueryLimit {
		limit = maxQueryLimit
	}

	action := strings.TrimSpace(filter.Action)
	keyword := strings.TrimSpace(filter.Keyword)
	rows, err := l.query.Query(ctx, queryAuditSQL, action, keyword, limit)
	if err != nil {
		return nil, fmt.Errorf("audit: 查询审计日志失败: %w", err)
	}
	defer rows.Close()

	logs := make([]Log, 0)
	for rows.Next() {
		var (
			entry     Log
			detailRaw []byte
		)
		if scanErr := rows.Scan(
			&entry.ID,
			&entry.ActorUserID,
			&entry.ActorUsername,
			&entry.Action,
			&entry.TargetType,
			&entry.TargetID,
			&detailRaw,
			&entry.TraceID,
			&entry.CreatedAt,
		); scanErr != nil {
			return nil, fmt.Errorf("audit: 扫描审计日志失败: %w", scanErr)
		}
		entry.Detail = make(map[string]any)
		if len(detailRaw) > 0 {
			if decodeErr := json.Unmarshal(detailRaw, &entry.Detail); decodeErr != nil {
				entry.Detail = make(map[string]any)
			}
		}
		logs = append(logs, entry)
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		return nil, fmt.Errorf("audit: 遍历审计日志失败: %w", rowsErr)
	}
	return logs, nil
}
