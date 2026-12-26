package audit

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

type fakeExecer struct {
	calls int
	sql   string
	args  []any
	err   error
}

func (f *fakeExecer) Exec(_ context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	f.calls++
	f.sql = sql
	f.args = arguments
	if f.err != nil {
		return pgconn.CommandTag{}, f.err
	}
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

func TestLoggerRecord(t *testing.T) {
	t.Parallel()

	exec := &fakeExecer{}
	logger := New(exec)
	entry := Entry{
		ActorUserID:   42,
		ActorUsername: "admin",
		Action:        "user.create",
		TargetType:    "user",
		TargetID:      "7",
		Detail:        map[string]any{"username": "alice"},
		TraceID:       "trace-123",
	}

	if err := logger.Record(context.Background(), entry); err != nil {
		t.Fatalf("Record 返回错误: %v", err)
	}
	if exec.calls != 1 {
		t.Fatalf("Exec 调用次数 = %d，期望 1", exec.calls)
	}
	if !strings.Contains(exec.sql, "INSERT INTO audit_logs") {
		t.Fatalf("SQL 异常: %s", exec.sql)
	}
	if len(exec.args) != 7 {
		t.Fatalf("参数数量 = %d，期望 7", len(exec.args))
	}

	actorID, ok := exec.args[0].(*int64)
	if !ok || actorID == nil || *actorID != 42 {
		t.Fatalf("actor_user_id 参数异常: %#v", exec.args[0])
	}
	if exec.args[1] != "admin" || exec.args[2] != "user.create" || exec.args[3] != "user" || exec.args[4] != "7" {
		t.Fatalf("审计基础字段参数异常: %#v", exec.args)
	}
	detail, ok := exec.args[5].(string)
	if !ok || !strings.Contains(detail, `"username":"alice"`) {
		t.Fatalf("detail 参数异常: %#v", exec.args[5])
	}
	if exec.args[6] != "trace-123" {
		t.Fatalf("trace_id 参数异常: %#v", exec.args[6])
	}
}

func TestLoggerRecordWithoutActorUsesNull(t *testing.T) {
	t.Parallel()

	exec := &fakeExecer{}
	logger := New(exec)
	err := logger.Record(context.Background(), Entry{
		Action:     "user.ensure_initial_admin",
		TargetType: "user",
		TargetID:   "1",
	})
	if err != nil {
		t.Fatalf("Record 返回错误: %v", err)
	}
	actorID, ok := exec.args[0].(*int64)
	if !ok || actorID != nil {
		t.Fatalf("无操作者时 actor_user_id 应为 nil 指针，实际: %#v", exec.args[0])
	}
	if exec.args[5] != "{}" {
		t.Fatalf("空 detail 应为 {}，实际: %#v", exec.args[5])
	}
}

func TestLoggerRecordValidationAndError(t *testing.T) {
	t.Parallel()

	exec := &fakeExecer{}
	logger := New(exec)
	if err := logger.Record(context.Background(), Entry{}); err == nil {
		t.Fatal("空 action/target_type 应返回错误")
	}
	if exec.calls != 0 {
		t.Fatal("参数校验失败时不应执行 SQL")
	}

	var nilLogger *Logger
	if err := nilLogger.Record(context.Background(), Entry{Action: "a", TargetType: "b"}); err == nil {
		t.Fatal("nil Logger 应返回错误")
	}

	failing := New(&fakeExecer{err: errors.New("写入失败")})
	if err := failing.Record(context.Background(), Entry{Action: "a", TargetType: "b"}); err == nil {
		t.Fatal("Exec 失败时应返回错误")
	}
}
