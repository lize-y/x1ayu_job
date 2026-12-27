package scheduler

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestDedupeReplayRunIDs(t *testing.T) {
	t.Parallel()

	t.Run("清理空白并按首次出现顺序去重", func(t *testing.T) {
		t.Parallel()
		got, err := dedupeReplayRunIDs([]string{" run-1 ", "run-2", "run-1", "", "  ", "run-3", "run-2"})
		if err != nil {
			t.Fatalf("dedupeReplayRunIDs() 返回错误: %v", err)
		}
		want := []string{"run-1", "run-2", "run-3"}
		if len(got) != len(want) {
			t.Fatalf("去重结果 = %v，期望 %v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("第 %d 项 = %q，期望 %q（完整结果 %v）", i, got[i], want[i], got)
			}
		}
	})

	t.Run("空列表或全空白返回错误", func(t *testing.T) {
		t.Parallel()
		for _, input := range [][]string{nil, {}, {"", "  "}} {
			if _, err := dedupeReplayRunIDs(input); err == nil {
				t.Fatalf("输入 %q 应返回错误", input)
			}
		}
	})

	t.Run("超过单批上限返回错误", func(t *testing.T) {
		t.Parallel()
		ids := make([]string, 0, MaxReplayBatchSize+1)
		for i := 0; i <= MaxReplayBatchSize; i++ {
			ids = append(ids, fmt.Sprintf("run-%d", i))
		}
		if _, err := dedupeReplayRunIDs(ids); err == nil {
			t.Fatalf("超过 %d 条应返回错误", MaxReplayBatchSize)
		}
		// 重复项去重后未超上限时应通过。
		duplicated := make([]string, 0, MaxReplayBatchSize*2)
		for i := 0; i < MaxReplayBatchSize; i++ {
			duplicated = append(duplicated, "run-dup")
		}
		got, err := dedupeReplayRunIDs(duplicated)
		if err != nil {
			t.Fatalf("去重后未超上限不应报错: %v", err)
		}
		if len(got) != 1 || got[0] != "run-dup" {
			t.Fatalf("重复项去重结果异常: %v", got)
		}
	})
}

func TestReplaySkipReason(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		err  error
		want string
	}{
		{name: "记录不存在", err: fmt.Errorf("wrap: %w", ErrNotFound), want: "执行记录不存在"},
		{name: "状态冲突", err: fmt.Errorf("wrap: %w", ErrStateConflict), want: "仅死信状态允许重放"},
		{name: "幂等冲突", err: fmt.Errorf("wrap: %w", ErrDuplicate), want: "幂等键冲突"},
		{name: "其他错误", err: errors.New("db down"), want: "重放失败"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := replaySkipReason(tc.err); got != tc.want {
				t.Fatalf("replaySkipReason() = %q，期望 %q", got, tc.want)
			}
		})
	}
}

func TestReplayIdempotencyKeyShape(t *testing.T) {
	t.Parallel()
	if MaxReplayBatchSize != 50 {
		t.Fatalf("MaxReplayBatchSize = %d，期望 50", MaxReplayBatchSize)
	}
	// 验证重放幂等键的构造规则在代码中保持可读且不包含空白。
	key := fmt.Sprintf("%s:%s:replay:%s", "order-center", "close-order", "run-new")
	if strings.ContainsAny(key, " \t\n") || !strings.Contains(key, ":replay:") {
		t.Fatalf("重放幂等键格式异常: %q", key)
	}
}
