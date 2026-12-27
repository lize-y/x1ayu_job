package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestNewStoreWithAlertEnqueuerRequiresEnqueuer(t *testing.T) {
	t.Parallel()

	if _, err := NewStoreWithAlertEnqueuer(nil, nil); err == nil {
		t.Fatal("enqueuer 为 nil 时应返回错误，避免静默丢告警")
	}
	store, err := NewStoreWithAlertEnqueuer(&pgxpool.Pool{}, NoopAlertEnqueuer{})
	if err != nil {
		t.Fatalf("显式传入 NoopAlertEnqueuer 应成功: %v", err)
	}
	if store == nil || store.alertEnqueuer == nil {
		t.Fatal("构造结果缺少 AlertEnqueuer")
	}
	if _, ok := store.alertEnqueuer.(NoopAlertEnqueuer); !ok {
		t.Fatalf("enqueuer 类型 = %T，期望 NoopAlertEnqueuer", store.alertEnqueuer)
	}
}

func TestEnqueueAlertTxRejectsNilEnqueuer(t *testing.T) {
	t.Parallel()

	store := &Store{}
	err := store.enqueueAlertTx(context.Background(), nil, AlertEvent{EventType: AlertEventDead})
	if err == nil {
		t.Fatal("AlertEnqueuer 未配置时 enqueueAlertTx 必须返回错误，禁止静默 return nil")
	}
}

func TestNoopAlertEnqueuer(t *testing.T) {
	t.Parallel()

	var noop NoopAlertEnqueuer
	if err := noop.EnqueueAlertTx(context.Background(), nil, AlertEvent{EventType: AlertEventDead}); err != nil {
		t.Fatalf("NoopAlertEnqueuer 应返回 nil: %v", err)
	}
}

func TestStoreCurrentTimeDefaultsToNow(t *testing.T) {
	t.Parallel()

	var zero Store
	got := zero.currentTime()
	if got.IsZero() || time.Since(got) > time.Minute {
		t.Fatalf("零值 Store 应回退到 time.Now，实际 %v", got)
	}

	fixed := time.Date(2026, 12, 27, 1, 2, 3, 0, time.UTC)
	store := NewStore(nil)
	store.now = func() time.Time { return fixed }
	if !store.currentTime().Equal(fixed) {
		t.Fatalf("注入时钟后 currentTime() = %v，期望 %v", store.currentTime(), fixed)
	}
}
