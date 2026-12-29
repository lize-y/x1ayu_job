package alert

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lize-y/x1ayu_job/internal/platform/notify"
)

type stubPolicyProvider struct {
	mu     sync.RWMutex
	policy Policy
}

func (p *stubPolicyProvider) GetCachedPolicy(_ context.Context) Policy {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.policy
}

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type recordedAlertNotifier struct {
	mu      sync.Mutex
	alerts  []notify.Alert
	sendErr error
	onSend  func(notify.Alert) error
}

func (n *recordedAlertNotifier) Send(_ context.Context, a notify.Alert) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.onSend != nil {
		if err := n.onSend(a); err != nil {
			return err
		}
	}
	if n.sendErr != nil {
		return n.sendErr
	}
	n.alerts = append(n.alerts, a)
	return nil
}

func (n *recordedAlertNotifier) count() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.alerts)
}

func (n *recordedAlertNotifier) list() []notify.Alert {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]notify.Alert, len(n.alerts))
	copy(out, n.alerts)
	return out
}

type stubMetrics struct {
	mu         sync.Mutex
	received   int
	sentSingle int
	sentAgg    int
	suppressed int
}

func (m *stubMetrics) IncAlertReceived(_ string) {
	m.mu.Lock()
	m.received++
	m.mu.Unlock()
}

func (m *stubMetrics) IncAlertSent(_ string, aggregated bool) {
	m.mu.Lock()
	if aggregated {
		m.sentAgg++
	} else {
		m.sentSingle++
	}
	m.mu.Unlock()
}

func (m *stubMetrics) AddAlertSuppressed(_ string, count int) {
	m.mu.Lock()
	m.suppressed += count
	m.mu.Unlock()
}

func TestAggregatorWindowAndCloseFlush(t *testing.T) {
	t.Parallel()

	clock := &fakeClock{now: time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)}
	policies := &stubPolicyProvider{policy: Policy{
		Enabled:         true,
		NotifyOnDead:    true,
		AggEnabled:      true,
		AggWindowSec:    60, // 长窗口，测试 Close 时主动冲刷
		BackoffBaseSec:  60,
		BackoffMaxSec:   1800,
		BackoffResetSec: 1800,
	}}
	notifier := &recordedAlertNotifier{}
	metricsRec := &stubMetrics{}

	agg := NewAggregator(AggregatorConfig{
		Policies: policies,
		NotifierFactory: func(_, _ string, _ time.Duration) (notify.Notifier, error) {
			return notifier, nil
		},
		Metrics: metricsRec,
		AppEnv:  "test",
		Now:     clock.Now,
	})

	target := Target{WebhookURL: "https://oapi.dingtalk.com/robot/send?access_token=test"}
	for i := 1; i <= 5; i++ {
		if err := agg.Submit(context.Background(), target, Event{
			TraceID:      "tr-1",
			EventType:    EventTypeDead,
			ProjectID:    "order-svc",
			JobKey:       "sync-order",
			RunID:        "run-" + string(rune('0'+i)),
			Attempt:      3,
			ErrorMessage: "upstream 500",
			OccurredAt:   clock.Now(),
		}); err != nil {
			t.Fatalf("Submit failed: %v", err)
		}
	}

	if notifier.count() != 0 {
		t.Fatalf("窗口期内不应提前发送，实际发送=%d", notifier.count())
	}

	if err := agg.Close(context.Background()); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	sent := notifier.list()
	if len(sent) != 1 {
		t.Fatalf("Close 应将 5 条事件汇总为 1 条发出，实际=%d", len(sent))
	}
	if !strings.Contains(sent[0].Title, "[聚合 x5]") {
		t.Fatalf("汇总标题应包含 [聚合 x5]，实际=%q", sent[0].Title)
	}
	if !strings.Contains(sent[0].MarkdownBody, "sync-order") {
		t.Fatalf("汇总正文应包含 job_key，实际=%q", sent[0].MarkdownBody)
	}
	if metricsRec.received != 5 || metricsRec.sentAgg != 1 || metricsRec.suppressed != 4 {
		t.Fatalf("指标统计不符合预期: %+v", metricsRec)
	}
}

func TestAggregatorZeroWindowAndBackoffReset(t *testing.T) {
	t.Parallel()

	clock := &fakeClock{now: time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)}
	policies := &stubPolicyProvider{policy: Policy{
		Enabled:         true,
		NotifyOnDead:    true,
		AggEnabled:      true,
		AggWindowSec:    0, // 首条立即发送，后续进入退避静默
		BackoffBaseSec:  60,
		BackoffMaxSec:   300,
		BackoffResetSec: 600,
	}}
	notifier := &recordedAlertNotifier{}
	agg := NewAggregator(AggregatorConfig{
		Policies: policies,
		NotifierFactory: func(_, _ string, _ time.Duration) (notify.Notifier, error) {
			return notifier, nil
		},
		AppEnv: "test",
		Now:    clock.Now,
	})
	t.Cleanup(func() {
		_ = agg.Close(context.Background())
	})

	target := Target{WebhookURL: "https://oapi.dingtalk.com/robot/send?access_token=test"}
	// 首条立即发送
	if err := agg.Submit(context.Background(), target, Event{
		EventType:    EventTypeDead,
		ProjectID:    "pay-svc",
		JobKey:       "pay-job",
		RunID:        "run-1",
		Attempt:      3,
		ErrorMessage: "err1",
	}); err != nil {
		t.Fatalf("Submit 1 failed: %v", err)
	}
	if notifier.count() != 1 {
		t.Fatalf("window=0 时首条应立即发送，实际=%d", notifier.count())
	}

	// 10 秒后再发 2 条，处于第 1 阶 60s 退避期内，不应立刻发送
	clock.Advance(10 * time.Second)
	for _, id := range []string{"run-2", "run-3"} {
		if err := agg.Submit(context.Background(), target, Event{
			EventType:    EventTypeDead,
			ProjectID:    "pay-svc",
			JobKey:       "pay-job",
			RunID:        id,
			Attempt:      3,
			ErrorMessage: "err2",
		}); err != nil {
			t.Fatalf("Submit %s failed: %v", id, err)
		}
	}
	if notifier.count() != 1 {
		t.Fatalf("退避静默期内不应额外发送，实际=%d", notifier.count())
	}

	// 推进超过 60s 后手动触发 flushKey，验证发送汇总且进入第 2 阶（120s）
	clock.Advance(55 * time.Second)
	agg.flushKey(context.Background(), aggKey{projectID: "pay-svc", eventType: EventTypeDead})
	if notifier.count() != 2 {
		t.Fatalf("退避期满 flush 应发送第 2 条汇总，实际=%d", notifier.count())
	}
	if !strings.Contains(notifier.list()[1].Title, "[聚合 x2]") {
		t.Fatalf("第 2 条应为 [聚合 x2]，实际=%q", notifier.list()[1].Title)
	}

	// 推进超过 backoff_reset_sec（600s），应重置 backoffLevel=0，再次触发首条立即发送
	clock.Advance(601 * time.Second)
	if err := agg.Submit(context.Background(), target, Event{
		EventType:    EventTypeDead,
		ProjectID:    "pay-svc",
		JobKey:       "pay-job",
		RunID:        "run-4",
		Attempt:      3,
		ErrorMessage: "err4",
	}); err != nil {
		t.Fatalf("Submit after reset failed: %v", err)
	}
	if notifier.count() != 3 {
		t.Fatalf("冷却重置后首条应再次立即发送，实际=%d", notifier.count())
	}
}

func TestAggregatorRateLimitedPreservesPendingAndSnoozes(t *testing.T) {
	t.Parallel()

	clock := &fakeClock{now: time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)}
	policies := &stubPolicyProvider{policy: Policy{
		Enabled:         true,
		AggEnabled:      true,
		AggWindowSec:    0,
		BackoffBaseSec:  30,
		BackoffMaxSec:   300,
		BackoffResetSec: 600,
	}}
	notifier := &recordedAlertNotifier{
		sendErr: notify.ErrRateLimited,
	}
	agg := NewAggregator(AggregatorConfig{
		Policies: policies,
		NotifierFactory: func(_, _ string, _ time.Duration) (notify.Notifier, error) {
			return notifier, nil
		},
		Now: clock.Now,
	})
	t.Cleanup(func() {
		_ = agg.Close(context.Background())
	})

	target := Target{WebhookURL: "https://oapi.dingtalk.com/robot/send?access_token=test"}
	if err := agg.Submit(context.Background(), target, Event{
		EventType:    EventTypeDead,
		ProjectID:    "p1",
		JobKey:       "j1",
		RunID:        "r1",
		Attempt:      1,
		ErrorMessage: "boom",
	}); err != nil {
		t.Fatalf("Submit failed: %v", err)
	}

	agg.mu.Lock()
	b := agg.buckets[aggKey{projectID: "p1", eventType: EventTypeDead}]
	if b == nil || b.pendingCount != 1 {
		agg.mu.Unlock()
		t.Fatalf("触发限流后应保留未发计数，实际 bucket=%+v", b)
	}
	if b.nextAllowedAt.Sub(clock.Now()) < rateLimitMinSnooze {
		agg.mu.Unlock()
		t.Fatalf("触发限流后静默期应至少为 %v，实际=%v", rateLimitMinSnooze, b.nextAllowedAt.Sub(clock.Now()))
	}
	agg.mu.Unlock()
}

func TestAggregatorReportDBErrorDirectSend(t *testing.T) {
	t.Parallel()

	clock := &fakeClock{now: time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)}
	policies := &stubPolicyProvider{policy: Policy{
		Enabled:         true,
		NotifyOnDBError: true,
		AggEnabled:      true,
		AggWindowSec:    0,
		BackoffBaseSec:  60,
		BackoffMaxSec:   300,
		BackoffResetSec: 600,
	}}
	notifier := &recordedAlertNotifier{}
	agg := NewAggregator(AggregatorConfig{
		Policies:          policies,
		DefaultWebhookURL: "https://oapi.dingtalk.com/robot/send?access_token=env-token",
		DefaultSecret:     "env-secret",
		NotifierFactory: func(_, _ string, _ time.Duration) (notify.Notifier, error) {
			return notifier, nil
		},
		Now: clock.Now,
	})
	t.Cleanup(func() {
		_ = agg.Close(context.Background())
	})

	agg.ReportDBError(context.Background(), "scheduler.claim", errors.New("dial tcp 127.0.0.1:5432: connect: connection refused"))

	sent := notifier.list()
	if len(sent) != 1 {
		t.Fatalf("DB_ERROR 应直接通过 env 机器人外发，实际发送=%d", len(sent))
	}
	if sent[0].ProjectID != "system" || sent[0].JobKey != "scheduler.claim" {
		t.Fatalf("DB_ERROR 字段不符合预期: %+v", sent[0])
	}
}

func TestComputeBackoffDuration(t *testing.T) {
	t.Parallel()

	cases := []struct {
		level int
		want  time.Duration
	}{
		{1, 60 * time.Second},
		{2, 120 * time.Second},
		{3, 240 * time.Second},
		{4, 480 * time.Second},
		{5, 960 * time.Second},
		{6, 1800 * time.Second},
		{10, 1800 * time.Second},
	}
	for _, tc := range cases {
		if got := computeBackoffDuration(60, 1800, tc.level); got != tc.want {
			t.Fatalf("level=%d got=%v want=%v", tc.level, got, tc.want)
		}
	}
}
