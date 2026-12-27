package metrics

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func scrape(t *testing.T, recorder *Recorder) string {
	t.Helper()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/metrics", http.NoBody)
	rec := httptest.NewRecorder()
	recorder.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("抓取 /metrics 状态码 = %d，期望 200，响应体=%s", rec.Code, rec.Body.String())
	}
	return rec.Body.String()
}

func TestRecorderExportsAllFiveMetricsWithPrometheusTextFormat(t *testing.T) {
	t.Parallel()

	recorder := NewRecorder(Config{
		BacklogProvider: func(_ context.Context) (BacklogSnapshot, error) {
			return BacklogSnapshot{PendingRuns: 7, RetryWaitRuns: 3, RiverJobsPending: 11}, nil
		},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})

	recorder.ObserveDispatch(StatusSucceeded, http.StatusOK, 120*time.Millisecond)
	recorder.ObserveDispatch(StatusAccepted, http.StatusAccepted, 40*time.Millisecond)
	recorder.ObserveDispatch(StatusRetryWait, http.StatusTooManyRequests, 80*time.Millisecond)
	recorder.ObserveDispatch(StatusDead, 0, 0)
	recorder.IncLeaseReclaimed(StageDispatching, ActionRetryWait)
	recorder.IncLeaseReclaimed(StageAccepted, ActionDead)

	body := scrape(t, recorder)

	// 校验 5 项核心指标名称与 HELP/TYPE 行。
	expected := []string{
		"# HELP x1ayu_job_runs_backlog ",
		"# TYPE x1ayu_job_runs_backlog gauge",
		`x1ayu_job_runs_backlog{status="PENDING"} 7`,
		`x1ayu_job_runs_backlog{status="RETRY_WAIT"} 3`,
		"# HELP x1ayu_job_river_jobs_pending ",
		"# TYPE x1ayu_job_river_jobs_pending gauge",
		"x1ayu_job_river_jobs_pending 11",
		"# HELP x1ayu_job_dispatch_duration_seconds ",
		"# TYPE x1ayu_job_dispatch_duration_seconds histogram",
		`x1ayu_job_dispatch_duration_seconds_count{http_code="200",status="SUCCEEDED"} 1`,
		`x1ayu_job_dispatch_duration_seconds_sum{http_code="200",status="SUCCEEDED"} 0.12`,
		`x1ayu_job_dispatch_duration_seconds_bucket{http_code="200",status="SUCCEEDED",le="0.25"} 1`,
		"# HELP x1ayu_job_dispatch_total ",
		"# TYPE x1ayu_job_dispatch_total counter",
		`x1ayu_job_dispatch_total{http_code="200",status="SUCCEEDED"} 1`,
		`x1ayu_job_dispatch_total{http_code="202",status="ACCEPTED"} 1`,
		`x1ayu_job_dispatch_total{http_code="429",status="RETRY_WAIT"} 1`,
		`x1ayu_job_dispatch_total{http_code="0",status="DEAD"} 1`,
		"# HELP x1ayu_job_lease_reclaimed_total ",
		"# TYPE x1ayu_job_lease_reclaimed_total counter",
		`x1ayu_job_lease_reclaimed_total{action="RETRY_WAIT",stage="DISPATCHING"} 1`,
		`x1ayu_job_lease_reclaimed_total{action="DEAD",stage="ACCEPTED"} 1`,
	}
	for _, want := range expected {
		if !strings.Contains(body, want) {
			t.Fatalf("指标文本缺少 %q:\n%s", want, body)
		}
	}
}

func TestRecorderNilSafety(t *testing.T) {
	t.Parallel()

	var nilRecorder *Recorder
	// 对 nil 接收者的观测方法必须为空操作且不 panic。
	nilRecorder.ObserveDispatch(StatusSucceeded, http.StatusOK, time.Second)
	nilRecorder.IncLeaseReclaimed(StageDispatching, ActionRetryWait)

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/metrics", http.NoBody)
	rec := httptest.NewRecorder()
	nilRecorder.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("nil Recorder 的 Handler 状态码 = %d，期望 503", rec.Code)
	}
}

func TestRecorderUsesIsolatedRegistry(t *testing.T) {
	t.Parallel()

	// 连续构造两个 Recorder 不应因共享 DefaultRegisterer 冲突而 panic，且各自指标互不聚合。
	first := NewRecorder(Config{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	second := NewRecorder(Config{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	first.ObserveDispatch(StatusSucceeded, http.StatusOK, 50*time.Millisecond)

	firstBody := scrape(t, first)
	secondBody := scrape(t, second)
	if !strings.Contains(firstBody, `x1ayu_job_dispatch_total{http_code="200",status="SUCCEEDED"} 1`) {
		t.Fatalf("first 指标文本异常:\n%s", firstBody)
	}
	if strings.Contains(secondBody, `x1ayu_job_dispatch_total{http_code="200",status="SUCCEEDED"}`) {
		t.Fatalf("second 不应受 first 指标影响:\n%s", secondBody)
	}
}

func TestBacklogCollectorQueriesOnEachScrapeAndDegradesOnError(t *testing.T) {
	t.Parallel()

	var (
		mu        sync.Mutex
		calls     int
		returnErr error
		snapshot  = BacklogSnapshot{PendingRuns: 4, RetryWaitRuns: 2, RiverJobsPending: 5}
	)
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	recorder := NewRecorder(Config{
		Logger: logger,
		BacklogProvider: func(_ context.Context) (BacklogSnapshot, error) {
			mu.Lock()
			defer mu.Unlock()
			calls++
			if returnErr != nil {
				return BacklogSnapshot{}, returnErr
			}
			return snapshot, nil
		},
	})

	body := scrape(t, recorder)
	if !strings.Contains(body, `x1ayu_job_runs_backlog{status="PENDING"} 4`) {
		t.Fatalf("首次抓取积压指标异常:\n%s", body)
	}

	// 模拟数据库异常：抓取仍成功，日志记录降级告警，且 Gauge 值不变。
	mu.Lock()
	returnErr = errors.New("db unavailable")
	mu.Unlock()
	body = scrape(t, recorder)
	if !strings.Contains(body, "x1ayu_job_runs_backlog{status=\"PENDING\"} 4") {
		t.Fatalf("查询失败降级后应保持上次值且文本可解析:\n%s", body)
	}
	if !strings.Contains(logBuf.String(), "采集积压指标失败") {
		t.Fatalf("查询失败应记录降级日志: %s", logBuf.String())
	}

	mu.Lock()
	defer mu.Unlock()
	if calls != 2 {
		t.Fatalf("积压查询次数 = %d，期望每次抓取查询一次共 2 次", calls)
	}
}

func TestBacklogCollectorEnforcesQueryTimeout(t *testing.T) {
	t.Parallel()

	var (
		gotDeadline bool
		mu          sync.Mutex
	)
	recorder := NewRecorder(Config{
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		BacklogTimeout: 20 * time.Millisecond,
		BacklogProvider: func(ctx context.Context) (BacklogSnapshot, error) {
			deadline, ok := ctx.Deadline()
			mu.Lock()
			gotDeadline = ok && time.Until(deadline) <= 20*time.Millisecond && time.Until(deadline) > 0
			mu.Unlock()
			select {
			case <-ctx.Done():
				return BacklogSnapshot{}, ctx.Err()
			case <-time.After(time.Second):
				return BacklogSnapshot{PendingRuns: 999}, nil
			}
		},
	})

	start := time.Now()
	body := scrape(t, recorder)
	elapsed := time.Since(start)

	mu.Lock()
	defer mu.Unlock()
	if !gotDeadline {
		t.Fatal("积压查询 context 应携带约 20ms 截止时间")
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("抓取耗时 = %v，积压查询超时未生效", elapsed)
	}
	if !strings.Contains(body, `x1ayu_job_runs_backlog{status="PENDING"} 0`) {
		t.Fatalf("超时降级后应保持默认 0 值:\n%s", body)
	}
}

func TestBacklogProviderNilReportsZero(t *testing.T) {
	t.Parallel()

	recorder := NewRecorder(Config{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	body := scrape(t, recorder)
	for _, want := range []string{
		`x1ayu_job_runs_backlog{status="PENDING"} 0`,
		`x1ayu_job_runs_backlog{status="RETRY_WAIT"} 0`,
		"x1ayu_job_river_jobs_pending 0",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("未注入积压查询时应输出 0 值序列 %q:\n%s", want, body)
		}
	}
}

func TestObserveDispatchClampsNegativeDuration(t *testing.T) {
	t.Parallel()

	recorder := NewRecorder(Config{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	recorder.ObserveDispatch(StatusDead, -1, -5*time.Second)
	body := scrape(t, recorder)
	if !strings.Contains(body, `x1ayu_job_dispatch_total{http_code="0",status="DEAD"} 1`) {
		t.Fatalf("非法 HTTP 状态码应归一化为 0:\n%s", body)
	}
}
