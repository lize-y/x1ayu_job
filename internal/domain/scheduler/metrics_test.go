package scheduler

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/lize-y/x1ayu_job/pkg/contract"
)

// dispatchMetricCall 记录一次 ObserveDispatch 调用，供单测断言。
type dispatchMetricCall struct {
	status     string
	httpStatus int
	duration   time.Duration
}

// leaseMetricCall 记录一次 IncLeaseReclaimed 调用，供单测断言。
type leaseMetricCall struct {
	stage  string
	action string
}

// fakeMetricsRecorder 实现 MetricsRecorder，按调用顺序记录全部观测事件。
type fakeMetricsRecorder struct {
	mu         sync.Mutex
	dispatches []dispatchMetricCall
	leases     []leaseMetricCall
}

func (f *fakeMetricsRecorder) ObserveDispatch(status string, httpStatus int, duration time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dispatches = append(f.dispatches, dispatchMetricCall{status: status, httpStatus: httpStatus, duration: duration})
}

func (f *fakeMetricsRecorder) IncLeaseReclaimed(stage, action string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.leases = append(f.leases, leaseMetricCall{stage: stage, action: action})
}

func (f *fakeMetricsRecorder) dispatchSnapshot() []dispatchMetricCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]dispatchMetricCall(nil), f.dispatches...)
}

func (f *fakeMetricsRecorder) leaseSnapshot() []leaseMetricCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]leaseMetricCall(nil), f.leases...)
}

// newMetricsTestDispatcher 构造注入固定耗时函数与 metrics 替身的下发器。
func newMetricsTestDispatcher(t *testing.T, store DispatchStore, recorder MetricsRecorder, duration time.Duration) *Dispatcher {
	t.Helper()
	dispatcher, err := NewDispatcher(DispatcherConfig{
		Store:           store,
		CallbackBaseURL: testCallbackBaseURL,
		Now:             testNow,
		NowDuration:     func(time.Time) time.Duration { return duration },
		Metrics:         recorder,
		Backoff: BackoffPolicy{
			Base:        time.Second,
			Max:         10 * time.Second,
			JitterRatio: 0,
		},
	})
	if err != nil {
		t.Fatalf("NewDispatcher() 返回错误: %v", err)
	}
	return dispatcher
}

func TestDispatcherObserveDispatchMetrics(t *testing.T) {
	t.Parallel()

	const fixedDuration = 80 * time.Millisecond
	tests := []struct {
		name       string
		httpStatus int
		allowAsync bool
		maxRetries int
		respond    func(w http.ResponseWriter)
		wantStatus string
	}{
		{
			name:       "200 同步成功记录 SUCCEEDED 与 200",
			httpStatus: http.StatusOK,
			respond:    func(w http.ResponseWriter) { w.WriteHeader(http.StatusOK) },
			wantStatus: RunStatusSucceeded,
		},
		{
			name:       "202 异步受理记录 ACCEPTED_202 与 202",
			httpStatus: http.StatusAccepted,
			allowAsync: true,
			respond:    func(w http.ResponseWriter) { w.WriteHeader(http.StatusAccepted) },
			wantStatus: RunStatusAccepted,
		},
		{
			name:       "500 未达上限安排重试记录 RETRY_WAIT 与 500",
			httpStatus: http.StatusInternalServerError,
			maxRetries: 3,
			respond:    func(w http.ResponseWriter) { w.WriteHeader(http.StatusInternalServerError) },
			wantStatus: RunStatusRetryWait,
		},
		{
			name:       "500 已达上限转死信记录 DEAD 与 500",
			httpStatus: http.StatusInternalServerError,
			maxRetries: 1,
			respond:    func(w http.ResponseWriter) { w.WriteHeader(http.StatusInternalServerError) },
			wantStatus: RunStatusDead,
		},
		{
			name:       "400 不可重试转死信记录 DEAD 与 400",
			httpStatus: http.StatusBadRequest,
			respond:    func(w http.ResponseWriter) { w.WriteHeader(http.StatusBadRequest) },
			wantStatus: RunStatusDead,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			server, _ := newContractServer(t, func(w http.ResponseWriter, _ *http.Request, _ contract.TriggerRequest) {
				tt.respond(w)
			})
			def := baseJobDef()
			def.AllowAsync = tt.allowAsync
			store := &fakeDispatchStore{endpoint: baseEndpoint(server.URL), jobDef: def}
			recorder := &fakeMetricsRecorder{}
			dispatcher := newMetricsTestDispatcher(t, store, recorder, fixedDuration)
			run := baseClaimedRun()
			if tt.maxRetries > 0 {
				run.MaxRetries = tt.maxRetries
			}
			if err := dispatcher.Dispatch(context.Background(), run); err != nil {
				t.Fatalf("Dispatch() 返回错误: %v", err)
			}

			calls := recorder.dispatchSnapshot()
			if len(calls) != 1 {
				t.Fatalf("ObserveDispatch 调用次数 = %d，期望 1", len(calls))
			}
			if calls[0].status != tt.wantStatus || calls[0].httpStatus != tt.httpStatus || calls[0].duration != fixedDuration {
				t.Fatalf("ObserveDispatch 入参 = %+v，期望 status=%s http=%d duration=%v",
					calls[0], tt.wantStatus, tt.httpStatus, fixedDuration)
			}
			if leases := recorder.leaseSnapshot(); len(leases) != 0 {
				t.Fatalf("下发路径不应触发租约回收指标: %+v", leases)
			}
		})
	}
}

func TestDispatcherObserveDispatchMetricsOnNetworkError(t *testing.T) {
	t.Parallel()

	// 使用已关闭端口模拟网络错误，HTTP 状态码应为 0。
	server, _ := newContractServer(t, func(w http.ResponseWriter, _ *http.Request, _ contract.TriggerRequest) {
		w.WriteHeader(http.StatusOK)
	})
	baseURL := server.URL
	server.Close()

	const fixedDuration = 120 * time.Millisecond
	recorder := &fakeMetricsRecorder{}
	dispatcher := newMetricsTestDispatcher(t, &fakeDispatchStore{
		endpoint: baseEndpoint(baseURL),
		jobDef:   baseJobDef(),
	}, recorder, fixedDuration)
	// 重试上限设为 1，网络失败转 DEAD 便于断言终态。
	run := baseClaimedRun()
	run.MaxRetries = 1
	if err := dispatcher.Dispatch(context.Background(), run); err != nil {
		t.Fatalf("Dispatch() 返回错误: %v", err)
	}
	calls := recorder.dispatchSnapshot()
	if len(calls) != 1 || calls[0].httpStatus != 0 || calls[0].status != RunStatusDead || calls[0].duration != fixedDuration {
		t.Fatalf("网络失败应记录 http_code=0 与 DEAD: %+v", calls)
	}
}

func TestDispatcherObserveDispatchSkippedWhenStateTransitionFails(t *testing.T) {
	t.Parallel()

	// 下游返回 200 但落库推进失败时，状态未落定，不应计入 SUCCEEDED，避免指标虚增。
	server, _ := newContractServer(t, func(w http.ResponseWriter, _ *http.Request, _ contract.TriggerRequest) {
		w.WriteHeader(http.StatusOK)
	})
	store := &fakeDispatchStore{
		endpoint:       baseEndpoint(server.URL),
		jobDef:         baseJobDef(),
		syncSuccessErr: errors.New("state conflict"),
	}
	recorder := &fakeMetricsRecorder{}
	dispatcher := newMetricsTestDispatcher(t, store, recorder, 10*time.Millisecond)
	if err := dispatcher.Dispatch(context.Background(), baseClaimedRun()); err == nil {
		t.Fatal("状态推进失败时 Dispatch 应返回错误")
	}
	if calls := recorder.dispatchSnapshot(); len(calls) != 0 {
		t.Fatalf("状态推进失败时不应记录投递指标: %+v", calls)
	}
}

func TestDispatcherNilMetricsRecorderIsSafe(t *testing.T) {
	t.Parallel()

	server, _ := newContractServer(t, func(w http.ResponseWriter, _ *http.Request, _ contract.TriggerRequest) {
		w.WriteHeader(http.StatusOK)
	})
	store := &fakeDispatchStore{endpoint: baseEndpoint(server.URL), jobDef: baseJobDef()}
	dispatcher := newTestDispatcher(t, store, testCallbackBaseURL, nil)
	if err := dispatcher.Dispatch(context.Background(), baseClaimedRun()); err != nil {
		t.Fatalf("未注入指标采集器时 Dispatch 应正常工作: %v", err)
	}
}
