package scheduler_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lize-y/x1ayu_job/internal/domain/alert"
	"github.com/lize-y/x1ayu_job/internal/domain/scheduler"
	"github.com/lize-y/x1ayu_job/internal/platform/observability"
	"github.com/lize-y/x1ayu_job/pkg/contract"
	"github.com/lize-y/x1ayu_job/pkg/jobsdk"
)

// TestTraceIDEndToEndDispatchCallbackAlert 验证 TraceID 贯穿主链路：
// 手动触发写入 job_runs.trace_id -> Dispatcher 下发 X-Trace-ID -> jobsdk 验签中间件读取并注入
// TriggerContext -> 异步回调透传 X-Trace-ID -> 回调失败进入 DEAD 时 River 告警 JobArgs 携带同一 TraceID。
func TestTraceIDEndToEndDispatchCallbackAlert(t *testing.T) {
	pool := newAlertIntegrationPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// 使用真实的 alert.Enqueuer 完成 AlertEvent -> River JobArgs 转换。
	store, storeErr := scheduler.NewStoreWithAlertEnqueuer(pool, newAlertRiverEnqueuer(t, pool))
	if storeErr != nil {
		t.Fatalf("创建调度存储失败: %v", storeErr)
	}

	const (
		projectID = "trace-e2e-project"
		jobKey    = "trace-e2e-job"
		secret    = "trace-e2e-secret"
		traceID   = "trace-e2e-full-chain-001"
	)

	cleanupProject := func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		if _, execErr := pool.Exec(cleanupCtx, `DELETE FROM river_job WHERE kind = $1 AND args->>'project_id' = $2`, alert.JobKind, projectID); execErr != nil {
			t.Logf("清理 River 告警任务失败: %v", execErr)
		}
		for _, stmt := range []string{
			`DELETE FROM job_attempts WHERE run_id IN (SELECT run_id FROM job_runs WHERE project_id = $1)`,
			`DELETE FROM job_runs WHERE project_id = $1`,
			`DELETE FROM job_definitions WHERE project_id = $1`,
			`DELETE FROM project_endpoints WHERE project_id = $1`,
		} {
			if _, execErr := pool.Exec(cleanupCtx, stmt, projectID); execErr != nil {
				t.Logf("清理测试数据失败: %v", execErr)
			}
		}
	}
	t.Cleanup(cleanupProject)
	cleanupProject()

	// 回调端点：使用真实 Store.ApplyCallback 与 httpcallback 同款令牌/项目归属校验，并回写 X-Trace-ID。
	callbackServer := httptest.NewServer(observability.TraceWithLogger(
		slog.New(slog.NewJSONHandler(io.Discard, nil)),
		traceCallbackEndpoint(store),
	))
	t.Cleanup(callbackServer.Close)

	if _, execErr := store.CreateEndpoint(ctx, scheduler.CreateEndpointParams{
		ProjectID:     projectID,
		Name:          "TraceID 端到端测试接入点",
		BaseURL:       "http://127.0.0.1:1",
		ActiveKeyID:   "k_e2e_v1",
		ActiveSecret:  secret,
		HTTPTimeoutMS: 2000,
	}); execErr != nil {
		t.Fatalf("创建接入点失败: %v", execErr)
	}
	if _, defErr := store.CreateJobDefinition(ctx, scheduler.CreateJobDefinitionParams{
		ProjectID:           projectID,
		JobKey:              jobKey,
		Name:                "TraceID 端到端异步任务",
		TargetPath:          "/jobs/async",
		HTTPMethod:          scheduler.HTTPMethodPost,
		ScheduleType:        scheduler.ScheduleTypeManual,
		MaxRetries:          1,
		AllowAsync:          true,
		DispatchLeaseTTLSec: 10,
		AcceptedLeaseTTLSec: 60,
	}); defErr != nil {
		t.Fatalf("创建任务定义失败: %v", defErr)
	}

	// Mock 网关：使用 jobsdk.VerifyMiddleware 验签，读取 X-Trace-ID 后异步回调时透传。
	var seenTraceID = make(chan string, 1)
	callbackClient := jobsdk.NewCallbackClient(nil)
	verifyCfg := jobsdk.VerifyConfig{
		ProjectID:    projectID,
		ActiveKeyID:  "k_e2e_v1",
		ActiveSecret: secret,
		NonceStore:   jobsdk.NewMemoryNonceStore(),
	}
	gatewayHandler := jobsdk.VerifyMiddleware(verifyCfg)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		info, ok := jobsdk.TriggerFromContext(r.Context())
		if !ok {
			t.Errorf("网关未获取到 TriggerContext")
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		seenTraceID <- info.TraceID
		jobsdk.WriteAccepted(w, "accepted", map[string]any{"run_id": info.Request.RunID})
		// 模拟异步受理后回调失败（retryable=false → 直接死信）。
		baseCtx := context.WithoutCancel(r.Context())
		go func(reportCtx context.Context) {
			reportCtx, cancelReport := context.WithTimeout(reportCtx, 5*time.Second)
			defer cancelReport()
			reportCtx = jobsdk.WithTriggerContext(reportCtx, info)
			retryable := false
			if reportErr := callbackClient.Report(reportCtx, info.CallbackURL, info.Request.ProjectID, info.CallbackToken, "",
				contract.CallbackRequest{
					RunID:     info.Request.RunID,
					Attempt:   info.Request.Attempt,
					Status:    contract.CallbackStatusFailed,
					Message:   "trace e2e failed",
					Retryable: &retryable,
				}); reportErr != nil {
				t.Logf("异步回调发送失败: %v", reportErr)
			}
		}(baseCtx)
	}))
	gateway := httptest.NewServer(gatewayHandler)
	t.Cleanup(gateway.Close)

	// 将接入点 BaseURL 切到真实网关（需要直接 SQL，UpdateEndpoint 保留原字段）。
	if _, execErr := pool.Exec(ctx, `UPDATE project_endpoints SET base_url = $2 WHERE project_id = $1`, projectID, gateway.URL); execErr != nil {
		t.Fatalf("更新接入点 BaseURL 失败: %v", execErr)
	}

	// 手动触发入口（模拟 httpadmin）：继承请求 context 中的 TraceID。
	triggerCtx := observability.WithTraceID(ctx, traceID)
	run, err := store.CreateManualRun(triggerCtx, scheduler.CreateManualRunParams{
		ProjectID:      projectID,
		JobKey:         jobKey,
		IdempotencyKey: fmt.Sprintf("%s:%s:trace-e2e", projectID, jobKey),
		TraceID:        observability.TraceIDFromContext(triggerCtx),
		ScheduledAt:    time.Now().UTC().Add(-time.Second),
	})
	if err != nil {
		t.Fatalf("创建手动执行记录失败: %v", err)
	}
	if run.TraceID != traceID {
		t.Fatalf("job_runs.trace_id = %q，期望 %q", run.TraceID, traceID)
	}

	dispatcher, err := scheduler.NewDispatcher(scheduler.DispatcherConfig{
		Store:           store,
		Logger:          slog.New(slog.NewJSONHandler(io.Discard, nil)),
		CallbackBaseURL: callbackServer.URL + "/api/v1/callbacks/runs",
	})
	if err != nil {
		t.Fatalf("创建 Dispatcher 失败: %v", err)
	}

	claimed, err := store.ClaimDueRuns(ctx, 100, 5*time.Second)
	if err != nil {
		t.Fatalf("抢占执行记录失败: %v", err)
	}
	var target scheduler.ClaimedRun
	found := false
	for i := range claimed {
		if claimed[i].RunID == run.RunID {
			target = claimed[i]
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("未抢占到目标执行记录 %s", run.RunID)
	}
	if dispatchErr := dispatcher.Dispatch(ctx, target); dispatchErr != nil {
		t.Fatalf("Dispatch() 返回错误: %v", dispatchErr)
	}

	// 1) 网关收到的 X-Trace-ID 与触发 TraceID 一致。
	select {
	case got := <-seenTraceID:
		if got != traceID {
			t.Fatalf("网关收到的 X-Trace-ID = %q，期望 %q", got, traceID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("网关未收到触发请求")
	}

	// 2) 等待异步回调推进状态为 DEAD，并断言 River 告警 JobArgs 携带原 TraceID。
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		current, getErr := store.GetRunByRunID(ctx, run.RunID)
		if getErr != nil {
			t.Fatalf("查询执行记录失败: %v", getErr)
		}
		if current.Status == scheduler.RunStatusDead {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	current, err := store.GetRunByRunID(ctx, run.RunID)
	if err != nil {
		t.Fatalf("查询执行记录失败: %v", err)
	}
	if current.Status != scheduler.RunStatusDead {
		t.Fatalf("回调失败后状态 = %q，期望 DEAD", current.Status)
	}

	var alertTraceID string
	var argsRaw []byte
	queryErr := pool.QueryRow(ctx, `
SELECT args->>'trace_id', args
FROM river_job
WHERE kind = $1 AND args->>'run_id' = $2
ORDER BY id DESC
LIMIT 1
`, alert.JobKind, run.RunID).Scan(&alertTraceID, &argsRaw)
	if queryErr != nil {
		t.Fatalf("查询 River 告警任务失败: %v", queryErr)
	}
	if alertTraceID != traceID {
		t.Fatalf("River 告警 JobArgs.TraceID = %q，期望 %q", alertTraceID, traceID)
	}
	var args alert.JobArgs
	if unmarshalErr := json.Unmarshal(argsRaw, &args); unmarshalErr != nil {
		t.Fatalf("解析告警 JobArgs 失败: %v", unmarshalErr)
	}
	if args.TraceID != traceID || args.EventType != alert.EventTypeDead || args.RunID != run.RunID {
		t.Fatalf("告警 JobArgs 异常: %+v", args)
	}
}

// traceCallbackEndpoint 构造一个最小但真实落库的回调 HTTP 端点，校验请求头与路径后调用 Store.ApplyCallback。
func traceCallbackEndpoint(store *scheduler.Store) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/callbacks/runs/{run_id}", func(w http.ResponseWriter, r *http.Request) {
		runID := strings.TrimSpace(r.PathValue("run_id"))
		projectID := strings.TrimSpace(r.Header.Get(contract.HeaderProjectID))
		callbackToken := strings.TrimSpace(r.Header.Get(contract.HeaderCallbackToken))
		var req contract.CallbackRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64*1024)).Decode(&req); err != nil || req.RunID != runID {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if _, err := store.ApplyCallback(r.Context(), scheduler.CallbackParams{
			RunID:         runID,
			ProjectID:     projectID,
			CallbackToken: callbackToken,
			Attempt:       req.Attempt,
			Status:        req.Status,
			Code:          req.Code,
			Message:       req.Message,
			Retryable:     req.Retryable,
			FinishedAt:    req.FinishedAt,
			Backoff:       scheduler.DefaultBackoffPolicy(),
		}); err != nil {
			w.WriteHeader(http.StatusConflict)
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]string{"code": contract.ResponseCodeOK})
	})
	return mux
}
