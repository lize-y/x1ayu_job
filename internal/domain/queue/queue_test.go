package queue

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/riverqueue/river"

	"github.com/lize-y/x1ayu_job/internal/domain/scheduler"
	"github.com/lize-y/x1ayu_job/internal/platform/notify"
)

type fakeSettingsProvider struct {
	settings AlertSettings
	err      error
}

func (f *fakeSettingsProvider) Get(_ context.Context) (AlertSettings, error) {
	if f.err != nil {
		return AlertSettings{}, f.err
	}
	return f.settings, nil
}

type fakeEndpointResolver struct {
	endpoint AlertEndpoint
	err      error
}

func (f *fakeEndpointResolver) ResolveAlertEndpoint(_ context.Context, _ string) (AlertEndpoint, error) {
	if f.err != nil {
		return AlertEndpoint{}, f.err
	}
	return f.endpoint, nil
}

type sentAlert struct {
	alert notify.Alert
}

type fakeNotifier struct {
	alerts *[]sentAlert
	err    error
}

func (f *fakeNotifier) Send(_ context.Context, alert notify.Alert) error {
	if f.err != nil {
		return f.err
	}
	*f.alerts = append(*f.alerts, sentAlert{alert: alert})
	return nil
}

func TestAlertJobArgs(t *testing.T) {
	t.Parallel()

	args := AlertJobArgs{
		TraceID:      "trace-1",
		EventType:    EventTypeDead,
		ProjectID:    "order-center",
		JobKey:       "close-order",
		RunID:        "run-1",
		Attempt:      2,
		ErrorMessage: "http status 500",
		OccurredAt:   time.Date(2026, 12, 27, 1, 2, 3, 0, time.UTC),
	}
	if args.Kind() != "scheduler.alert" {
		t.Fatalf("Kind() = %q，期望 scheduler.alert", args.Kind())
	}
	if opts := args.InsertOpts(); opts.MaxAttempts <= 0 {
		t.Fatalf("InsertOpts.MaxAttempts = %d，期望大于 0", opts.MaxAttempts)
	}
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("序列化 AlertJobArgs 失败: %v", err)
	}
	for _, key := range []string{
		`"trace_id":"trace-1"`,
		`"event_type":"DEAD"`,
		`"project_id":"order-center"`,
		`"job_key":"close-order"`,
		`"run_id":"run-1"`,
		`"attempt":2`,
		`"error_message":"http status 500"`,
		`"occurred_at":"2026-12-27T01:02:03Z"`,
	} {
		if !strings.Contains(string(raw), key) {
			t.Fatalf("JSON 缺少字段 %s: %s", key, string(raw))
		}
	}
}

func TestEnqueuerValidation(t *testing.T) {
	t.Parallel()

	var nilEnqueuer *Enqueuer
	if _, err := nilEnqueuer.InsertTx(context.Background(), nil, AlertJobArgs{}, nil); err == nil {
		t.Fatal("nil Enqueuer 应返回错误")
	}
	enqueuer := NewEnqueuer(nil)
	if _, err := enqueuer.InsertTx(context.Background(), nil, AlertJobArgs{}, nil); err == nil {
		t.Fatal("未初始化 River 客户端应返回错误")
	}
	if err := enqueuer.EnqueueAlertTx(context.Background(), nil, scheduler.AlertEvent{}); err == nil {
		t.Fatal("空事件类型应返回错误")
	}
}

func TestMaskAlertSettingsDoesNotLeakSecrets(t *testing.T) {
	t.Parallel()

	const token = "TOP_SECRET_ACCESS_TOKEN"
	const secret = "SEC_TOP_SECRET_SIGN_KEY"
	settings := AlertSettings{
		ID:                      1,
		Enabled:                 true,
		WebhookURL:              "https://oapi.dingtalk.com/robot/send?access_token=" + token,
		Secret:                  secret,
		NotifyOnDead:            true,
		NotifyOnLeaseExpired:    false,
		NotifyOnConsecutiveFail: true,
		UpdatedAt:               time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC),
	}
	view := MaskAlertSettings(settings)
	if !view.WebhookConfigured || !view.SecretConfigured {
		t.Fatalf("脱敏视图应标记已配置: %+v", view)
	}
	if strings.Contains(view.WebhookURLMasked, token) || strings.Contains(view.WebhookURLMasked, "TOP_SECRET") {
		t.Fatalf("脱敏 Webhook 泄露 Token: %q", view.WebhookURLMasked)
	}
	raw, err := json.Marshal(view)
	if err != nil {
		t.Fatalf("序列化脱敏视图失败: %v", err)
	}
	if strings.Contains(string(raw), token) || strings.Contains(string(raw), secret) {
		t.Fatalf("脱敏视图 JSON 泄露敏感信息: %s", string(raw))
	}
	if got := MaskWebhookURL("not a url"); got != "[REDACTED]" {
		t.Fatalf("非法 Webhook 脱敏结果 = %q", got)
	}
	if got := MaskWebhookURL("  "); got != "" {
		t.Fatalf("空 Webhook 脱敏结果 = %q", got)
	}
}

func TestAlertWorkerRoutingAndSwitches(t *testing.T) {
	t.Parallel()

	const globalWebhook = "https://oapi.dingtalk.com/robot/send?access_token=GLOBAL_TOKEN"
	const globalSecret = "SEC_GLOBAL"
	const customWebhook = "https://oapi.dingtalk.com/robot/send?access_token=CUSTOM_TOKEN"
	const customSecret = "SEC_CUSTOM"

	tests := []struct {
		name        string
		endpoint    AlertEndpoint
		settings    AlertSettings
		eventType   string
		wantSends   int
		wantWebhook string
		wantSecret  string
		wantErr     bool
	}{
		{
			name: "DISABLED 跳过",
			endpoint: AlertEndpoint{
				ProjectID:       "p1",
				AlertMode:       scheduler.AlertModeDisabled,
				AlertWebhookURL: customWebhook,
			},
			settings:  AlertSettings{Enabled: true, WebhookURL: globalWebhook},
			eventType: EventTypeDead,
		},
		{
			name: "CUSTOM 使用接入点专属机器人",
			endpoint: AlertEndpoint{
				ProjectID:       "p1",
				AlertMode:       scheduler.AlertModeCustom,
				AlertWebhookURL: customWebhook,
				AlertSecret:     customSecret,
			},
			settings:    AlertSettings{Enabled: true, WebhookURL: globalWebhook},
			eventType:   EventTypeDead,
			wantSends:   1,
			wantWebhook: customWebhook,
			wantSecret:  customSecret,
		},
		{
			name: "CUSTOM 未配置 Webhook 跳过且不回退全局",
			endpoint: AlertEndpoint{
				ProjectID: "p1",
				AlertMode: scheduler.AlertModeCustom,
			},
			settings:  AlertSettings{Enabled: true, WebhookURL: globalWebhook},
			eventType: EventTypeDead,
		},
		{
			name: "GLOBAL 使用全局配置发送 DEAD",
			endpoint: AlertEndpoint{
				ProjectID: "p1",
				AlertMode: scheduler.AlertModeGlobal,
			},
			settings: AlertSettings{
				Enabled:              true,
				WebhookURL:           globalWebhook,
				Secret:               globalSecret,
				NotifyOnDead:         true,
				NotifyOnLeaseExpired: true,
			},
			eventType:   EventTypeDead,
			wantSends:   1,
			wantWebhook: globalWebhook,
			wantSecret:  globalSecret,
		},
		{
			name: "GLOBAL 未开启 DEAD 开关跳过",
			endpoint: AlertEndpoint{
				ProjectID: "p1",
				AlertMode: scheduler.AlertModeGlobal,
			},
			settings: AlertSettings{
				Enabled:              true,
				WebhookURL:           globalWebhook,
				Secret:               globalSecret,
				NotifyOnDead:         false,
				NotifyOnLeaseExpired: true,
			},
			eventType: EventTypeDead,
		},
		{
			name: "GLOBAL 未开启 LEASE_EXPIRED 开关跳过",
			endpoint: AlertEndpoint{
				ProjectID: "p1",
				AlertMode: scheduler.AlertModeGlobal,
			},
			settings: AlertSettings{
				Enabled:              true,
				WebhookURL:           globalWebhook,
				Secret:               globalSecret,
				NotifyOnDead:         true,
				NotifyOnLeaseExpired: false,
			},
			eventType: EventTypeLeaseExpired,
		},
		{
			name: "GLOBAL 发送 LEASE_EXPIRED",
			endpoint: AlertEndpoint{
				ProjectID: "p1",
				AlertMode: scheduler.AlertModeGlobal,
			},
			settings: AlertSettings{
				Enabled:              true,
				WebhookURL:           globalWebhook,
				Secret:               globalSecret,
				NotifyOnDead:         true,
				NotifyOnLeaseExpired: true,
			},
			eventType:   EventTypeLeaseExpired,
			wantSends:   1,
			wantWebhook: globalWebhook,
			wantSecret:  globalSecret,
		},
		{
			name: "GLOBAL 总开关关闭跳过",
			endpoint: AlertEndpoint{
				ProjectID: "p1",
				AlertMode: scheduler.AlertModeGlobal,
			},
			settings: AlertSettings{
				Enabled:              false,
				WebhookURL:           globalWebhook,
				Secret:               globalSecret,
				NotifyOnDead:         true,
				NotifyOnLeaseExpired: true,
			},
			eventType: EventTypeDead,
		},
		{
			name: "GLOBAL 未配置 Webhook 安全降级",
			endpoint: AlertEndpoint{
				ProjectID: "p1",
				AlertMode: scheduler.AlertModeGlobal,
			},
			settings: AlertSettings{
				Enabled:              true,
				NotifyOnDead:         true,
				NotifyOnLeaseExpired: true,
			},
			eventType: EventTypeDead,
		},
		{
			name: "未知事件类型跳过",
			endpoint: AlertEndpoint{
				ProjectID:       "p1",
				AlertMode:       scheduler.AlertModeCustom,
				AlertWebhookURL: customWebhook,
			},
			settings:  AlertSettings{Enabled: true, WebhookURL: globalWebhook},
			eventType: "UNKNOWN",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var sent []sentAlert
			var gotWebhook, gotSecret string
			var logBuf bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
			worker, err := NewAlertWorker(AlertWorkerConfig{
				Settings:  &fakeSettingsProvider{settings: tt.settings},
				Endpoints: &fakeEndpointResolver{endpoint: tt.endpoint},
				NotifierFactory: func(webhookURL, secret string, _ time.Duration) (notify.Notifier, error) {
					gotWebhook = webhookURL
					gotSecret = secret
					return &fakeNotifier{alerts: &sent}, nil
				},
				Logger:  logger,
				AppEnv:  "test",
				Timeout: time.Second,
			})
			if err != nil {
				t.Fatalf("NewAlertWorker 返回错误: %v", err)
			}
			occurredAt := time.Date(2026, 12, 27, 2, 3, 4, 0, time.UTC)
			job := &river.Job[AlertJobArgs]{Args: AlertJobArgs{
				TraceID:      "trace-worker-1",
				EventType:    tt.eventType,
				ProjectID:    "p1",
				JobKey:       "job-1",
				RunID:        "run-1",
				Attempt:      3,
				ErrorMessage: "downstream failed",
				OccurredAt:   occurredAt,
			}}
			err = worker.Work(context.Background(), job)
			if tt.wantErr && err == nil {
				t.Fatal("期望返回错误")
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("Work 返回错误: %v", err)
			}
			if len(sent) != tt.wantSends {
				t.Fatalf("发送次数 = %d，期望 %d", len(sent), tt.wantSends)
			}
			if tt.wantSends > 0 {
				if gotWebhook != tt.wantWebhook || gotSecret != tt.wantSecret {
					t.Fatal("告警路由使用了错误的机器人凭据")
				}
				alert := sent[0].alert
				if alert.TraceID != "trace-worker-1" || alert.ProjectID != "p1" || alert.JobKey != "job-1" ||
					alert.RunID != "run-1" || alert.Attempt != 3 || alert.Summary != "downstream failed" ||
					alert.Env != "test" || !alert.OccurredAt.Equal(occurredAt) {
					t.Fatalf("告警内容异常: %+v", alert)
				}
			}
			logs := logBuf.String()
			for _, forbidden := range []string{"GLOBAL_TOKEN", "CUSTOM_TOKEN", "SEC_GLOBAL", "SEC_CUSTOM"} {
				if strings.Contains(logs, forbidden) {
					t.Fatalf("日志泄露敏感凭据 %q: %s", forbidden, logs)
				}
			}
		})
	}
}

func TestAlertWorkerLogsAssociationFieldsWithoutSecrets(t *testing.T) {
	t.Parallel()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	var sent []sentAlert
	worker, err := NewAlertWorker(AlertWorkerConfig{
		Settings: &fakeSettingsProvider{settings: AlertSettings{
			Enabled:      true,
			WebhookURL:   "https://oapi.dingtalk.com/robot/send?access_token=LOG_SECRET_TOKEN",
			Secret:       "SEC_LOG_SECRET",
			NotifyOnDead: true,
		}},
		Endpoints: &fakeEndpointResolver{endpoint: AlertEndpoint{
			ProjectID: "order-center",
			AlertMode: scheduler.AlertModeGlobal,
		}},
		NotifierFactory: func(_, _ string, _ time.Duration) (notify.Notifier, error) {
			return &fakeNotifier{alerts: &sent, err: errors.New("send failed")}, nil
		},
		Logger: logger,
	})
	if err != nil {
		t.Fatalf("NewAlertWorker 返回错误: %v", err)
	}
	job := &river.Job[AlertJobArgs]{Args: AlertJobArgs{
		TraceID:      "trace-log-1",
		EventType:    EventTypeDead,
		ProjectID:    "order-center",
		JobKey:       "close-order",
		RunID:        "run-log-1",
		Attempt:      2,
		ErrorMessage: "boom",
	}}
	if workErr := worker.Work(context.Background(), job); workErr == nil {
		t.Fatal("发送失败应返回错误触发 River 重试")
	}
	logs := logBuf.String()
	for _, want := range []string{
		`"trace_id":"trace-log-1"`,
		`"project_id":"order-center"`,
		`"job_key":"close-order"`,
		`"run_id":"run-log-1"`,
		`"attempt":2`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("日志缺少关联字段 %s: %s", want, logs)
		}
	}
	if strings.Contains(logs, "LOG_SECRET_TOKEN") || strings.Contains(logs, "SEC_LOG_SECRET") {
		t.Fatalf("日志泄露 Webhook 或 Secret: %s", logs)
	}
}

func TestAlertWorkerResolveErrors(t *testing.T) {
	t.Parallel()

	worker, err := NewAlertWorker(AlertWorkerConfig{
		Settings:  &fakeSettingsProvider{settings: AlertSettings{Enabled: true}},
		Endpoints: &fakeEndpointResolver{err: errors.New("db down")},
	})
	if err != nil {
		t.Fatalf("NewAlertWorker 返回错误: %v", err)
	}
	job := &river.Job[AlertJobArgs]{Args: AlertJobArgs{EventType: EventTypeDead, ProjectID: "p1"}}
	if workErr := worker.Work(context.Background(), job); workErr == nil {
		t.Fatal("查询接入点失败应返回错误触发重试")
	}

	worker2, err := NewAlertWorker(AlertWorkerConfig{
		Settings:  &fakeSettingsProvider{err: errors.New("settings down")},
		Endpoints: &fakeEndpointResolver{endpoint: AlertEndpoint{ProjectID: "p1", AlertMode: scheduler.AlertModeGlobal}},
	})
	if err != nil {
		t.Fatalf("NewAlertWorker 返回错误: %v", err)
	}
	if workErr := worker2.Work(context.Background(), job); workErr == nil {
		t.Fatal("读取全局配置失败应返回错误触发重试")
	}
}
