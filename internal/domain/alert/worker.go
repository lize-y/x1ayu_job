package alert

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"github.com/lize-y/x1ayu_job/internal/platform/notify"
)

// Endpoint 表示接入点级告警路由所需的配置子集。
type Endpoint struct {
	ProjectID       string
	AlertMode       string
	AlertWebhookURL string
	AlertSecret     string
}

// EndpointResolver 按项目标识解析接入点告警配置。
type EndpointResolver interface {
	ResolveAlertEndpoint(ctx context.Context, projectID string) (Endpoint, error)
}

// SettingsProvider 读取全局告警配置原始记录。
type SettingsProvider interface {
	Get(ctx context.Context) (Settings, error)
}

// WorkerConfig 表示 River 告警 Worker 的构造配置。
type WorkerConfig struct {
	// Settings 为全局告警配置读取器，通常传入 *Store。
	Settings SettingsProvider
	// Endpoints 为可选接入点解析器；为空时必须提供 Pool。
	Endpoints EndpointResolver
	// Pool 为可选连接池，提供时用于直接查询 project_endpoints 告警字段。
	Pool *pgxpool.Pool
	// Aggregator 为可选内存告警聚合与退避引擎；为空时保持单条直发。
	Aggregator *Aggregator
	// NotifierFactory 为可选钉钉发送器工厂，仅用于测试注入。
	NotifierFactory NotifierFactory
	// Logger 为结构化日志器，为 nil 时使用 slog.Default()。
	Logger *slog.Logger
	// AppEnv 为告警消息中的运行环境标识。
	AppEnv string
	// Timeout 为单次钉钉请求超时，<=0 时使用默认 5 秒。
	Timeout time.Duration
}

// Worker 消费 River scheduler.alert 任务，按接入点告警模式路由并发送钉钉告警。
type Worker struct {
	river.WorkerDefaults[JobArgs]

	settings        SettingsProvider
	endpoints       EndpointResolver
	aggregator      *Aggregator
	notifierFactory NotifierFactory
	logger          *slog.Logger
	appEnv          string
	timeout         time.Duration
}

// NewAlertWorker 校验配置并创建钉钉告警 Worker。
func NewAlertWorker(cfg WorkerConfig) (*Worker, error) {
	if cfg.Settings == nil {
		return nil, errors.New("alert: 告警 Worker 缺少全局配置读取器")
	}
	resolver := cfg.Endpoints
	if resolver == nil {
		if cfg.Pool == nil {
			return nil, errors.New("alert: 告警 Worker 缺少接入点解析器或数据库连接池")
		}
		resolver = &poolEndpointResolver{pool: cfg.Pool}
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = notify.DefaultDingTalkTimeout
	}
	factory := cfg.NotifierFactory
	if factory == nil {
		factory = defaultNotifierFactory
	}
	appEnv := strings.TrimSpace(cfg.AppEnv)
	if appEnv == "" {
		appEnv = "dev"
	}
	return &Worker{
		settings:        cfg.Settings,
		endpoints:       resolver,
		aggregator:      cfg.Aggregator,
		notifierFactory: factory,
		logger:          logger,
		appEnv:          appEnv,
		timeout:         timeout,
	}, nil
}

type poolEndpointResolver struct {
	pool *pgxpool.Pool
}

func (r *poolEndpointResolver) ResolveAlertEndpoint(ctx context.Context, projectID string) (Endpoint, error) {
	var endpoint Endpoint
	err := r.pool.QueryRow(ctx, `
SELECT project_id, alert_mode, alert_webhook_url, alert_secret
FROM project_endpoints
WHERE project_id = $1
`, projectID).Scan(&endpoint.ProjectID, &endpoint.AlertMode, &endpoint.AlertWebhookURL, &endpoint.AlertSecret)
	if err != nil {
		return Endpoint{}, err
	}
	return endpoint, nil
}

// Work 处理单条任务告警事件。
//
// 解析顺序为：接入点 alert_mode -> CUSTOM 使用接入点专属机器人，GLOBAL 使用全局配置，
// DISABLED 直接跳过；全局模式下进一步校验事件开关。日志与错误信息绝不输出 Webhook 或 Secret。
func (w *Worker) Work(ctx context.Context, job *river.Job[JobArgs]) error {
	if w == nil {
		return errors.New("alert: 告警 Worker 未初始化")
	}
	if job == nil {
		return errors.New("alert: 告警任务为空")
	}
	args := job.Args
	log := w.logger.With(
		slog.String("trace_id", args.TraceID),
		slog.String("project_id", args.ProjectID),
		slog.String("job_key", args.JobKey),
		slog.String("run_id", args.RunID),
		slog.Int("attempt", args.Attempt),
		slog.String("event_type", args.EventType),
	)

	switch args.EventType {
	case EventTypeDead, EventTypeLeaseExpired:
	default:
		log.WarnContext(ctx, "忽略未知类型的告警事件")
		return nil
	}

	endpoint, err := w.endpoints.ResolveAlertEndpoint(ctx, args.ProjectID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			log.WarnContext(ctx, "告警事件对应接入点不存在，跳过发送")
			return nil
		}
		return fmt.Errorf("alert: 解析接入点告警配置失败: %w", err)
	}

	mode := strings.ToUpper(strings.TrimSpace(endpoint.AlertMode))
	if mode == "" {
		mode = notify.AlertModeGlobal
	}
	if mode == notify.AlertModeDisabled {
		log.DebugContext(ctx, "接入点已关闭告警，跳过发送")
		return nil
	}

	var (
		webhookURL string
		secret     string
	)
	switch mode {
	case notify.AlertModeCustom:
		webhookURL = strings.TrimSpace(endpoint.AlertWebhookURL)
		secret = endpoint.AlertSecret
		if webhookURL == "" {
			log.WarnContext(ctx, "接入点自定义告警未配置 Webhook，跳过发送")
			return nil
		}
	case notify.AlertModeGlobal:
		settings, settingsErr := w.settings.Get(ctx)
		if settingsErr != nil {
			return fmt.Errorf("alert: 读取全局告警配置失败: %w", settingsErr)
		}
		if !settings.Enabled {
			log.DebugContext(ctx, "全局告警已关闭，跳过发送")
			return nil
		}
		switch args.EventType {
		case EventTypeDead:
			if !settings.NotifyOnDead {
				log.DebugContext(ctx, "全局配置未开启 DEAD 告警，跳过发送")
				return nil
			}
		case EventTypeLeaseExpired:
			if !settings.NotifyOnLeaseExpired {
				log.DebugContext(ctx, "全局配置未开启租约超时告警，跳过发送")
				return nil
			}
		}
		webhookURL = strings.TrimSpace(settings.WebhookURL)
		secret = settings.Secret
		if webhookURL == "" {
			log.DebugContext(ctx, "全局告警未配置 Webhook，跳过发送")
			return nil
		}
	default:
		log.WarnContext(ctx, "接入点告警模式非法，跳过发送")
		return nil
	}

	occurredAt := args.OccurredAt
	if occurredAt.IsZero() {
		occurredAt = time.Now().UTC()
	}
	if w.aggregator != nil {
		if submitErr := w.aggregator.Submit(ctx, Target{
			WebhookURL: webhookURL,
			Secret:     secret,
		}, Event{
			TraceID:      args.TraceID,
			EventType:    args.EventType,
			ProjectID:    args.ProjectID,
			JobKey:       args.JobKey,
			RunID:        args.RunID,
			Attempt:      args.Attempt,
			ErrorMessage: args.ErrorMessage,
			OccurredAt:   occurredAt,
		}); submitErr != nil {
			log.WarnContext(ctx, "提交钉钉告警到聚合器失败", slog.String("error", submitErr.Error()))
			return submitErr
		}
		return nil
	}

	notifier, err := w.notifierFactory(webhookURL, secret, w.timeout)
	if err != nil {
		return errors.New("alert: 初始化钉钉告警发送器失败")
	}

	title, level := alertTitleAndLevel(args.EventType)
	alert := notify.Alert{
		Title:      title,
		Level:      level,
		Env:        w.appEnv,
		ProjectID:  args.ProjectID,
		JobKey:     args.JobKey,
		RunID:      args.RunID,
		Attempt:    args.Attempt,
		TraceID:    args.TraceID,
		Summary:    args.ErrorMessage,
		OccurredAt: occurredAt,
	}
	if err := notifier.Send(ctx, alert); err != nil {
		log.WarnContext(ctx, "发送钉钉告警失败", slog.String("error", err.Error()))
		return fmt.Errorf("alert: 发送钉钉告警失败: %w", err)
	}
	log.InfoContext(ctx, "钉钉告警发送成功")
	return nil
}
