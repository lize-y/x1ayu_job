package queue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lize-y/x1ayu_job/internal/platform/notify"
	"github.com/lize-y/x1ayu_job/internal/platform/observability"
)

// AlertStore 相关的领域哨兵错误。
var (
	// ErrWebhookNotConfigured 表示尚未配置可用的钉钉机器人 Webhook。
	ErrWebhookNotConfigured = errors.New("queue: 钉钉告警 Webhook 未配置")
	// ErrAlertSettingsNotFound 表示全局告警配置记录不存在。
	ErrAlertSettingsNotFound = errors.New("queue: 全局告警配置不存在")
)

// NotifierFactory 抽象钉钉告警发送器构造，便于单元测试注入替身。
type NotifierFactory func(webhookURL, secret string, timeout time.Duration) (notify.Notifier, error)

// AlertSettings 表示全局钉钉告警配置原始模型，仅用于内部读取与 Worker 发送，不直接返回前端。
type AlertSettings struct {
	ID                      int
	Enabled                 bool
	WebhookURL              string
	Secret                  string
	NotifyOnDead            bool
	NotifyOnLeaseExpired    bool
	NotifyOnConsecutiveFail bool
	UpdatedAt               time.Time
}

// AlertSettingsView 表示面向管理台前端的告警配置脱敏视图，不包含 Webhook 明文与加签密钥。
type AlertSettingsView struct {
	Enabled                 bool      `json:"enabled"`
	WebhookURLMasked        string    `json:"webhook_url_masked"`
	WebhookConfigured       bool      `json:"webhook_configured"`
	SecretConfigured        bool      `json:"secret_configured"`
	NotifyOnDead            bool      `json:"notify_on_dead"`
	NotifyOnLeaseExpired    bool      `json:"notify_on_lease_expired"`
	NotifyOnConsecutiveFail bool      `json:"notify_on_consecutive_fail"`
	UpdatedAt               time.Time `json:"updated_at"`
}

// UpdateAlertSettingsParams 表示更新全局告警配置的输入参数。
// WebhookURL 与 Secret 留空时保留数据库中已保存的原值。
type UpdateAlertSettingsParams struct {
	Enabled                 bool
	WebhookURL              string
	Secret                  string
	NotifyOnDead            bool
	NotifyOnLeaseExpired    bool
	NotifyOnConsecutiveFail bool
}

// AlertStoreConfig 表示 AlertStore 的构造配置。
type AlertStoreConfig struct {
	// Pool 为必填的 PostgreSQL 连接池。
	Pool *pgxpool.Pool
	// Timeout 为单次钉钉告警请求超时，<=0 时使用 5 秒默认值。
	Timeout time.Duration
	// AppEnv 为告警消息中的运行环境标识。
	AppEnv string
	// Logger 为结构化日志器，为 nil 时使用 slog.Default()。
	Logger *slog.Logger
}

// AlertStore 负责全局 alert_settings 表读写、脱敏视图转换与测试告警发送。
type AlertStore struct {
	pool            *pgxpool.Pool
	timeout         time.Duration
	appEnv          string
	logger          *slog.Logger
	notifierFactory NotifierFactory
	now             func() time.Time
}

// NewAlertStore 基于连接池创建默认配置的全局告警存储。
func NewAlertStore(pool *pgxpool.Pool) *AlertStore {
	store, err := NewAlertStoreWithConfig(AlertStoreConfig{Pool: pool})
	if err != nil {
		return &AlertStore{pool: pool}
	}
	return store
}

// NewAlertStoreWithConfig 按给定配置创建全局告警存储。
func NewAlertStoreWithConfig(cfg AlertStoreConfig) (*AlertStore, error) {
	if cfg.Pool == nil {
		return nil, errors.New("queue: 告警存储缺少数据库连接池")
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = notify.DefaultDingTalkTimeout
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	appEnv := strings.TrimSpace(cfg.AppEnv)
	if appEnv == "" {
		appEnv = "dev"
	}
	return &AlertStore{
		pool:            cfg.Pool,
		timeout:         timeout,
		appEnv:          appEnv,
		logger:          logger,
		notifierFactory: defaultNotifierFactory,
		now:             time.Now,
	}, nil
}

// SetNotifierFactory 替换钉钉发送器工厂，仅用于测试或自定义注入。
func (s *AlertStore) SetNotifierFactory(factory NotifierFactory) {
	if s == nil || factory == nil {
		return
	}
	s.notifierFactory = factory
}

// MaskWebhookURL 对 Webhook 地址做脱敏，仅保留协议、主机与路径，丢弃查询串中的访问令牌。
func MaskWebhookURL(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.Host == "" {
		return "[REDACTED]"
	}
	return parsed.Scheme + "://" + parsed.Host + "/***"
}

// MaskAlertSettings 将原始全局告警配置转换为不含任何敏感明文的脱敏视图。
func MaskAlertSettings(settings AlertSettings) AlertSettingsView {
	return AlertSettingsView{
		Enabled:                 settings.Enabled,
		WebhookURLMasked:        MaskWebhookURL(settings.WebhookURL),
		WebhookConfigured:       strings.TrimSpace(settings.WebhookURL) != "",
		SecretConfigured:        strings.TrimSpace(settings.Secret) != "",
		NotifyOnDead:            settings.NotifyOnDead,
		NotifyOnLeaseExpired:    settings.NotifyOnLeaseExpired,
		NotifyOnConsecutiveFail: settings.NotifyOnConsecutiveFail,
		UpdatedAt:               settings.UpdatedAt,
	}
}

func scanAlertSettings(scanner interface{ Scan(dest ...any) error }) (AlertSettings, error) {
	var settings AlertSettings
	if err := scanner.Scan(
		&settings.ID,
		&settings.Enabled,
		&settings.WebhookURL,
		&settings.Secret,
		&settings.NotifyOnDead,
		&settings.NotifyOnLeaseExpired,
		&settings.NotifyOnConsecutiveFail,
		&settings.UpdatedAt,
	); err != nil {
		return AlertSettings{}, err
	}
	return settings, nil
}

// Get 读取全局告警配置原始记录，仅供内部 Worker 与测试发送使用。
func (s *AlertStore) Get(ctx context.Context) (AlertSettings, error) {
	if s == nil || s.pool == nil {
		return AlertSettings{}, errors.New("queue: 告警存储未初始化")
	}
	settings, err := scanAlertSettings(s.pool.QueryRow(ctx, `
SELECT id, enabled, webhook_url, secret, notify_on_dead, notify_on_lease_expired,
  notify_on_consecutive_fail, updated_at
FROM alert_settings
WHERE id = 1
`))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return AlertSettings{}, ErrAlertSettingsNotFound
		}
		return AlertSettings{}, fmt.Errorf("queue: 读取全局告警配置失败: %w", err)
	}
	return settings, nil
}

// GetSettings 与 Get 等价，提供语义化别名。
func (s *AlertStore) GetSettings(ctx context.Context) (AlertSettings, error) {
	return s.Get(ctx)
}

// GetAlertSettings 与 Get 等价，提供完整命名别名。
func (s *AlertStore) GetAlertSettings(ctx context.Context) (AlertSettings, error) {
	return s.Get(ctx)
}

// GetView 读取全局告警配置并返回脱敏后的前端安全视图。
func (s *AlertStore) GetView(ctx context.Context) (AlertSettingsView, error) {
	settings, err := s.Get(ctx)
	if err != nil {
		return AlertSettingsView{}, err
	}
	return MaskAlertSettings(settings), nil
}

// Update 更新全局告警配置；WebhookURL 与 Secret 留空时保留数据库原值。
func (s *AlertStore) Update(ctx context.Context, input UpdateAlertSettingsParams) (AlertSettings, error) {
	if s == nil || s.pool == nil {
		return AlertSettings{}, errors.New("queue: 告警存储未初始化")
	}
	if _, err := s.pool.Exec(ctx, `
INSERT INTO alert_settings (id) VALUES (1)
ON CONFLICT (id) DO NOTHING
`); err != nil {
		return AlertSettings{}, fmt.Errorf("queue: 初始化全局告警配置失败: %w", err)
	}
	settings, err := scanAlertSettings(s.pool.QueryRow(ctx, `
UPDATE alert_settings
SET enabled = $1,
    webhook_url = CASE WHEN $2 = '' THEN webhook_url ELSE $2 END,
    secret = CASE WHEN $3 = '' THEN secret ELSE $3 END,
    notify_on_dead = $4,
    notify_on_lease_expired = $5,
    notify_on_consecutive_fail = $6,
    updated_at = NOW()
WHERE id = 1
RETURNING id, enabled, webhook_url, secret, notify_on_dead, notify_on_lease_expired,
  notify_on_consecutive_fail, updated_at
`, input.Enabled, strings.TrimSpace(input.WebhookURL), strings.TrimSpace(input.Secret),
		input.NotifyOnDead, input.NotifyOnLeaseExpired, input.NotifyOnConsecutiveFail))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return AlertSettings{}, ErrAlertSettingsNotFound
		}
		return AlertSettings{}, fmt.Errorf("queue: 更新全局告警配置失败: %w", err)
	}
	return settings, nil
}

// UpdateSettings 与 Update 等价，提供语义化别名。
func (s *AlertStore) UpdateSettings(ctx context.Context, input UpdateAlertSettingsParams) (AlertSettings, error) {
	return s.Update(ctx, input)
}

// UpdateAlertSettings 与 Update 等价，提供完整命名别名。
func (s *AlertStore) UpdateAlertSettings(ctx context.Context, input UpdateAlertSettingsParams) (AlertSettings, error) {
	return s.Update(ctx, input)
}

// SendTestAlert 使用已保存的全局钉钉机器人配置发送一条测试告警。
// 返回错误与日志均不包含 Webhook 地址或加签密钥明文。
func (s *AlertStore) SendTestAlert(ctx context.Context) error {
	if s == nil || s.pool == nil {
		return errors.New("queue: 告警存储未初始化")
	}
	settings, err := s.Get(ctx)
	if err != nil {
		return err
	}
	webhookURL := strings.TrimSpace(settings.WebhookURL)
	if webhookURL == "" {
		return ErrWebhookNotConfigured
	}
	factory := s.notifierFactory
	if factory == nil {
		factory = defaultNotifierFactory
	}
	notifier, err := factory(webhookURL, settings.Secret, s.timeout)
	if err != nil {
		return errors.New("queue: 初始化测试告警发送器失败")
	}
	nowFn := s.now
	if nowFn == nil {
		nowFn = time.Now
	}
	traceID := observability.TraceIDFromContext(ctx)
	alert := notify.Alert{
		Title:      "x1ayu_job 测试告警",
		Level:      "info",
		Env:        s.appEnv,
		ProjectID:  "system",
		JobKey:     "alert-test",
		RunID:      "test-alert",
		Attempt:    0,
		TraceID:    traceID,
		Summary:    "这是一条来自 x1ayu_job 告警配置页的测试告警，用于验证钉钉机器人连通性。",
		OccurredAt: nowFn().UTC(),
	}
	if err := notifier.Send(ctx, alert); err != nil {
		s.logger.WarnContext(ctx, "发送测试告警失败",
			slog.String("trace_id", traceID),
			slog.String("error", err.Error()),
		)
		return fmt.Errorf("queue: 发送测试告警失败: %w", err)
	}
	s.logger.InfoContext(ctx, "发送测试告警成功",
		slog.String("trace_id", traceID),
	)
	return nil
}

func defaultNotifierFactory(webhookURL, secret string, timeout time.Duration) (notify.Notifier, error) {
	n, err := notify.NewDingTalkNotifier(webhookURL, secret, timeout)
	if err != nil {
		return nil, err
	}
	return n, nil
}
