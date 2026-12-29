package alert

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lize-y/x1ayu_job/internal/platform/notify"
	"github.com/lize-y/x1ayu_job/internal/platform/observability"
	"github.com/lize-y/x1ayu_job/internal/platform/sysconfig"
)

// ConfigKeyAlertPolicy 为 system_configs 表中告警动态策略的配置键。
const ConfigKeyAlertPolicy = "alert.policy"

// EventTypeDBError 表示数据库连接或执行异常告警事件类型。
const EventTypeDBError = notify.AlertEventDBError

// policyCacheTTL 为内存中告警策略缓存的有效期，用于降低高频告警查库压力并在 DB 断连时兜底。
const policyCacheTTL = 15 * time.Second

// Store 相关的领域哨兵错误。
var (
	// ErrWebhookNotConfigured 表示尚未通过环境变量配置可用的全局钉钉机器人 Webhook。
	ErrWebhookNotConfigured = errors.New("alert: 钉钉告警 Webhook 未配置")
	// ErrAlertSettingsNotFound 表示全局告警配置记录不存在。
	ErrAlertSettingsNotFound = errors.New("alert: 全局告警配置不存在")
	// ErrInvalidPolicy 表示告警聚合或退避策略参数超出合法范围。
	ErrInvalidPolicy = errors.New("alert: 告警策略参数不合法")
)

// NotifierFactory 抽象钉钉告警发送器构造，便于单元测试注入替身。
type NotifierFactory func(webhookURL, secret string, timeout time.Duration) (notify.Notifier, error)

// Policy 表示存储在 system_configs['alert.policy'] 中的动态告警策略配置。
type Policy struct {
	Enabled                 bool `json:"enabled"`
	NotifyOnDead            bool `json:"notify_on_dead"`
	NotifyOnLeaseExpired    bool `json:"notify_on_lease_expired"`
	NotifyOnConsecutiveFail bool `json:"notify_on_consecutive_fail"`
	NotifyOnDBError         bool `json:"notify_on_db_error"`
	AggEnabled              bool `json:"agg_enabled"`
	AggWindowSec            int  `json:"agg_window_sec"`
	BackoffBaseSec          int  `json:"backoff_base_sec"`
	BackoffMaxSec           int  `json:"backoff_max_sec"`
	BackoffResetSec         int  `json:"backoff_reset_sec"`
}

// DefaultPolicy 返回开箱即用的默认告警策略。
func DefaultPolicy() Policy {
	return Policy{
		Enabled:                 true,
		NotifyOnDead:            true,
		NotifyOnLeaseExpired:    true,
		NotifyOnConsecutiveFail: true,
		NotifyOnDBError:         true,
		AggEnabled:              true,
		AggWindowSec:            15,
		BackoffBaseSec:          60,
		BackoffMaxSec:           1800,
		BackoffResetSec:         1800,
	}
}

// ValidatePolicy 校验告警聚合与退避参数是否在安全边界内。
func ValidatePolicy(p Policy) error {
	if p.AggWindowSec < 0 || p.AggWindowSec > 300 {
		return fmt.Errorf("%w: agg_window_sec 必须在 0~300 秒之间", ErrInvalidPolicy)
	}
	if p.BackoffBaseSec < 10 || p.BackoffBaseSec > 3600 {
		return fmt.Errorf("%w: backoff_base_sec 必须在 10~3600 秒之间", ErrInvalidPolicy)
	}
	if p.BackoffMaxSec < 60 || p.BackoffMaxSec > 86400 {
		return fmt.Errorf("%w: backoff_max_sec 必须在 60~86400 秒之间", ErrInvalidPolicy)
	}
	if p.BackoffMaxSec < p.BackoffBaseSec {
		return fmt.Errorf("%w: backoff_max_sec 不能小于 backoff_base_sec", ErrInvalidPolicy)
	}
	if p.BackoffResetSec < 60 || p.BackoffResetSec > 86400 {
		return fmt.Errorf("%w: backoff_reset_sec 必须在 60~86400 秒之间", ErrInvalidPolicy)
	}
	return nil
}

// Settings 表示全局告警配置聚合视图（由 env 全局钉钉凭证 + system_configs 动态策略组合而成）。
// 仅用于内部读取与 Worker 发送，严禁直接返回前端。
type Settings struct {
	ID                      int
	Enabled                 bool
	WebhookURL              string
	Secret                  string
	NotifyOnDead            bool
	NotifyOnLeaseExpired    bool
	NotifyOnConsecutiveFail bool
	NotifyOnDBError         bool
	AggEnabled              bool
	AggWindowSec            int
	BackoffBaseSec          int
	BackoffMaxSec           int
	BackoffResetSec         int
	UpdatedAt               time.Time
}

// Policy 提取 Settings 中的动态策略子集。
func (s Settings) Policy() Policy {
	return Policy{
		Enabled:                 s.Enabled,
		NotifyOnDead:            s.NotifyOnDead,
		NotifyOnLeaseExpired:    s.NotifyOnLeaseExpired,
		NotifyOnConsecutiveFail: s.NotifyOnConsecutiveFail,
		NotifyOnDBError:         s.NotifyOnDBError,
		AggEnabled:              s.AggEnabled,
		AggWindowSec:            s.AggWindowSec,
		BackoffBaseSec:          s.BackoffBaseSec,
		BackoffMaxSec:           s.BackoffMaxSec,
		BackoffResetSec:         s.BackoffResetSec,
	}
}

// SettingsView 表示面向管理台前端的告警配置脱敏视图，不包含 Webhook 明文与加签密钥。
type SettingsView struct {
	Enabled                 bool      `json:"enabled"`
	WebhookURLMasked        string    `json:"webhook_url_masked"`
	WebhookConfigured       bool      `json:"webhook_configured"`
	SecretConfigured        bool      `json:"secret_configured"`
	NotifyOnDead            bool      `json:"notify_on_dead"`
	NotifyOnLeaseExpired    bool      `json:"notify_on_lease_expired"`
	NotifyOnConsecutiveFail bool      `json:"notify_on_consecutive_fail"`
	NotifyOnDBError         bool      `json:"notify_on_db_error"`
	AggEnabled              bool      `json:"agg_enabled"`
	AggWindowSec            int       `json:"agg_window_sec"`
	BackoffBaseSec          int       `json:"backoff_base_sec"`
	BackoffMaxSec           int       `json:"backoff_max_sec"`
	BackoffResetSec         int       `json:"backoff_reset_sec"`
	UpdatedAt               time.Time `json:"updated_at"`
}

// UpdateAlertSettingsParams 表示更新全局告警动态策略的输入参数。
// 全局钉钉机器人凭证由环境变量注入，本结构不再接受明文凭证落库。
type UpdateAlertSettingsParams struct {
	Enabled                 bool
	NotifyOnDead            bool
	NotifyOnLeaseExpired    bool
	NotifyOnConsecutiveFail bool
	NotifyOnDBError         bool
	AggEnabled              bool
	AggWindowSec            int
	BackoffBaseSec          int
	BackoffMaxSec           int
	BackoffResetSec         int
}

// StoreConfig 表示 Store 的构造配置。
type StoreConfig struct {
	// Pool 为必填的 PostgreSQL 连接池。
	Pool *pgxpool.Pool
	// DefaultWebhookURL 为环境变量注入的全局默认钉钉机器人 Webhook。
	DefaultWebhookURL string
	// DefaultSecret 为环境变量注入的全局默认钉钉机器人加签密钥。
	DefaultSecret string
	// Timeout 为单次钉钉告警请求超时，<=0 时使用 5 秒默认值。
	Timeout time.Duration
	// AppEnv 为告警消息中的运行环境标识。
	AppEnv string
	// Logger 为结构化日志器，为 nil 时使用 slog.Default()。
	Logger *slog.Logger
}

// Store 负责读写 system_configs['alert.policy'] 动态策略、维护内存兜底缓存，
// 并结合环境变量注入的全局钉钉凭证提供视图转换与测试告警发送能力。
type Store struct {
	pool              *pgxpool.Pool
	sysConfig         *sysconfig.Store
	defaultWebhookURL string
	defaultSecret     string
	timeout           time.Duration
	appEnv            string
	logger            *slog.Logger
	notifierFactory   NotifierFactory
	now               func() time.Time

	cacheMu      sync.RWMutex
	cachedPolicy Policy
	cachedAt     time.Time
	hasCache     bool
}

// NewAlertStore 基于连接池创建默认配置的全局告警存储。
func NewAlertStore(pool *pgxpool.Pool) *Store {
	store, err := NewAlertStoreWithConfig(StoreConfig{Pool: pool})
	if err != nil {
		return &Store{pool: pool}
	}
	return store
}

// NewAlertStoreWithConfig 按给定配置创建全局告警存储。
func NewAlertStoreWithConfig(cfg StoreConfig) (*Store, error) {
	if cfg.Pool == nil {
		return nil, errors.New("alert: 告警存储缺少数据库连接池")
	}
	sc, err := sysconfig.NewStore(cfg.Pool)
	if err != nil {
		return nil, err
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
	return &Store{
		pool:              cfg.Pool,
		sysConfig:         sc,
		defaultWebhookURL: strings.TrimSpace(cfg.DefaultWebhookURL),
		defaultSecret:     strings.TrimSpace(cfg.DefaultSecret),
		timeout:           timeout,
		appEnv:            appEnv,
		logger:            logger,
		notifierFactory:   defaultNotifierFactory,
		now:               time.Now,
	}, nil
}

// SetNotifierFactory 替换钉钉发送器工厂，仅用于测试或自定义注入。
func (s *Store) SetNotifierFactory(factory NotifierFactory) {
	if s == nil || factory == nil {
		return
	}
	s.notifierFactory = factory
}

// DefaultCredentials 返回环境变量注入的全局默认钉钉机器人 Webhook 与加签密钥。
func (s *Store) DefaultCredentials() (webhookURL, secret string) {
	if s == nil {
		return "", ""
	}
	return s.defaultWebhookURL, s.defaultSecret
}

// MaskWebhookURL 对 Webhook 地址做脱敏，仅保留协议、主机与脱敏路径，丢弃查询串中的访问令牌。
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
func MaskAlertSettings(settings Settings) SettingsView {
	return SettingsView{
		Enabled:                 settings.Enabled,
		WebhookURLMasked:        MaskWebhookURL(settings.WebhookURL),
		WebhookConfigured:       strings.TrimSpace(settings.WebhookURL) != "",
		SecretConfigured:        strings.TrimSpace(settings.Secret) != "",
		NotifyOnDead:            settings.NotifyOnDead,
		NotifyOnLeaseExpired:    settings.NotifyOnLeaseExpired,
		NotifyOnConsecutiveFail: settings.NotifyOnConsecutiveFail,
		NotifyOnDBError:         settings.NotifyOnDBError,
		AggEnabled:              settings.AggEnabled,
		AggWindowSec:            settings.AggWindowSec,
		BackoffBaseSec:          settings.BackoffBaseSec,
		BackoffMaxSec:           settings.BackoffMaxSec,
		BackoffResetSec:         settings.BackoffResetSec,
		UpdatedAt:               settings.UpdatedAt,
	}
}

func (s *Store) buildSettings(p Policy, updatedAt time.Time) Settings {
	return Settings{
		ID:                      1,
		Enabled:                 p.Enabled,
		WebhookURL:              s.defaultWebhookURL,
		Secret:                  s.defaultSecret,
		NotifyOnDead:            p.NotifyOnDead,
		NotifyOnLeaseExpired:    p.NotifyOnLeaseExpired,
		NotifyOnConsecutiveFail: p.NotifyOnConsecutiveFail,
		NotifyOnDBError:         p.NotifyOnDBError,
		AggEnabled:              p.AggEnabled,
		AggWindowSec:            p.AggWindowSec,
		BackoffBaseSec:          p.BackoffBaseSec,
		BackoffMaxSec:           p.BackoffMaxSec,
		BackoffResetSec:         p.BackoffResetSec,
		UpdatedAt:               updatedAt,
	}
}

func (s *Store) updateCache(p Policy) {
	nowFn := s.now
	if nowFn == nil {
		nowFn = time.Now
	}
	s.cacheMu.Lock()
	s.cachedPolicy = p
	s.cachedAt = nowFn()
	s.hasCache = true
	s.cacheMu.Unlock()
}

// Get 读取全局告警策略并与环境变量注入的全局钉钉凭证合并返回。
func (s *Store) Get(ctx context.Context) (Settings, error) {
	if s == nil || s.sysConfig == nil {
		return Settings{}, errors.New("alert: 告警存储未初始化")
	}
	policy := DefaultPolicy()
	found, updatedAt, err := s.sysConfig.GetJSON(ctx, ConfigKeyAlertPolicy, &policy)
	if err != nil {
		return Settings{}, fmt.Errorf("alert: 读取全局告警配置失败: %w", err)
	}
	if !found {
		policy = DefaultPolicy()
	}
	if ValidatePolicy(policy) != nil {
		policy = normalizePolicy(policy)
	}
	s.updateCache(policy)
	return s.buildSettings(policy, updatedAt), nil
}

// GetCachedPolicy 优先使用内存短缓存读取动态策略；当数据库不可用时安全降级为上次缓存或默认策略，
// 确保数据库连接失败时 DB_ERROR 告警仍能正常发送。
func (s *Store) GetCachedPolicy(ctx context.Context) Policy {
	if s == nil {
		return DefaultPolicy()
	}
	nowFn := s.now
	if nowFn == nil {
		nowFn = time.Now
	}
	now := nowFn()

	s.cacheMu.RLock()
	if s.hasCache && now.Sub(s.cachedAt) < policyCacheTTL {
		p := s.cachedPolicy
		s.cacheMu.RUnlock()
		return p
	}
	fallback := DefaultPolicy()
	if s.hasCache {
		fallback = s.cachedPolicy
	}
	s.cacheMu.RUnlock()

	if s.sysConfig == nil {
		return fallback
	}
	settings, err := s.Get(ctx)
	if err != nil {
		if s.logger != nil {
			s.logger.WarnContext(ctx, "读取动态告警策略失败，已降级使用缓存或默认策略",
				slog.String("error", err.Error()),
			)
		}
		return fallback
	}
	return settings.Policy()
}

// GetSettings 与 Get 等价，提供语义化别名。
func (s *Store) GetSettings(ctx context.Context) (Settings, error) {
	return s.Get(ctx)
}

// GetAlertSettings 与 Get 等价，提供完整命名别名。
func (s *Store) GetAlertSettings(ctx context.Context) (Settings, error) {
	return s.Get(ctx)
}

// GetView 读取全局告警配置并返回脱敏后的前端安全视图。
func (s *Store) GetView(ctx context.Context) (SettingsView, error) {
	settings, err := s.Get(ctx)
	if err != nil {
		return SettingsView{}, err
	}
	return MaskAlertSettings(settings), nil
}

// Update 校验并更新 system_configs['alert.policy'] 动态告警策略，同时立即刷新内存缓存。
func (s *Store) Update(ctx context.Context, input UpdateAlertSettingsParams) (Settings, error) {
	if s == nil || s.sysConfig == nil {
		return Settings{}, errors.New("alert: 告警存储未初始化")
	}
	policy := Policy(input)
	if err := ValidatePolicy(policy); err != nil {
		return Settings{}, err
	}
	updatedAt, err := s.sysConfig.SetJSON(ctx, ConfigKeyAlertPolicy, "全局告警开关、聚合窗口与指数退避策略配置", policy)
	if err != nil {
		return Settings{}, fmt.Errorf("alert: 更新全局告警配置失败: %w", err)
	}
	s.updateCache(policy)
	return s.buildSettings(policy, updatedAt), nil
}

// UpdateSettings 与 Update 等价，提供语义化别名。
func (s *Store) UpdateSettings(ctx context.Context, input UpdateAlertSettingsParams) (Settings, error) {
	return s.Update(ctx, input)
}

// UpdateAlertSettings 与 Update 等价，提供完整命名别名。
func (s *Store) UpdateAlertSettings(ctx context.Context, input UpdateAlertSettingsParams) (Settings, error) {
	return s.Update(ctx, input)
}

// SendTestAlert 直接使用环境变量注入的全局钉钉机器人发送一条测试告警（不依赖数据库）。
// 返回错误与日志均不包含 Webhook 地址或加签密钥明文。
func (s *Store) SendTestAlert(ctx context.Context) error {
	if s == nil {
		return errors.New("alert: 告警存储未初始化")
	}
	webhookURL := strings.TrimSpace(s.defaultWebhookURL)
	if webhookURL == "" {
		return ErrWebhookNotConfigured
	}
	factory := s.notifierFactory
	if factory == nil {
		factory = defaultNotifierFactory
	}
	notifier, err := factory(webhookURL, s.defaultSecret, s.timeout)
	if err != nil {
		return errors.New("alert: 初始化测试告警发送器失败")
	}
	nowFn := s.now
	if nowFn == nil {
		nowFn = time.Now
	}
	traceID := observability.TraceIDFromContext(ctx)
	testAlert := notify.Alert{
		Title:      "x1ayu_job 测试告警",
		Level:      "info",
		Env:        s.appEnv,
		ProjectID:  "system",
		JobKey:     "alert-test",
		RunID:      "test-alert",
		Attempt:    0,
		TraceID:    traceID,
		Summary:    "这是一条来自 x1ayu_job 告警配置页的测试告警，用于验证环境变量注入的全局钉钉机器人连通性。",
		OccurredAt: nowFn().UTC(),
	}
	if err := notifier.Send(ctx, testAlert); err != nil {
		if s.logger != nil {
			s.logger.WarnContext(ctx, "发送测试告警失败",
				slog.String("trace_id", traceID),
				slog.String("error", err.Error()),
			)
		}
		return fmt.Errorf("alert: 发送测试告警失败: %w", err)
	}
	if s.logger != nil {
		s.logger.InfoContext(ctx, "发送测试告警成功",
			slog.String("trace_id", traceID),
		)
	}
	return nil
}

func normalizePolicy(p Policy) Policy {
	def := DefaultPolicy()
	if p.AggWindowSec < 0 || p.AggWindowSec > 300 {
		p.AggWindowSec = def.AggWindowSec
	}
	if p.BackoffBaseSec < 10 || p.BackoffBaseSec > 3600 {
		p.BackoffBaseSec = def.BackoffBaseSec
	}
	if p.BackoffMaxSec < 60 || p.BackoffMaxSec > 86400 {
		p.BackoffMaxSec = def.BackoffMaxSec
	}
	if p.BackoffMaxSec < p.BackoffBaseSec {
		p.BackoffMaxSec = p.BackoffBaseSec
	}
	if p.BackoffResetSec < 60 || p.BackoffResetSec > 86400 {
		p.BackoffResetSec = def.BackoffResetSec
	}
	return p
}

func defaultNotifierFactory(webhookURL, secret string, timeout time.Duration) (notify.Notifier, error) {
	n, err := notify.NewDingTalkNotifier(webhookURL, secret, timeout)
	if err != nil {
		return nil, err
	}
	return n, nil
}
