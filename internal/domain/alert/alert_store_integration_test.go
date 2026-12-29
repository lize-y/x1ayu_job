package alert

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lize-y/x1ayu_job/internal/platform/db"
	"github.com/lize-y/x1ayu_job/internal/platform/notify"
	platformqueue "github.com/lize-y/x1ayu_job/internal/platform/queue"
	"github.com/lize-y/x1ayu_job/migrations"
)

func newAlertIntegrationPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := strings.TrimSpace(os.Getenv("TEST_DATABASE_URL"))
	if dsn == "" {
		t.Skip("未设置 TEST_DATABASE_URL，跳过告警领域 PostgreSQL 集成测试")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool, err := db.NewPool(ctx, dsn)
	if err != nil {
		t.Fatalf("创建集成测试连接池失败: %v", err)
	}
	t.Cleanup(pool.Close)
	if err := db.Migrate(ctx, pool, migrations.FS); err != nil {
		t.Fatalf("执行迁移失败: %v", err)
	}
	if err := platformqueue.RunMigrations(ctx, pool); err != nil {
		t.Fatalf("执行 River 迁移失败: %v", err)
	}
	return pool
}

func TestAlertStoreIntegrationUpdatePolicyAndEnvCredentials(t *testing.T) {
	pool := newAlertIntegrationPool(t)
	const webhook = "https://oapi.dingtalk.com/robot/send?access_token=ITEST_TOKEN"
	const secret = "SEC_ITEST_SECRET"

	store, err := NewAlertStoreWithConfig(StoreConfig{
		Pool:              pool,
		DefaultWebhookURL: webhook,
		DefaultSecret:     secret,
		Timeout:           time.Second,
		AppEnv:            "test",
		Logger:            slog.New(slog.NewJSONHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("创建告警存储失败: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	original, err := store.Get(ctx)
	if err != nil {
		t.Fatalf("读取原始告警配置失败: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		_, _ = store.Update(cleanupCtx, UpdateAlertSettingsParams{
			Enabled:                 original.Enabled,
			NotifyOnDead:            original.NotifyOnDead,
			NotifyOnLeaseExpired:    original.NotifyOnLeaseExpired,
			NotifyOnConsecutiveFail: original.NotifyOnConsecutiveFail,
			NotifyOnDBError:         original.NotifyOnDBError,
			AggEnabled:              original.AggEnabled,
			AggWindowSec:            original.AggWindowSec,
			BackoffBaseSec:          original.BackoffBaseSec,
			BackoffMaxSec:           original.BackoffMaxSec,
			BackoffResetSec:         original.BackoffResetSec,
		})
	})

	updated, err := store.Update(ctx, UpdateAlertSettingsParams{
		Enabled:                 true,
		NotifyOnDead:            true,
		NotifyOnLeaseExpired:    false,
		NotifyOnConsecutiveFail: true,
		NotifyOnDBError:         true,
		AggEnabled:              true,
		AggWindowSec:            20,
		BackoffBaseSec:          30,
		BackoffMaxSec:           600,
		BackoffResetSec:         900,
	})
	if err != nil {
		t.Fatalf("更新策略失败: %v", err)
	}
	if updated.WebhookURL != webhook || updated.Secret != secret {
		t.Fatalf("全局凭证应来自环境变量注入: %+v", updated)
	}
	if updated.NotifyOnLeaseExpired || updated.AggWindowSec != 20 || updated.BackoffBaseSec != 30 {
		t.Fatalf("动态策略更新异常: %+v", updated)
	}

	view, err := store.GetView(ctx)
	if err != nil {
		t.Fatalf("读取脱敏视图失败: %v", err)
	}
	if !view.WebhookConfigured || !view.SecretConfigured || strings.Contains(view.WebhookURLMasked, "ITEST_TOKEN") {
		t.Fatalf("脱敏视图异常: %+v", view)
	}

	var gotWebhook, gotSecret string
	var gotAlert notify.Alert
	store.SetNotifierFactory(func(w, s string, _ time.Duration) (notify.Notifier, error) {
		gotWebhook = w
		gotSecret = s
		return notifierFunc(func(_ context.Context, a notify.Alert) error {
			gotAlert = a
			return nil
		}), nil
	})
	if err := store.SendTestAlert(ctx); err != nil {
		t.Fatalf("发送测试告警失败: %v", err)
	}
	if gotWebhook != webhook || gotSecret != secret || gotAlert.RunID != "test-alert" {
		t.Fatalf("测试告警参数异常: webhook=%q secret=%q alert=%+v", gotWebhook, gotSecret, gotAlert)
	}

	if _, err := store.Update(ctx, UpdateAlertSettingsParams{
		AggWindowSec:    999,
		BackoffBaseSec:  60,
		BackoffMaxSec:   1800,
		BackoffResetSec: 1800,
	}); !errors.Is(err, ErrInvalidPolicy) {
		t.Fatalf("非法聚合参数应返回 ErrInvalidPolicy，实际=%v", err)
	}
}

type notifierFunc func(ctx context.Context, a notify.Alert) error

func (f notifierFunc) Send(ctx context.Context, a notify.Alert) error {
	return f(ctx, a)
}
