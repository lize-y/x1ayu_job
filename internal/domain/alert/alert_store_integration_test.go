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

func TestAlertStoreIntegrationUpdatePreservesSecrets(t *testing.T) {
	pool := newAlertIntegrationPool(t)
	store, err := NewAlertStoreWithConfig(StoreConfig{
		Pool:    pool,
		Timeout: time.Second,
		AppEnv:  "test",
		Logger:  slog.New(slog.NewJSONHandler(io.Discard, nil)),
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
		if _, execErr := pool.Exec(cleanupCtx, `
UPDATE alert_settings
SET enabled = $1, webhook_url = $2, secret = $3, notify_on_dead = $4,
    notify_on_lease_expired = $5, notify_on_consecutive_fail = $6, updated_at = NOW()
WHERE id = 1
`, original.Enabled, original.WebhookURL, original.Secret, original.NotifyOnDead,
			original.NotifyOnLeaseExpired, original.NotifyOnConsecutiveFail); execErr != nil {
			t.Logf("恢复原始告警配置失败: %v", execErr)
		}
	})

	const webhook = "https://oapi.dingtalk.com/robot/send?access_token=ITEST_TOKEN"
	const secret = "SEC_ITEST_SECRET"
	updated, err := store.Update(ctx, UpdateAlertSettingsParams{
		Enabled:                 true,
		WebhookURL:              webhook,
		Secret:                  secret,
		NotifyOnDead:            true,
		NotifyOnLeaseExpired:    false,
		NotifyOnConsecutiveFail: true,
	})
	if err != nil {
		t.Fatalf("首次更新失败: %v", err)
	}
	if updated.WebhookURL != webhook || updated.Secret != secret || updated.NotifyOnLeaseExpired {
		t.Fatalf("首次更新结果异常: %+v", updated)
	}

	preserved, err := store.Update(ctx, UpdateAlertSettingsParams{
		Enabled:                 false,
		WebhookURL:              "",
		Secret:                  "",
		NotifyOnDead:            false,
		NotifyOnLeaseExpired:    true,
		NotifyOnConsecutiveFail: false,
	})
	if err != nil {
		t.Fatalf("留空更新失败: %v", err)
	}
	if preserved.WebhookURL != webhook || preserved.Secret != secret {
		t.Fatal("留空更新不应覆盖已保存的 Webhook 或 Secret")
	}
	if preserved.Enabled || !preserved.NotifyOnLeaseExpired {
		t.Fatalf("布尔开关更新异常: %+v", preserved)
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
	store.SetNotifierFactory(func(webhookURL, secret string, _ time.Duration) (notify.Notifier, error) {
		gotWebhook = webhookURL
		gotSecret = secret
		return &fakeNotifier{alerts: &[]sentAlert{{alert: gotAlert}}}, nil
	})
	if err := store.SendTestAlert(ctx); err != nil {
		t.Fatalf("发送测试告警失败: %v", err)
	}
	if gotWebhook != webhook || gotSecret != secret {
		t.Fatal("测试告警未使用已保存的全局配置")
	}

	if _, err := pool.Exec(ctx, `UPDATE alert_settings SET webhook_url = '' WHERE id = 1`); err != nil {
		t.Fatalf("清空 Webhook 失败: %v", err)
	}
	if err := store.SendTestAlert(ctx); !errors.Is(err, ErrWebhookNotConfigured) {
		t.Fatalf("未配置 Webhook 应返回 ErrWebhookNotConfigured，实际 %v", err)
	}
}
