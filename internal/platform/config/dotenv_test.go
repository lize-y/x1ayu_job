package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadDotEnv(t *testing.T) {
	t.Run("文件不存在时静默忽略", func(t *testing.T) {
		missing := filepath.Join(t.TempDir(), "not-exist.env")
		if err := LoadDotEnv(missing); err != nil {
			t.Fatalf("期望忽略不存在文件，实际返回错误: %v", err)
		}
	})

	t.Run("正常解析且不覆盖已有环境变量", func(t *testing.T) {
		dir := t.TempDir()
		envFile := filepath.Join(dir, ".env")
		content := "# 注释行\n\nTEST_DOTENV_A=hello\nexport TEST_DOTENV_B=\"world\"\nTEST_DOTENV_C='quoted'\nTEST_DOTENV_EXISTING=from-file\n"
		if err := os.WriteFile(envFile, []byte(content), 0o600); err != nil {
			t.Fatalf("写入临时 .env 失败: %v", err)
		}

		t.Setenv("TEST_DOTENV_EXISTING", "from-os")
		t.Cleanup(func() {
			_ = os.Unsetenv("TEST_DOTENV_A")
			_ = os.Unsetenv("TEST_DOTENV_B")
			_ = os.Unsetenv("TEST_DOTENV_C")
		})

		if err := LoadDotEnv(envFile); err != nil {
			t.Fatalf("LoadDotEnv 返回错误: %v", err)
		}
		if got := os.Getenv("TEST_DOTENV_A"); got != "hello" {
			t.Fatalf("TEST_DOTENV_A = %q，期望 hello", got)
		}
		if got := os.Getenv("TEST_DOTENV_B"); got != "world" {
			t.Fatalf("TEST_DOTENV_B = %q，期望 world", got)
		}
		if got := os.Getenv("TEST_DOTENV_C"); got != "quoted" {
			t.Fatalf("TEST_DOTENV_C = %q，期望 quoted", got)
		}
		if got := os.Getenv("TEST_DOTENV_EXISTING"); got != "from-os" {
			t.Fatalf("TEST_DOTENV_EXISTING = %q，期望保持系统环境变量 from-os", got)
		}
	})

	t.Run("格式非法时返回错误", func(t *testing.T) {
		dir := t.TempDir()
		envFile := filepath.Join(dir, ".env")
		if err := os.WriteFile(envFile, []byte("INVALID_LINE\n"), 0o600); err != nil {
			t.Fatalf("写入临时 .env 失败: %v", err)
		}
		if err := LoadDotEnv(envFile); err == nil {
			t.Fatal("期望格式非法行返回错误")
		}
	})
}
