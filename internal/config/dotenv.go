package config

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"strings"
)

// LoadDotEnv 从指定路径加载 .env 文件到进程环境变量。
// 文件不存在时静默忽略；已存在的系统环境变量不会被 .env 覆盖。
func LoadDotEnv(path string) error {
	//nolint:gosec // G304: path 由启动入口显式传入（默认 ".env"），不接受外部不可信用户输入。
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("config: 打开环境配置文件 %q 失败: %w", path, err)
	}
	defer func() {
		_ = f.Close()
	}()

	scanner := bufio.NewScanner(f)
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.TrimPrefix(line, "export ")
		key, val, ok := strings.Cut(line, "=")
		if !ok {
			return fmt.Errorf("config: %s 第 %d 行缺少 '=' 分隔符", path, lineNo)
		}
		key = strings.TrimSpace(key)
		if key == "" {
			return fmt.Errorf("config: %s 第 %d 行变量名为空", path, lineNo)
		}
		val = trimQuotes(strings.TrimSpace(val))

		if _, exists := os.LookupEnv(key); exists {
			continue
		}
		if err := os.Setenv(key, val); err != nil {
			return fmt.Errorf("config: 设置环境变量 %q 失败: %w", key, err)
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("config: 读取环境配置文件 %q 失败: %w", path, err)
	}
	return nil
}

func trimQuotes(val string) string {
	if len(val) >= 2 {
		if (val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'') {
			return val[1 : len(val)-1]
		}
	}
	return val
}
