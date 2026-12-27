package scheduler

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
)

// NewRunID 使用 crypto/rand 生成 UUID v4 形式的全局唯一执行实例 ID。
func NewRunID() (string, error) {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("scheduler: 生成 run_id 随机数失败: %w", err)
	}
	buf[6] = (buf[6] & 0x0f) | 0x40
	buf[8] = (buf[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", buf[0:4], buf[4:6], buf[6:8], buf[8:10], buf[10:16]), nil
}

// NewRandomToken 使用 crypto/rand 生成指定字节长度的十六进制随机令牌。
func NewRandomToken(byteLen int) (string, error) {
	if byteLen <= 0 {
		return "", errors.New("scheduler: 随机令牌长度必须大于 0")
	}
	buf := make([]byte, byteLen)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("scheduler: 生成随机令牌失败: %w", err)
	}
	return hex.EncodeToString(buf), nil
}

// HashCallbackToken 计算回调令牌的 SHA-256 十六进制摘要，用于只落库哈希而不保存明文。
func HashCallbackToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// VerifyCallbackToken 使用 SHA-256 与常量时间比较校验回调令牌是否与落库哈希匹配。
func VerifyCallbackToken(token, storedHash string) bool {
	if token == "" || storedHash == "" {
		return false
	}
	computed := HashCallbackToken(token)
	return subtle.ConstantTimeCompare([]byte(computed), []byte(storedHash)) == 1
}

// sanitizeText 清理 NUL 字符并保证结果为合法 UTF-8，避免 PostgreSQL text 拒绝非法字节。
func sanitizeText(raw string) string {
	cleaned := make([]byte, 0, len(raw))
	for i := 0; i < len(raw); i++ {
		if raw[i] != 0 {
			cleaned = append(cleaned, raw[i])
		}
	}
	return string([]rune(string(cleaned)))
}

// truncateUTF8 按最大字节数安全截断字符串，保证不会切断多字节 UTF-8 字符。
func truncateUTF8(raw string, maxBytes int) string {
	cleaned := sanitizeText(raw)
	if maxBytes <= 0 {
		return ""
	}
	if len(cleaned) <= maxBytes {
		return cleaned
	}
	limit := maxBytes
	for limit > 0 && (cleaned[limit]&0xc0) == 0x80 {
		limit--
	}
	return cleaned[:limit]
}
