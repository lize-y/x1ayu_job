package auth

import (
	"errors"
	"fmt"

	"golang.org/x/crypto/bcrypt"
)

const bcryptCost = bcrypt.DefaultCost

// HashPassword 使用 bcrypt 对明文密码进行单向哈希。
func HashPassword(password string) (string, error) {
	if password == "" {
		return "", errors.New("auth: 密码不能为空")
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcryptCost)
	if err != nil {
		return "", fmt.Errorf("auth: 生成密码哈希失败: %w", err)
	}
	return string(hash), nil
}

// VerifyPassword 校验明文密码是否与 bcrypt 哈希匹配。
func VerifyPassword(hash, password string) bool {
	if hash == "" || password == "" {
		return false
	}
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(password)) == nil
}
