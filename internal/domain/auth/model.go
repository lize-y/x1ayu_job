// Package auth 提供密码哈希校验、数据库会话认证、RBAC 权限中间件、CSRF 防护以及用户、角色管理服务。
package auth

import (
	"errors"
	"time"
)

// 状态与内置角色常量，与数据库 CHECK 约束保持一致。
const (
	StatusActive       = "ACTIVE"
	StatusDisabled     = "DISABLED"
	SuperAdminRoleCode = "super_admin"
)

// 认证与授权领域错误。
var (
	// ErrInvalidCredentials 表示用户名或密码错误，不区分具体原因以避免账号枚举。
	ErrInvalidCredentials = errors.New("auth: 用户名或密码错误")
	// ErrUnauthorized 表示请求未携带有效会话。
	ErrUnauthorized = errors.New("auth: 未登录或会话已失效")
	// ErrNotFound 表示目标记录不存在。
	ErrNotFound = errors.New("auth: 记录不存在")
	// ErrConflict 表示唯一约束冲突。
	ErrConflict = errors.New("auth: 记录已存在")
	// ErrInvalidPermission 表示分配的权限码未在静态权限目录中声明。
	ErrInvalidPermission = errors.New("auth: 包含未定义的权限码")
)

// Actor 表示触发敏感操作的当前操作者，用于写入审计日志。
type Actor struct {
	UserID   int64
	Username string
	TraceID  string
}

// User 表示管理台用户及其已绑定角色。
type User struct {
	ID          int64     `json:"id"`
	Username    string    `json:"username"`
	DisplayName string    `json:"display_name"`
	Status      string    `json:"status"`
	CreatedAt   time.Time `json:"created_at"`
	Roles       []Role    `json:"roles"`
}

// Role 表示角色及其已绑定的静态权限码集合。
type Role struct {
	ID          int64     `json:"id"`
	Code        string    `json:"code"`
	Name        string    `json:"name"`
	Description string    `json:"description"`
	Status      string    `json:"status"`
	CreatedAt   time.Time `json:"created_at"`
	Permissions []string  `json:"permissions"`
}

// Credentials 表示登录校验所需的用户凭证信息，仅用于服务端内部查询。
type Credentials struct {
	UserID       int64
	Username     string
	DisplayName  string
	PasswordHash string
	Status       string
}

// SessionUser 表示会话对应的安全用户视图，不包含密码哈希。
type SessionUser struct {
	ID          int64  `json:"id"`
	Username    string `json:"username"`
	DisplayName string `json:"display_name"`
	Status      string `json:"status"`
}

// Session 表示一次已认证的管理台会话。
type Session struct {
	User      SessionUser
	CSRFToken string
	ExpiresAt time.Time
}
