// Package auth 提供密码哈希校验、数据库会话认证、RBAC 权限中间件、CSRF 防护以及用户、角色、菜单管理服务。
package auth

import (
	"errors"
	"time"
)

// 状态与类型常量，与数据库 CHECK 约束保持一致。
const (
	StatusActive   = "ACTIVE"
	StatusDisabled = "DISABLED"

	MenuTypeMenu   = "MENU"
	MenuTypeButton = "BUTTON"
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

// Role 表示角色及其已绑定菜单/按钮 ID 集合。
type Role struct {
	ID          int64     `json:"id"`
	Code        string    `json:"code"`
	Name        string    `json:"name"`
	Description string    `json:"description"`
	Status      string    `json:"status"`
	CreatedAt   time.Time `json:"created_at"`
	MenuIDs     []int64   `json:"menu_ids"`
}

// Menu 表示菜单或按钮权限节点。
type Menu struct {
	ID        int64     `json:"id"`
	ParentID  *int64    `json:"parent_id,omitempty"`
	Name      string    `json:"name"`
	Type      string    `json:"type"`
	PermCode  string    `json:"perm_code"`
	Path      string    `json:"path"`
	SortOrder int       `json:"sort_order"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
	Children  []Menu    `json:"children,omitempty"`
}

// MenuInput 表示创建菜单或按钮权限的输入参数。
type MenuInput struct {
	ParentID  *int64
	Name      string
	Type      string
	PermCode  string
	Path      string
	SortOrder int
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
