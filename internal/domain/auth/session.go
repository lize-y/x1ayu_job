package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/lize-y/x1ayu_job/internal/domain/audit"
	"github.com/lize-y/x1ayu_job/internal/platform/observability"
)

// SessionCookieName 为管理台会话 Cookie 的默认名称。
const SessionCookieName = "x1ayu_session"

// SessionConfig 为会话服务配置。
type SessionConfig struct {
	// TTL 为会话与 Cookie 的有效期，默认 24 小时。
	TTL time.Duration
	// CookieSecure 表示 Cookie 是否仅允许 HTTPS 传输。
	CookieSecure bool
	// CookieName 为会话 Cookie 名称，为空时使用 SessionCookieName。
	CookieName string
}

// SessionStore 为会话服务依赖的最小持久层接口。
type SessionStore interface {
	CredentialsByUsername(ctx context.Context, username string) (Credentials, error)
	CreateSession(ctx context.Context, userID int64, tokenHash, csrfToken string, expiresAt time.Time) error
	GetSessionByTokenHash(ctx context.Context, tokenHash string) (Session, error)
	DeleteSessionByTokenHash(ctx context.Context, tokenHash string) error
}

// PermissionStore 为权限与导航查询依赖的最小持久层接口。
type PermissionStore interface {
	PermissionsForUser(ctx context.Context, userID int64) ([]string, error)
	MenusForUser(ctx context.Context, userID int64) ([]Menu, error)
}

// AuditRecorder 为管理服务依赖的最小审计记录接口。
type AuditRecorder interface {
	Record(ctx context.Context, entry audit.Entry) error
}

// Service 提供登录、登出、会话鉴权、权限查询与导航菜单查询能力。
type Service struct {
	sessions     SessionStore
	permissions  PermissionStore
	audit        AuditRecorder
	ttl          time.Duration
	cookieSecure bool
	cookieName   string
	now          func() time.Time
	random       io.Reader
}

// NewService 创建认证与权限服务。
func NewService(sessions SessionStore, permissions PermissionStore, recorder AuditRecorder, cfg SessionConfig) *Service {
	ttl := cfg.TTL
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	name := cfg.CookieName
	if name == "" {
		name = SessionCookieName
	}
	return &Service{
		sessions:     sessions,
		permissions:  permissions,
		audit:        recorder,
		ttl:          ttl,
		cookieSecure: cfg.CookieSecure,
		cookieName:   name,
		now:          time.Now,
		random:       rand.Reader,
	}
}

// CookieName 返回会话 Cookie 名称，供传输层写入或清理 Cookie 时使用。
func (s *Service) CookieName() string {
	if s == nil || s.cookieName == "" {
		return SessionCookieName
	}
	return s.cookieName
}

// CookieTTL 返回会话 Cookie 有效期，供传输层设置 MaxAge 与 Expires。
func (s *Service) CookieTTL() time.Duration {
	if s == nil || s.ttl <= 0 {
		return 24 * time.Hour
	}
	return s.ttl
}

// CookieSecure 返回会话 Cookie 是否仅通过 HTTPS 传输。
func (s *Service) CookieSecure() bool {
	return s != nil && s.cookieSecure
}

// Login 校验用户名密码并创建数据库会话，返回会话信息与原始 Cookie 令牌。
//
// HTTP Cookie 写入由传输层负责，使领域层不感知 net/http。
func (s *Service) Login(ctx context.Context, username, password string) (Session, string, error) {
	if username == "" || password == "" {
		return Session{}, "", ErrInvalidCredentials
	}

	creds, err := s.sessions.CredentialsByUsername(ctx, username)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return Session{}, "", ErrInvalidCredentials
		}
		return Session{}, "", err
	}
	if creds.Status != StatusActive || !VerifyPassword(creds.PasswordHash, password) {
		return Session{}, "", ErrInvalidCredentials
	}

	rawToken, err := s.randomSecret(32)
	if err != nil {
		return Session{}, "", fmt.Errorf("auth: 生成会话令牌失败: %w", err)
	}
	csrfToken, err := s.randomHex(32)
	if err != nil {
		return Session{}, "", fmt.Errorf("auth: 生成 CSRF 令牌失败: %w", err)
	}

	tokenHash := hashToken(rawToken)
	expiresAt := s.now().Add(s.ttl)
	if err := s.sessions.CreateSession(ctx, creds.UserID, tokenHash, csrfToken, expiresAt); err != nil {
		return Session{}, "", err
	}

	session := Session{
		User: SessionUser{
			ID:          creds.UserID,
			Username:    creds.Username,
			DisplayName: creds.DisplayName,
			Status:      creds.Status,
		},
		CSRFToken: csrfToken,
		ExpiresAt: expiresAt,
	}

	if s.audit != nil {
		if err := s.audit.Record(ctx, audit.Entry{
			ActorUserID:   creds.UserID,
			ActorUsername: creds.Username,
			Action:        "auth.login",
			TargetType:    "user",
			TargetID:      fmt.Sprintf("%d", creds.UserID),
			TraceID:       observability.TraceIDFromContext(ctx),
		}); err != nil {
			if delErr := s.sessions.DeleteSessionByTokenHash(ctx, tokenHash); delErr != nil {
				return Session{}, "", fmt.Errorf("auth: 回滚登录会话失败: %w（原始错误: %w）", delErr, err)
			}
			return Session{}, "", err
		}
	}

	return session, rawToken, nil
}

// Logout 根据原始会话令牌删除数据库会话；空令牌时视为已登出并安全返回 nil。
func (s *Service) Logout(ctx context.Context, rawToken string) error {
	if rawToken == "" {
		return nil
	}

	tokenHash := hashToken(rawToken)
	session, sessionErr := s.sessions.GetSessionByTokenHash(ctx, tokenHash)
	if sessionErr != nil && !errors.Is(sessionErr, ErrNotFound) {
		return sessionErr
	}

	if err := s.sessions.DeleteSessionByTokenHash(ctx, tokenHash); err != nil {
		return err
	}

	if sessionErr == nil && s.audit != nil {
		if err := s.audit.Record(ctx, audit.Entry{
			ActorUserID:   session.User.ID,
			ActorUsername: session.User.Username,
			Action:        "auth.logout",
			TargetType:    "user",
			TargetID:      fmt.Sprintf("%d", session.User.ID),
			TraceID:       observability.TraceIDFromContext(ctx),
		}); err != nil {
			return err
		}
	}
	return nil
}

// Authenticate 根据原始会话令牌校验会话有效性，无效时返回 ErrUnauthorized。
func (s *Service) Authenticate(ctx context.Context, rawToken string) (Session, error) {
	if rawToken == "" {
		return Session{}, ErrUnauthorized
	}

	tokenHash := hashToken(rawToken)
	session, err := s.sessions.GetSessionByTokenHash(ctx, tokenHash)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return Session{}, ErrUnauthorized
		}
		return Session{}, err
	}
	if !session.ExpiresAt.After(s.now()) || session.User.Status != StatusActive {
		return Session{}, ErrUnauthorized
	}
	return session, nil
}

// HasPermission 判断用户是否拥有指定菜单或按钮权限码。
func (s *Service) HasPermission(ctx context.Context, userID int64, permCode string) (bool, error) {
	perms, err := s.permissions.PermissionsForUser(ctx, userID)
	if err != nil {
		return false, err
	}
	for _, code := range perms {
		if code == permCode {
			return true, nil
		}
	}
	return false, nil
}

// PermissionSet 返回用户权限码集合，供管理台模板控制按钮显隐。
func (s *Service) PermissionSet(ctx context.Context, userID int64) (map[string]bool, error) {
	perms, err := s.permissions.PermissionsForUser(ctx, userID)
	if err != nil {
		return nil, err
	}
	set := make(map[string]bool, len(perms))
	for _, code := range perms {
		set[code] = true
	}
	return set, nil
}

// NavMenus 返回用户可见的树形导航菜单（仅 MENU 节点）。
func (s *Service) NavMenus(ctx context.Context, userID int64) ([]Menu, error) {
	flat, err := s.permissions.MenusForUser(ctx, userID)
	if err != nil {
		return nil, err
	}
	return BuildMenuTree(flat), nil
}

func (s *Service) randomSecret(nBytes int) (string, error) {
	buf := make([]byte, nBytes)
	if _, err := io.ReadFull(s.random, buf); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(buf), nil
}

func (s *Service) randomHex(nBytes int) (string, error) {
	buf := make([]byte, nBytes)
	if _, err := io.ReadFull(s.random, buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func hashToken(rawToken string) string {
	sum := sha256.Sum256([]byte(rawToken))
	return hex.EncodeToString(sum[:])
}
