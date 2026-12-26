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
	"net/http"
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

// SessionAuthenticator 为认证中间件依赖的最小会话认证接口。
type SessionAuthenticator interface {
	Authenticate(ctx context.Context, r *http.Request) (Session, error)
}

// PermissionChecker 为 RBAC 中间件依赖的最小权限校验接口。
type PermissionChecker interface {
	HasPermission(ctx context.Context, userID int64, permCode string) (bool, error)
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

// Login 校验用户名密码，创建数据库会话并写入安全 Cookie。
func (s *Service) Login(ctx context.Context, w http.ResponseWriter, username, password string) (Session, error) {
	if username == "" || password == "" {
		return Session{}, ErrInvalidCredentials
	}

	creds, err := s.sessions.CredentialsByUsername(ctx, username)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return Session{}, ErrInvalidCredentials
		}
		return Session{}, err
	}
	if creds.Status != StatusActive || !VerifyPassword(creds.PasswordHash, password) {
		return Session{}, ErrInvalidCredentials
	}

	rawToken, err := s.randomSecret(32)
	if err != nil {
		return Session{}, fmt.Errorf("auth: 生成会话令牌失败: %w", err)
	}
	csrfToken, err := s.randomHex(32)
	if err != nil {
		return Session{}, fmt.Errorf("auth: 生成 CSRF 令牌失败: %w", err)
	}

	tokenHash := hashToken(rawToken)
	expiresAt := s.now().Add(s.ttl)
	if err := s.sessions.CreateSession(ctx, creds.UserID, tokenHash, csrfToken, expiresAt); err != nil {
		return Session{}, err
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
				return Session{}, fmt.Errorf("auth: 回滚登录会话失败: %w（原始错误: %w）", delErr, err)
			}
			return Session{}, err
		}
	}

	//nolint:gosec // G124: Cookie 始终设置 HttpOnly 与 SameSite=Lax，Secure 由部署环境 COOKIE_SECURE 控制。
	http.SetCookie(w, &http.Cookie{
		Name:     s.cookieName,
		Value:    rawToken,
		Path:     "/",
		HttpOnly: true,
		Secure:   s.cookieSecure,
		SameSite: http.SameSiteLaxMode,
		Expires:  expiresAt,
		MaxAge:   int(s.ttl.Seconds()),
	})

	return session, nil
}

// Logout 删除当前请求对应的数据库会话并清理 Cookie。
func (s *Service) Logout(ctx context.Context, w http.ResponseWriter, r *http.Request) error {
	cookie, cookieErr := r.Cookie(s.cookieName)
	if cookieErr != nil || cookie.Value == "" {
		s.clearCookie(w)
		return nil //nolint:nilerr // 未携带或携带空 Cookie 时视为已登出，直接清理 Cookie。
	}

	tokenHash := hashToken(cookie.Value)
	session, sessionErr := s.sessions.GetSessionByTokenHash(ctx, tokenHash)
	if sessionErr != nil && !errors.Is(sessionErr, ErrNotFound) {
		return sessionErr
	}

	if err := s.sessions.DeleteSessionByTokenHash(ctx, tokenHash); err != nil {
		return err
	}
	s.clearCookie(w)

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

// Authenticate 从请求 Cookie 校验会话有效性，无效时返回 ErrUnauthorized。
func (s *Service) Authenticate(ctx context.Context, r *http.Request) (Session, error) {
	cookie, err := r.Cookie(s.cookieName)
	if err != nil || cookie.Value == "" {
		return Session{}, ErrUnauthorized
	}

	tokenHash := hashToken(cookie.Value)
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

func (s *Service) clearCookie(w http.ResponseWriter) {
	//nolint:gosec // G124: Cookie 始终设置 HttpOnly 与 SameSite=Lax，Secure 由部署环境 COOKIE_SECURE 控制。
	http.SetCookie(w, &http.Cookie{
		Name:     s.cookieName,
		Value:    "",
		Path:     "/",
		HttpOnly: true,
		Secure:   s.cookieSecure,
		SameSite: http.SameSiteLaxMode,
		Expires:  time.Unix(1, 0),
		MaxAge:   -1,
	})
}

func hashToken(rawToken string) string {
	sum := sha256.Sum256([]byte(rawToken))
	return hex.EncodeToString(sum[:])
}
