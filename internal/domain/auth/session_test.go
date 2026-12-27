package auth

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestWithSessionAndContext(t *testing.T) {
	t.Parallel()

	var nilCtx context.Context
	if _, ok := SessionFromContext(nilCtx); ok {
		t.Fatal("nil context 不应返回会话")
	}
	if _, ok := SessionFromContext(context.Background()); ok {
		t.Fatal("空 context 不应返回会话")
	}

	want := Session{
		User:      SessionUser{ID: 7, Username: "admin", Status: StatusActive},
		CSRFToken: "csrf-token",
	}
	got, ok := SessionFromContext(WithSession(context.Background(), want))
	if !ok || got.User.ID != want.User.ID || got.CSRFToken != want.CSRFToken {
		t.Fatalf("SessionFromContext() = (%+v, %v)，期望 %+v", got, ok, want)
	}
}

func TestServiceLogin(t *testing.T) {
	t.Parallel()

	password := "strong-pass-123"
	passwordHash, err := HashPassword(password)
	if err != nil {
		t.Fatalf("HashPassword 返回错误: %v", err)
	}

	fixedNow := time.Date(2026, 12, 26, 8, 0, 0, 0, time.UTC)
	store := &fakeSessionStore{
		creds: Credentials{
			UserID:       9,
			Username:     "alice",
			PasswordHash: passwordHash,
			Status:       StatusActive,
		},
	}
	permStore := &fakePermissionStore{}
	recorder := &fakeAuditRecorder{}
	svc := NewService(store, permStore, recorder, SessionConfig{
		TTL:          2 * time.Hour,
		CookieSecure: true,
	})
	svc.now = func() time.Time { return fixedNow }
	svc.random = bytes.NewReader(bytes.Repeat([]byte{0xAB}, 64))

	session, rawToken, err := svc.Login(context.Background(), "alice", password)
	if err != nil {
		t.Fatalf("Login 返回错误: %v", err)
	}

	if session.User.ID != 9 || session.User.Username != "alice" {
		t.Fatalf("登录用户异常: %+v", session.User)
	}
	if len(store.createdTokenHash) != 64 {
		t.Fatalf("token_hash 应为 64 位 SHA-256 十六进制，实际长度=%d", len(store.createdTokenHash))
	}
	if len(session.CSRFToken) != 64 {
		t.Fatalf("csrf_token 应为 64 位十六进制，实际长度=%d", len(session.CSRFToken))
	}
	if store.createdCSRF != session.CSRFToken {
		t.Fatal("持久化的 csrf_token 与会话返回不一致")
	}
	if store.createdUserID != 9 {
		t.Fatalf("会话 user_id = %d，期望 9", store.createdUserID)
	}
	if !store.createdExpires.Equal(fixedNow.Add(2 * time.Hour)) {
		t.Fatalf("会话过期时间 = %v，期望 %v", store.createdExpires, fixedNow.Add(2*time.Hour))
	}
	if rawToken == "" || rawToken == store.createdTokenHash {
		t.Fatal("原始 Token 应为独立随机值，数据库仅保存其哈希")
	}
	if store.createdTokenHash != hashToken(rawToken) {
		t.Fatal("数据库 token_hash 必须等于原始 Token 的 SHA-256")
	}
	if svc.CookieName() != SessionCookieName || !svc.CookieSecure() || svc.CookieTTL() != 2*time.Hour {
		t.Fatalf("Cookie 元数据异常: name=%q secure=%v ttl=%v", svc.CookieName(), svc.CookieSecure(), svc.CookieTTL())
	}

	if len(recorder.entries) != 1 {
		t.Fatalf("应写入 1 条登录审计，实际 %d 条", len(recorder.entries))
	}
	entry := recorder.entries[0]
	if entry.Action != "auth.login" || entry.ActorUsername != "alice" || entry.ActorUserID != 9 {
		t.Fatalf("登录审计内容异常: %+v", entry)
	}
	rendered := fmt.Sprintf("%+v", entry)
	if strings.Contains(rendered, rawToken) || strings.Contains(rendered, session.CSRFToken) || strings.Contains(rendered, password) {
		t.Fatal("审计记录不得包含密码、Session Token 或 CSRF Token")
	}
}

func TestServiceLoginFailures(t *testing.T) {
	t.Parallel()

	passwordHash, err := HashPassword("strong-pass-123")
	if err != nil {
		t.Fatalf("HashPassword 返回错误: %v", err)
	}

	tests := []struct {
		name     string
		username string
		password string
		store    *fakeSessionStore
	}{
		{
			name:     "密码错误",
			username: "alice",
			password: "wrong-pass-123",
			store: &fakeSessionStore{creds: Credentials{
				UserID: 1, Username: "alice", PasswordHash: passwordHash, Status: StatusActive,
			}},
		},
		{
			name:     "账号禁用",
			username: "alice",
			password: "strong-pass-123",
			store: &fakeSessionStore{creds: Credentials{
				UserID: 1, Username: "alice", PasswordHash: passwordHash, Status: StatusDisabled,
			}},
		},
		{
			name:     "账号不存在",
			username: "nobody",
			password: "strong-pass-123",
			store:    &fakeSessionStore{credsErr: ErrNotFound},
		},
		{
			name:     "空用户名",
			username: "",
			password: "strong-pass-123",
			store:    &fakeSessionStore{},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			recorder := &fakeAuditRecorder{}
			svc := NewService(tc.store, &fakePermissionStore{}, recorder, SessionConfig{TTL: time.Hour})
			_, rawToken, loginErr := svc.Login(context.Background(), tc.username, tc.password)
			if !errors.Is(loginErr, ErrInvalidCredentials) {
				t.Fatalf("错误 = %v，期望 ErrInvalidCredentials", loginErr)
			}
			if rawToken != "" {
				t.Fatalf("登录失败不应返回会话令牌，实际 %q", rawToken)
			}
			if tc.store.createCalls != 0 {
				t.Fatal("登录失败时不应创建会话")
			}
			if len(recorder.entries) != 0 {
				t.Fatal("登录失败时不应写入登录成功审计")
			}
		})
	}
}

func TestServiceAuthenticate(t *testing.T) {
	t.Parallel()

	fixedNow := time.Date(2026, 12, 26, 8, 0, 0, 0, time.UTC)
	valid := Session{
		User:      SessionUser{ID: 3, Username: "bob", Status: StatusActive},
		CSRFToken: "csrf",
		ExpiresAt: fixedNow.Add(time.Minute),
	}

	tests := []struct {
		name     string
		token    string
		store    *fakeSessionStore
		wantErr  error
		wantUser int64
		wantHash string
	}{
		{
			name:     "有效会话",
			token:    "raw-session-token",
			store:    &fakeSessionStore{getSession: valid},
			wantUser: 3,
			wantHash: hashToken("raw-session-token"),
		},
		{
			name:    "缺少 Cookie",
			token:   "",
			store:   &fakeSessionStore{getSession: valid},
			wantErr: ErrUnauthorized,
		},
		{
			name:    "会话不存在",
			token:   "raw-session-token",
			store:   &fakeSessionStore{getErr: ErrNotFound},
			wantErr: ErrUnauthorized,
		},
		{
			name:    "会话已过期",
			token:   "raw-session-token",
			store:   &fakeSessionStore{getSession: Session{User: valid.User, CSRFToken: "csrf", ExpiresAt: fixedNow.Add(-time.Second)}},
			wantErr: ErrUnauthorized,
		},
		{
			name:    "账号已禁用",
			token:   "raw-session-token",
			store:   &fakeSessionStore{getSession: Session{User: SessionUser{ID: 3, Username: "bob", Status: StatusDisabled}, CSRFToken: "csrf", ExpiresAt: fixedNow.Add(time.Minute)}},
			wantErr: ErrUnauthorized,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			svc := NewService(tc.store, &fakePermissionStore{}, &fakeAuditRecorder{}, SessionConfig{TTL: time.Hour})
			svc.now = func() time.Time { return fixedNow }

			session, err := svc.Authenticate(context.Background(), tc.token)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("错误 = %v，期望 %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Authenticate 返回错误: %v", err)
			}
			if session.User.ID != tc.wantUser {
				t.Fatalf("用户 ID = %d，期望 %d", session.User.ID, tc.wantUser)
			}
			if tc.wantHash != "" && tc.store.gotTokenHash != tc.wantHash {
				t.Fatalf("查询 token_hash = %q，期望 %q", tc.store.gotTokenHash, tc.wantHash)
			}
		})
	}
}

func TestServiceLogout(t *testing.T) {
	t.Parallel()

	fixedNow := time.Date(2026, 12, 26, 8, 0, 0, 0, time.UTC)
	store := &fakeSessionStore{
		getSession: Session{
			User:      SessionUser{ID: 5, Username: "carol", Status: StatusActive},
			CSRFToken: "csrf",
			ExpiresAt: fixedNow.Add(time.Hour),
		},
	}
	recorder := &fakeAuditRecorder{}
	svc := NewService(store, &fakePermissionStore{}, recorder, SessionConfig{TTL: time.Hour})
	svc.now = func() time.Time { return fixedNow }

	if err := svc.Logout(context.Background(), "logout-token"); err != nil {
		t.Fatalf("Logout 返回错误: %v", err)
	}

	wantHash := hashToken("logout-token")
	if len(store.deletedHashes) != 1 || store.deletedHashes[0] != wantHash {
		t.Fatalf("删除会话哈希 = %v，期望 [%s]", store.deletedHashes, wantHash)
	}
	if len(recorder.entries) != 1 || recorder.entries[0].Action != "auth.logout" {
		t.Fatalf("登出审计异常: %+v", recorder.entries)
	}
}

func TestServiceLogoutWithoutCookie(t *testing.T) {
	t.Parallel()

	store := &fakeSessionStore{}
	svc := NewService(store, &fakePermissionStore{}, &fakeAuditRecorder{}, SessionConfig{TTL: time.Hour})

	if err := svc.Logout(context.Background(), ""); err != nil {
		t.Fatalf("无 Cookie 登出不应返回错误: %v", err)
	}
	if len(store.deletedHashes) != 0 {
		t.Fatal("无 Cookie 时不应删除会话")
	}
}

func TestServicePermissionsAndNav(t *testing.T) {
	t.Parallel()

	store := &fakeSessionStore{}
	permStore := &fakePermissionStore{
		perms: []string{"user:read", "role:read"},
		menus: []Menu{
			{ID: 2, ParentID: int64Ptr(1), Name: "用户管理", Type: MenuTypeMenu, PermCode: "user:read", Path: "/users", SortOrder: 10},
			{ID: 1, Name: "系统管理", Type: MenuTypeMenu, PermCode: "system:manage", Path: "/", SortOrder: 0},
		},
	}
	svc := NewService(store, permStore, &fakeAuditRecorder{}, SessionConfig{TTL: time.Hour})

	allowed, err := svc.HasPermission(context.Background(), 1, "user:read")
	if err != nil || !allowed {
		t.Fatalf("HasPermission(user:read) = %v, %v", allowed, err)
	}
	allowed, err = svc.HasPermission(context.Background(), 1, "user:write")
	if err != nil || allowed {
		t.Fatalf("HasPermission(user:write) = %v, %v", allowed, err)
	}

	set, err := svc.PermissionSet(context.Background(), 1)
	if err != nil {
		t.Fatalf("PermissionSet 返回错误: %v", err)
	}
	if len(set) != 2 || !set["user:read"] || !set["role:read"] {
		t.Fatalf("权限集合异常: %+v", set)
	}

	nav, err := svc.NavMenus(context.Background(), 1)
	if err != nil {
		t.Fatalf("NavMenus 返回错误: %v", err)
	}
	if len(nav) != 1 || nav[0].ID != 1 || len(nav[0].Children) != 1 || nav[0].Children[0].ID != 2 {
		t.Fatalf("导航菜单树异常: %+v", nav)
	}
}

func int64Ptr(v int64) *int64 {
	return &v
}
