package auth

import "context"

type sessionContextKey struct{}

// SessionCarrier 抽象 HTTP 请求中读取会话 Cookie 的最小能力，使 domain/auth 保持零 net/http 依赖。
// 传输层在调用 Authenticate 时传入实现了该接口的请求适配器。
type SessionCarrier interface {
	// CookieValue 返回指定名称的 Cookie 值，未携带或请求为空时返回空字符串。
	CookieValue(name string) string
}

// WithSession 将会话信息写入 context，供后续中间件与处理器读取。
func WithSession(ctx context.Context, session Session) context.Context {
	return context.WithValue(ctx, sessionContextKey{}, session)
}

// SessionFromContext 从 context 中读取已认证会话。
func SessionFromContext(ctx context.Context) (Session, bool) {
	if ctx == nil {
		return Session{}, false
	}
	session, ok := ctx.Value(sessionContextKey{}).(Session)
	return session, ok
}

// SessionAuthenticator 为认证中间件依赖的最小会话认证接口。
type SessionAuthenticator interface {
	Authenticate(ctx context.Context, carrier SessionCarrier) (Session, error)
}

// PermissionChecker 为 RBAC 中间件依赖的最小权限校验接口。
type PermissionChecker interface {
	HasPermission(ctx context.Context, userID int64, permCode string) (bool, error)
}
