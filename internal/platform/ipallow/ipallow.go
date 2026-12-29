// Package ipallow 提供管理台与 /metrics 入口的 IP/CIDR 白名单访问控制。
//
// 配置持久化在 PostgreSQL system_configs['security.ip_allowlist'] 中并附带短时内存缓存，
// 部署机本机回环与网卡 IP 始终内置放行，支持 TRUSTED_PROXIES 防伪造真实 IP 解析、
// 防管理员自锁校验以及 IP_ALLOWLIST_BYPASS 应急总闸。
package ipallow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lize-y/x1ayu_job/internal/platform/observability"
	"github.com/lize-y/x1ayu_job/internal/platform/sysconfig"
)

// ConfigKeyIPAllowlist 为 system_configs 表中 IP 白名单策略的配置键。
const ConfigKeyIPAllowlist = "security.ip_allowlist"

// Scope 表示白名单管控的入口范围。
type Scope string

const (
	// ScopeAdmin 表示管理台页面与管理接口。
	ScopeAdmin Scope = "admin"
	// ScopeMetrics 表示 Prometheus /metrics 采集入口。
	ScopeMetrics Scope = "metrics"
)

const (
	defaultCacheTTL = 15 * time.Second
	maxEntriesCount = 256
)

// 领域哨兵错误。
var (
	// ErrInvalidEntry 表示白名单中存在非法的 IP 或 CIDR 条目。
	ErrInvalidEntry = errors.New("ipallow: IP 或 CIDR 格式不合法")
	// ErrSelfLockout 表示开启管理台白名单时当前操作者 IP 不在放行范围内，为防止自锁拒绝保存。
	ErrSelfLockout = errors.New("ipallow: 当前访问 IP 不在管理台白名单内，为防止自锁已拒绝保存")
)

// Policy 表示存储在 system_configs['security.ip_allowlist'] 中的动态白名单配置。
type Policy struct {
	AdminEnabled   bool     `json:"admin_enabled"`
	AdminCIDRs     []string `json:"admin_cidrs"`
	MetricsEnabled bool     `json:"metrics_enabled"`
	MetricsCIDRs   []string `json:"metrics_cidrs"`
}

// DefaultPolicy 返回默认安全策略（默认均不启用，不阻断既有流量）。
func DefaultPolicy() Policy {
	return Policy{
		AdminEnabled:   false,
		AdminCIDRs:     []string{},
		MetricsEnabled: false,
		MetricsCIDRs:   []string{},
	}
}

// View 表示面向管理台前端展示的完整安全白名单视图。
type View struct {
	AdminEnabled      bool      `json:"admin_enabled"`
	AdminCIDRs        []string  `json:"admin_cidrs"`
	MetricsEnabled    bool      `json:"metrics_enabled"`
	MetricsCIDRs      []string  `json:"metrics_cidrs"`
	BuiltinLocalCIDRs []string  `json:"builtin_local_cidrs"`
	TrustedProxies    []string  `json:"trusted_proxies"`
	BypassEnabled     bool      `json:"bypass_enabled"`
	CurrentClientIP   string    `json:"current_client_ip"`
	UpdatedAt         time.Time `json:"updated_at"`
}

// StoreConfig 表示白名单存储与拦截器的构造配置。
type StoreConfig struct {
	// Pool 为可选数据库连接池；为空时仅使用内存策略（便于纯单元测试）。
	Pool *pgxpool.Pool
	// TrustedProxies 为环境变量注入的可信反向代理 IP/CIDR 列表。
	TrustedProxies []string
	// Bypass 为应急总闸，true 时跳过全部白名单拦截。
	Bypass bool
	// Logger 为结构化日志器，为 nil 时使用 slog.Default()。
	Logger *slog.Logger
	// Now 为时间基准函数，为 nil 时使用 time.Now。
	Now func() time.Time
	// LocalAddrsProvider 为可选本机地址探测函数，仅用于测试替换。
	LocalAddrsProvider func() []netip.Prefix
}

type compiledPolicy struct {
	policy        Policy
	adminPrefixes []netip.Prefix
	metricPrefix  []netip.Prefix
	updatedAt     time.Time
}

// Store 负责读写 IP 白名单配置、维护内存缓存并提供 HTTP 拦截中间件。
type Store struct {
	sysConfig        *sysconfig.Store
	trustedProxies   []netip.Prefix
	trustedProxyText []string
	builtinLocal     []netip.Prefix
	builtinLocalText []string
	bypass           bool
	logger           *slog.Logger
	now              func() time.Time
	cacheTTL         time.Duration
	mu               sync.RWMutex
	cached           compiledPolicy
	cachedAt         time.Time
	hasCache         bool
}

// NewStore 校验配置并创建 IP 白名单存储与拦截器。
func NewStore(cfg StoreConfig) (*Store, error) {
	var sc *sysconfig.Store
	if cfg.Pool != nil {
		var err error
		sc, err = sysconfig.NewStore(cfg.Pool)
		if err != nil {
			return nil, err
		}
	}
	trustedPrefixes, trustedText, err := ParseEntries(cfg.TrustedProxies)
	if err != nil {
		return nil, fmt.Errorf("ipallow: 解析 TRUSTED_PROXIES 失败: %w", err)
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	localProvider := cfg.LocalAddrsProvider
	if localProvider == nil {
		localProvider = detectLocalPrefixes
	}
	localPrefixes := mergeBuiltinLocalPrefixes(localProvider())
	localText := make([]string, 0, len(localPrefixes))
	for _, p := range localPrefixes {
		localText = append(localText, p.String())
	}

	return &Store{
		sysConfig:        sc,
		trustedProxies:   trustedPrefixes,
		trustedProxyText: trustedText,
		builtinLocal:     localPrefixes,
		builtinLocalText: localText,
		bypass:           cfg.Bypass,
		logger:           logger,
		now:              nowFn,
		cacheTTL:         defaultCacheTTL,
		cached: compiledPolicy{
			policy: DefaultPolicy(),
		},
	}, nil
}

// ParseEntries 解析并规范化多条 IP/CIDR 字符串（自动去重、单 IP 转为 /32 或 /128）。
func ParseEntries(raw []string) ([]netip.Prefix, []string, error) {
	seen := make(map[netip.Prefix]struct{}, len(raw))
	prefixes := make([]netip.Prefix, 0, len(raw))
	normalized := make([]string, 0, len(raw))

	for _, item := range raw {
		// 兼容单个元素中以逗号、分号、换行或空白分隔的批量输入。
		fields := strings.FieldsFunc(item, func(r rune) bool {
			return r == ',' || r == ';' || r == '\n' || r == '\r' || r == '\t' || r == ' '
		})
		for _, token := range fields {
			trimmed := strings.TrimSpace(token)
			if trimmed == "" {
				continue
			}
			prefix, err := parseSingleEntry(trimmed)
			if err != nil {
				return nil, nil, err
			}
			if _, exists := seen[prefix]; exists {
				continue
			}
			seen[prefix] = struct{}{}
			prefixes = append(prefixes, prefix)
			normalized = append(normalized, formatNormalizedEntry(prefix))
			if len(prefixes) > maxEntriesCount {
				return nil, nil, fmt.Errorf("%w: 白名单条目数不能超过 %d 条", ErrInvalidEntry, maxEntriesCount)
			}
		}
	}
	return prefixes, normalized, nil
}

func parseSingleEntry(raw string) (netip.Prefix, error) {
	if strings.Contains(raw, "/") {
		p, err := netip.ParsePrefix(raw)
		if err != nil {
			return netip.Prefix{}, fmt.Errorf("%w: %q", ErrInvalidEntry, raw)
		}
		return p.Masked(), nil
	}
	addr, err := netip.ParseAddr(raw)
	if err != nil {
		return netip.Prefix{}, fmt.Errorf("%w: %q", ErrInvalidEntry, raw)
	}
	addr = addr.Unmap()
	return netip.PrefixFrom(addr, addr.BitLen()), nil
}

func formatNormalizedEntry(p netip.Prefix) string {
	addr := p.Addr().Unmap()
	if p.Bits() == addr.BitLen() {
		return addr.String()
	}
	return p.Masked().String()
}

// ClientIP 根据可信反向代理配置解析请求的真实客户端 IP。
// 仅当直连 RemoteAddr 命中 trustedProxies 时，才从右向左剥离可信代理并解析 X-Forwarded-For / X-Real-IP。
func (s *Store) ClientIP(r *http.Request) netip.Addr {
	if r == nil {
		return netip.Addr{}
	}
	var trusted []netip.Prefix
	if s != nil {
		trusted = s.trustedProxies
	}
	return ResolveClientIP(r, trusted)
}

// ResolveClientIP 按可信代理前缀解析请求客户端真实 IP，防止客户端伪造 X-Forwarded-For 绕过白名单。
func ResolveClientIP(r *http.Request, trustedProxies []netip.Prefix) netip.Addr {
	if r == nil {
		return netip.Addr{}
	}
	remoteAddr := parseRemoteIP(r.RemoteAddr)
	if !remoteAddr.IsValid() {
		return netip.Addr{}
	}
	if len(trustedProxies) == 0 || !matchesAny(remoteAddr, trustedProxies) {
		return remoteAddr
	}

	if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
		parts := strings.Split(xff, ",")
		// 从右向左跳过可信代理，返回第一个非可信代理的真实客户端 IP。
		for i := len(parts) - 1; i >= 0; i-- {
			addr, err := netip.ParseAddr(strings.TrimSpace(parts[i]))
			if err != nil {
				continue
			}
			addr = addr.Unmap()
			if !matchesAny(addr, trustedProxies) {
				return addr
			}
		}
	}

	if xri := strings.TrimSpace(r.Header.Get("X-Real-IP")); xri != "" {
		if addr, err := netip.ParseAddr(xri); err == nil {
			return addr.Unmap()
		}
	}
	return remoteAddr
}

func parseRemoteIP(remoteAddr string) netip.Addr {
	trimmed := strings.TrimSpace(remoteAddr)
	if trimmed == "" {
		return netip.Addr{}
	}
	if host, _, err := net.SplitHostPort(trimmed); err == nil {
		trimmed = host
	}
	// 去除 IPv6 Zone ID（如 fe80::1%eth0）。
	if idx := strings.IndexByte(trimmed, '%'); idx >= 0 {
		trimmed = trimmed[:idx]
	}
	addr, err := netip.ParseAddr(trimmed)
	if err != nil {
		return netip.Addr{}
	}
	return addr.Unmap()
}

// Get 读取当前白名单动态策略并刷新内存缓存。
func (s *Store) Get(ctx context.Context) (Policy, time.Time, error) {
	if s == nil {
		return DefaultPolicy(), time.Time{}, errors.New("ipallow: 白名单存储未初始化")
	}
	if s.sysConfig == nil {
		s.mu.RLock()
		cp := s.cached
		s.mu.RUnlock()
		return clonePolicy(cp.policy), cp.updatedAt, nil
	}
	policy := DefaultPolicy()
	found, updatedAt, err := s.sysConfig.GetJSON(ctx, ConfigKeyIPAllowlist, &policy)
	if err != nil {
		return Policy{}, time.Time{}, fmt.Errorf("ipallow: 读取 IP 白名单配置失败: %w", err)
	}
	if !found {
		policy = DefaultPolicy()
	}
	compiled, compileErr := compilePolicy(policy, updatedAt)
	if compileErr != nil {
		return Policy{}, time.Time{}, compileErr
	}
	s.setCache(compiled)
	return clonePolicy(compiled.policy), updatedAt, nil
}

// GetView 返回包含内置本机 IP、可信代理状态与当前客户端 IP 的前端展示视图。
func (s *Store) GetView(ctx context.Context, currentClientIP string) (View, error) {
	policy, updatedAt, err := s.Get(ctx)
	if err != nil {
		return View{}, err
	}
	return View{
		AdminEnabled:      policy.AdminEnabled,
		AdminCIDRs:        policy.AdminCIDRs,
		MetricsEnabled:    policy.MetricsEnabled,
		MetricsCIDRs:      policy.MetricsCIDRs,
		BuiltinLocalCIDRs: append([]string(nil), s.builtinLocalText...),
		TrustedProxies:    append([]string(nil), s.trustedProxyText...),
		BypassEnabled:     s.bypass,
		CurrentClientIP:   strings.TrimSpace(currentClientIP),
		UpdatedAt:         updatedAt,
	}, nil
}

// Update 校验、规范化并保存白名单配置；开启管理台白名单时自动执行防自锁校验。
func (s *Store) Update(ctx context.Context, input Policy, currentClientIP netip.Addr) (Policy, time.Time, error) {
	if s == nil {
		return Policy{}, time.Time{}, errors.New("ipallow: 白名单存储未初始化")
	}
	adminPrefixes, adminNorm, err := ParseEntries(input.AdminCIDRs)
	if err != nil {
		return Policy{}, time.Time{}, fmt.Errorf("管理台白名单格式错误: %w", err)
	}
	metricsPrefixes, metricsNorm, err := ParseEntries(input.MetricsCIDRs)
	if err != nil {
		return Policy{}, time.Time{}, fmt.Errorf("/metrics 白名单格式错误: %w", err)
	}

	normalized := Policy{
		AdminEnabled:   input.AdminEnabled,
		AdminCIDRs:     adminNorm,
		MetricsEnabled: input.MetricsEnabled,
		MetricsCIDRs:   metricsNorm,
	}

	// 防自锁校验：开启管理台白名单时，当前操作者 IP 必须命中本机内置列表或新保存的管理台白名单。
	if normalized.AdminEnabled && currentClientIP.IsValid() {
		ip := currentClientIP.Unmap()
		if !matchesAny(ip, s.builtinLocal) && !matchesAny(ip, adminPrefixes) {
			return Policy{}, time.Time{}, fmt.Errorf("%w（当前 IP: %s）", ErrSelfLockout, ip.String())
		}
	}

	updatedAt := s.now().UTC()
	if s.sysConfig != nil {
		var saveErr error
		updatedAt, saveErr = s.sysConfig.SetJSON(ctx, ConfigKeyIPAllowlist, "管理台与 /metrics 访问 IP/CIDR 白名单配置", normalized)
		if saveErr != nil {
			return Policy{}, time.Time{}, fmt.Errorf("ipallow: 保存 IP 白名单配置失败: %w", saveErr)
		}
	}

	compiled := compiledPolicy{
		policy:        normalized,
		adminPrefixes: adminPrefixes,
		metricPrefix:  metricsPrefixes,
		updatedAt:     updatedAt,
	}
	s.setCache(compiled)
	return clonePolicy(normalized), updatedAt, nil
}

// IsAllowed 判断指定 IP 是否被允许访问目标入口（管理台或 /metrics）。
func (s *Store) IsAllowed(ctx context.Context, scope Scope, ip netip.Addr) bool {
	if s == nil || s.bypass {
		return true
	}
	if ip.IsValid() && matchesAny(ip.Unmap(), s.builtinLocal) {
		return true
	}
	cp := s.getCached(ctx)
	switch scope {
	case ScopeAdmin:
		if !cp.policy.AdminEnabled {
			return true
		}
		return ip.IsValid() && matchesAny(ip.Unmap(), cp.adminPrefixes)
	case ScopeMetrics:
		if !cp.policy.MetricsEnabled {
			return true
		}
		return ip.IsValid() && matchesAny(ip.Unmap(), cp.metricPrefix)
	default:
		return true
	}
}

// Middleware 返回用于保护管理台或 /metrics 入口的 HTTP 白名单拦截中间件。
func (s *Store) Middleware(scope Scope, next http.Handler) http.Handler {
	if next == nil {
		return http.NotFoundHandler()
	}
	if s == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clientIP := s.ClientIP(r)
		if s.IsAllowed(r.Context(), scope, clientIP) {
			next.ServeHTTP(w, r)
			return
		}
		s.logger.WarnContext(r.Context(), "IP 白名单拦截请求",
			slog.String("trace_id", observability.TraceIDFromContext(r.Context())),
			slog.String("scope", string(scope)),
			slog.String("client_ip", clientIP.String()),
			slog.String("method", r.Method),
			slog.String("path", r.URL.Path),
		)
		s.writeForbiddenResponse(w, r)
	})
}

func (s *Store) writeForbiddenResponse(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/api/") || strings.Contains(strings.ToLower(r.Header.Get("Accept")), "application/json") {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusForbidden)
		if err := json.NewEncoder(w).Encode(map[string]string{
			"code":    "IP_FORBIDDEN",
			"message": "当前来源 IP 不在允许访问的白名单内",
		}); err != nil {
			s.logger.WarnContext(r.Context(), "写入 IP 白名单 403 JSON 响应失败", slog.String("error", err.Error()))
		}
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusForbidden)
	if _, err := w.Write([]byte("403 Forbidden: 当前来源 IP 不在允许访问的白名单内\n")); err != nil {
		s.logger.WarnContext(r.Context(), "写入 IP 白名单 403 文本响应失败", slog.String("error", err.Error()))
	}
}

func (s *Store) setCache(cp compiledPolicy) {
	s.mu.Lock()
	s.cached = cp
	s.cachedAt = s.now()
	s.hasCache = true
	s.mu.Unlock()
}

func (s *Store) getCached(ctx context.Context) compiledPolicy {
	now := s.now()
	s.mu.RLock()
	if s.hasCache && now.Sub(s.cachedAt) < s.cacheTTL {
		cp := s.cached
		s.mu.RUnlock()
		return cp
	}
	fallback := s.cached
	s.mu.RUnlock()

	if s.sysConfig == nil {
		return fallback
	}
	if _, _, err := s.Get(ctx); err != nil {
		s.logger.WarnContext(ctx, "读取 IP 白名单配置失败，已降级使用上次缓存策略",
			slog.String("error", err.Error()),
		)
		return fallback
	}
	s.mu.RLock()
	cp := s.cached
	s.mu.RUnlock()
	return cp
}

func compilePolicy(p Policy, updatedAt time.Time) (compiledPolicy, error) {
	adminPrefixes, adminNorm, err := ParseEntries(p.AdminCIDRs)
	if err != nil {
		return compiledPolicy{}, err
	}
	metricsPrefixes, metricsNorm, err := ParseEntries(p.MetricsCIDRs)
	if err != nil {
		return compiledPolicy{}, err
	}
	return compiledPolicy{
		policy: Policy{
			AdminEnabled:   p.AdminEnabled,
			AdminCIDRs:     adminNorm,
			MetricsEnabled: p.MetricsEnabled,
			MetricsCIDRs:   metricsNorm,
		},
		adminPrefixes: adminPrefixes,
		metricPrefix:  metricsPrefixes,
		updatedAt:     updatedAt,
	}, nil
}

func clonePolicy(p Policy) Policy {
	return Policy{
		AdminEnabled:   p.AdminEnabled,
		AdminCIDRs:     append([]string{}, p.AdminCIDRs...),
		MetricsEnabled: p.MetricsEnabled,
		MetricsCIDRs:   append([]string{}, p.MetricsCIDRs...),
	}
}

func matchesAny(addr netip.Addr, prefixes []netip.Prefix) bool {
	if !addr.IsValid() {
		return false
	}
	for _, p := range prefixes {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

func mergeBuiltinLocalPrefixes(extra []netip.Prefix) []netip.Prefix {
	base := []netip.Prefix{
		netip.MustParsePrefix("127.0.0.0/8"),
		netip.MustParsePrefix("::1/128"),
	}
	seen := make(map[netip.Prefix]struct{}, len(base)+len(extra))
	out := make([]netip.Prefix, 0, len(base)+len(extra))
	for _, p := range append(base, extra...) {
		if !p.IsValid() {
			continue
		}
		m := p.Masked()
		if _, exists := seen[m]; exists {
			continue
		}
		seen[m] = struct{}{}
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].String() < out[j].String()
	})
	return out
}

func detectLocalPrefixes() []netip.Prefix {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return nil
	}
	out := make([]netip.Prefix, 0, len(addrs))
	for _, raw := range addrs {
		var ip net.IP
		switch v := raw.(type) {
		case *net.IPNet:
			ip = v.IP
		case *net.IPAddr:
			ip = v.IP
		}
		if ip == nil {
			continue
		}
		addr, ok := netip.AddrFromSlice(ip)
		if !ok {
			continue
		}
		addr = addr.Unmap()
		if addr.IsLoopback() || addr.IsUnspecified() || addr.IsLinkLocalUnicast() || addr.IsLinkLocalMulticast() {
			continue
		}
		out = append(out, netip.PrefixFrom(addr, addr.BitLen()))
	}
	return out
}
