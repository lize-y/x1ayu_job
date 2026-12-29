package ipallow

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
)

func TestParseEntries(t *testing.T) {
	t.Parallel()

	prefixes, norm, err := ParseEntries([]string{
		"10.0.0.8, 192.168.1.5/24\n10.0.0.8",
		"2001:db8::1",
	})
	if err != nil {
		t.Fatalf("ParseEntries failed: %v", err)
	}
	if len(prefixes) != 3 || len(norm) != 3 {
		t.Fatalf("去重后应有 3 条，实际=%v", norm)
	}
	if norm[0] != "10.0.0.8" || norm[1] != "192.168.1.0/24" || norm[2] != "2001:db8::1" {
		t.Fatalf("规范化结果异常: %v", norm)
	}

	if _, _, err := ParseEntries([]string{"not-an-ip"}); !errors.Is(err, ErrInvalidEntry) {
		t.Fatalf("非法条目应返回 ErrInvalidEntry，实际=%v", err)
	}
}

func TestResolveClientIPTrustedProxies(t *testing.T) {
	t.Parallel()

	trusted, _, err := ParseEntries([]string{"10.0.0.0/8", "127.0.0.1"})
	if err != nil {
		t.Fatalf("ParseEntries failed: %v", err)
	}

	t.Run("非可信代理发来的 X-Forwarded-For 必须忽略以防伪造", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/alerts", http.NoBody)
		req.RemoteAddr = "203.0.113.50:54321"
		req.Header.Set("X-Forwarded-For", "127.0.0.1")
		if got := ResolveClientIP(req, trusted); got.String() != "203.0.113.50" {
			t.Fatalf("应忽略伪造 XFF，期望 203.0.113.50，实际=%s", got.String())
		}
	})

	t.Run("可信代理链路从右向左剥离取真实客户端 IP", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/alerts", http.NoBody)
		req.RemoteAddr = "10.0.0.2:44321"
		req.Header.Set("X-Forwarded-For", "1.1.1.1, 198.51.100.7, 10.0.0.9")
		if got := ResolveClientIP(req, trusted); got.String() != "198.51.100.7" {
			t.Fatalf("期望提取 198.51.100.7，实际=%s", got.String())
		}
	})
}

func TestStoreSelfLockoutAndBuiltinLocalAllow(t *testing.T) {
	t.Parallel()

	store, err := NewStore(StoreConfig{
		LocalAddrsProvider: func() []netip.Prefix {
			return []netip.Prefix{netip.MustParsePrefix("10.20.30.40/32")}
		},
	})
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}

	// 非本机管理员试图开启管理台白名单但不包含自己 IP -> 应触发 ErrSelfLockout
	_, _, err = store.Update(context.Background(), Policy{
		AdminEnabled: true,
		AdminCIDRs:   []string{"192.168.10.0/24"},
	}, netip.MustParseAddr("198.51.100.99"))
	if !errors.Is(err, ErrSelfLockout) {
		t.Fatalf("应触发防自锁错误 ErrSelfLockout，实际=%v", err)
	}

	// 包含自己 IP 时保存成功
	_, _, err = store.Update(context.Background(), Policy{
		AdminEnabled:   true,
		AdminCIDRs:     []string{"198.51.100.99"},
		MetricsEnabled: true,
		MetricsCIDRs:   []string{"172.16.0.0/16"},
	}, netip.MustParseAddr("198.51.100.99"))
	if err != nil {
		t.Fatalf("合法白名单更新失败: %v", err)
	}

	// 本机回环与部署机网卡 IP 始终放行
	for _, local := range []string{"127.0.0.1", "::1", "10.20.30.40"} {
		addr := netip.MustParseAddr(local)
		if !store.IsAllowed(context.Background(), ScopeAdmin, addr) {
			t.Fatalf("部署机本机 IP %s 必须始终允许访问管理台", local)
		}
		if !store.IsAllowed(context.Background(), ScopeMetrics, addr) {
			t.Fatalf("部署机本机 IP %s 必须始终允许访问 /metrics", local)
		}
	}

	// 命中规则的放行，未命中的拦截
	if !store.IsAllowed(context.Background(), ScopeAdmin, netip.MustParseAddr("198.51.100.99")) {
		t.Fatal("命中管理台白名单应放行")
	}
	if store.IsAllowed(context.Background(), ScopeAdmin, netip.MustParseAddr("203.0.113.8")) {
		t.Fatal("未命中管理台白名单应拦截")
	}
	if !store.IsAllowed(context.Background(), ScopeMetrics, netip.MustParseAddr("172.16.5.2")) {
		t.Fatal("命中 /metrics 白名单应放行")
	}
	if store.IsAllowed(context.Background(), ScopeMetrics, netip.MustParseAddr("198.51.100.99")) {
		t.Fatal("未命中 /metrics 白名单应拦截")
	}
}

func TestMiddlewareEnforceAndBypass(t *testing.T) {
	t.Parallel()

	okHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	store, err := NewStore(StoreConfig{})
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}
	_, _, err = store.Update(context.Background(), Policy{
		AdminEnabled: true,
		AdminCIDRs:   []string{"10.1.2.3"},
	}, netip.MustParseAddr("127.0.0.1"))
	if err != nil {
		t.Fatalf("Update failed: %v", err)
	}

	mw := store.Middleware(ScopeAdmin, okHandler)

	reqDenied := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v1/alerts", http.NoBody)
	reqDenied.RemoteAddr = "203.0.113.10:1234"
	recDenied := httptest.NewRecorder()
	mw.ServeHTTP(recDenied, reqDenied)
	if recDenied.Code != http.StatusForbidden || !strings.Contains(recDenied.Body.String(), "IP_FORBIDDEN") {
		t.Fatalf("未命中白名单应返回 403 JSON，实际 code=%d body=%s", recDenied.Code, recDenied.Body.String())
	}

	// 应急总闸 Bypass 开启时放行任意 IP
	bypassStore, err := NewStore(StoreConfig{Bypass: true})
	if err != nil {
		t.Fatalf("NewStore bypass failed: %v", err)
	}
	_, _, _ = bypassStore.Update(context.Background(), Policy{
		AdminEnabled: true,
		AdminCIDRs:   []string{"10.1.2.3"},
	}, netip.MustParseAddr("127.0.0.1"))
	recBypass := httptest.NewRecorder()
	bypassStore.Middleware(ScopeAdmin, okHandler).ServeHTTP(recBypass, reqDenied)
	if recBypass.Code != http.StatusOK {
		t.Fatalf("Bypass 开启时应放行，实际 code=%d", recBypass.Code)
	}
}
