package scheduler

import (
	"testing"
	"time"
)

func TestNormalizeAcceptedExpirePolicy(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		raw     string
		want    string
		wantErr bool
	}{
		{name: "空值默认 DEAD", raw: "", want: AcceptedExpirePolicyDead},
		{name: "空白默认 DEAD", raw: "   ", want: AcceptedExpirePolicyDead},
		{name: "小写 dead 归一化", raw: "dead", want: AcceptedExpirePolicyDead},
		{name: "小写 retry 归一化", raw: " retry ", want: AcceptedExpirePolicyRetry},
		{name: "非法值报错", raw: "NEVER", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := normalizeAcceptedExpirePolicy(tt.raw)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("normalizeAcceptedExpirePolicy(%q) 应返回错误，实际 %q", tt.raw, got)
				}
				return
			}
			if err != nil || got != tt.want {
				t.Fatalf("normalizeAcceptedExpirePolicy(%q) = (%q, %v)，期望 %q", tt.raw, got, err, tt.want)
			}
		})
	}
}

func TestClampExtendSeconds(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		requested int
		ttl       int
		want      int
	}{
		{name: "缺省使用任务租约时长", requested: 0, ttl: 120, want: 120},
		{name: "负数使用任务租约时长", requested: -5, ttl: 120, want: 120},
		{name: "正常步长保持不变", requested: 30, ttl: 120, want: 30},
		{name: "超过上限钳制到任务租约时长", requested: 999, ttl: 120, want: 120},
		{name: "任务租约非法时回退默认时长", requested: 0, ttl: 0, want: int(DefaultAcceptedLeaseTTL / time.Second)},
		{name: "最小步长为 1 秒", requested: 1, ttl: 120, want: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := clampExtendSeconds(tt.requested, tt.ttl); got != tt.want {
				t.Fatalf("clampExtendSeconds(%d, %d) = %d，期望 %d", tt.requested, tt.ttl, got, tt.want)
			}
		})
	}
}

func TestAcceptedLeaseMaxLifetime(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		ttl  int
		want time.Duration
	}{
		{name: "默认 300 秒使用 1 小时下限", ttl: 300, want: time.Hour},
		{name: "非法值使用默认时长并落到 1 小时下限", ttl: 0, want: time.Hour},
		{name: "1000 秒取 6 倍", ttl: 1000, want: 6000 * time.Second},
		{name: "600 秒 6 倍仍为 1 小时下限", ttl: 600, want: time.Hour},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := AcceptedLeaseMaxLifetime(tt.ttl); got != tt.want {
				t.Fatalf("AcceptedLeaseMaxLifetime(%d) = %v，期望 %v", tt.ttl, got, tt.want)
			}
		})
	}
}
