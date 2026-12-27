package scheduler

import (
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/lize-y/x1ayu_job/pkg/contract"
)

func TestComputeBackoffWithoutJitter(t *testing.T) {
	t.Parallel()
	policy := BackoffPolicy{Base: 100 * time.Millisecond, Max: 800 * time.Millisecond}
	tests := []struct {
		name    string
		attempt int
		want    time.Duration
	}{
		{name: "非法 attempt 按第一次", attempt: 0, want: 100 * time.Millisecond},
		{name: "第一次", attempt: 1, want: 100 * time.Millisecond},
		{name: "第二次", attempt: 2, want: 200 * time.Millisecond},
		{name: "第三次", attempt: 3, want: 400 * time.Millisecond},
		{name: "第四次达到上限", attempt: 4, want: 800 * time.Millisecond},
		{name: "第五次保持上限", attempt: 5, want: 800 * time.Millisecond},
		{name: "极大 attempt 不溢出", attempt: 100, want: 800 * time.Millisecond},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := ComputeBackoff(tt.attempt, policy); got != tt.want {
				t.Fatalf("ComputeBackoff(%d) = %v, want %v", tt.attempt, got, tt.want)
			}
		})
	}
}

func TestComputeBackoffWithJitterRange(t *testing.T) {
	t.Parallel()
	policy := BackoffPolicy{Base: 100 * time.Millisecond, Max: 400 * time.Millisecond, JitterRatio: 0.5}
	expectedBase := map[int]time.Duration{
		1: 100 * time.Millisecond,
		2: 200 * time.Millisecond,
		4: 400 * time.Millisecond,
		8: 400 * time.Millisecond,
	}
	for attempt, base := range expectedBase {
		for i := 0; i < 50; i++ {
			got := policy.Delay(attempt)
			if got < base {
				t.Fatalf("attempt=%d 退避 %v 小于基础值 %v", attempt, got, base)
			}
			upper := time.Duration(float64(base) * 1.5)
			if upper > policy.Max {
				upper = policy.Max
			}
			if got > upper {
				t.Fatalf("attempt=%d 退避 %v 超过上界 %v", attempt, got, upper)
			}
		}
	}
}

func TestParseRetryAfter(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 26, 6, 30, 0, 0, time.UTC)
	tests := []struct {
		name    string
		raw     string
		want    time.Duration
		wantErr bool
	}{
		{name: "空值", raw: "", want: 0},
		{name: "秒数", raw: "15", want: 15 * time.Second},
		{name: "零秒", raw: "0", want: 0},
		{name: "HTTP 日期未来", raw: now.Add(3 * time.Second).Format("Mon, 02 Jan 2006 15:04:05 GMT"), want: 3 * time.Second},
		{name: "HTTP 日期过去", raw: now.Add(-3 * time.Second).Format("Mon, 02 Jan 2006 15:04:05 GMT"), want: 0},
		{name: "负数非法", raw: "-1", wantErr: true},
		{name: "格式非法", raw: "soon", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := ParseRetryAfter(tt.raw, now)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("应返回解析错误")
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseRetryAfter() 返回错误: %v", err)
			}
			if got != tt.want {
				t.Fatalf("ParseRetryAfter() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestNextRetryDelay(t *testing.T) {
	t.Parallel()
	policy := BackoffPolicy{Base: time.Second, Max: 10 * time.Second}
	now := time.Now()
	if got := NextRetryDelay(2, policy, "7", now); got != 7*time.Second {
		t.Fatalf("429 Retry-After 应优先 = %v, want 7s", got)
	}
	if got := NextRetryDelay(2, policy, "", now); got != 2*time.Second {
		t.Fatalf("无 Retry-After 应回退指数退避 = %v, want 2s", got)
	}
	if got := NextRetryDelay(2, policy, "bad-value", now); got != 2*time.Second {
		t.Fatalf("非法 Retry-After 应回退指数退避 = %v, want 2s", got)
	}
}

func TestEffectiveHTTPTimeout(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		configured time.Duration
		lease      time.Duration
		want       time.Duration
	}{
		{name: "未超预算保持配置值", configured: time.Second, lease: 4 * time.Second, want: time.Second},
		{name: "超过一半租约自动钳制", configured: 5 * time.Second, lease: 4 * time.Second, want: 2 * time.Second},
		{name: "零配置使用默认并钳制", configured: 0, lease: 4 * time.Second, want: 2 * time.Second},
		{name: "零配置未超预算使用默认", configured: 0, lease: 60 * time.Second, want: 5 * time.Second},
		{name: "租约为零使用默认租约", configured: 10 * time.Second, lease: 0, want: 10 * time.Second},
		{name: "极小租约", configured: 2 * time.Second, lease: time.Second, want: 500 * time.Millisecond},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := EffectiveHTTPTimeout(tt.configured, tt.lease); got != tt.want {
				t.Fatalf("EffectiveHTTPTimeout(%v, %v) = %v, want %v", tt.configured, tt.lease, got, tt.want)
			}
		})
	}
}

func TestNextCronOccurrence(t *testing.T) {
	t.Parallel()
	from := time.Date(2026, 12, 26, 6, 30, 15, 0, time.UTC)
	tests := []struct {
		name     string
		expr     string
		timezone string
		from     time.Time
		want     time.Time
		wantErr  bool
	}{
		{
			name:     "每分钟 UTC",
			expr:     "* * * * *",
			timezone: "UTC",
			from:     from,
			want:     time.Date(2026, 12, 26, 6, 31, 0, 0, time.UTC),
		},
		{
			name:     "上海时区每日九点",
			expr:     "0 9 * * *",
			timezone: "Asia/Shanghai",
			from:     time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC),
			want:     time.Date(2026, 12, 26, 1, 0, 0, 0, time.UTC),
		},
		{
			name:     "描述符每小时",
			expr:     "@hourly",
			timezone: "UTC",
			from:     from,
			want:     time.Date(2026, 12, 26, 7, 0, 0, 0, time.UTC),
		},
		{
			name:     "空表达式非法",
			expr:     "",
			timezone: "UTC",
			from:     from,
			wantErr:  true,
		},
		{
			name:     "非法时区",
			expr:     "0 9 * * *",
			timezone: "Bad/Zone",
			from:     from,
			wantErr:  true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := NextCronOccurrence(tt.expr, tt.timezone, tt.from)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("应返回解析错误")
				}
				return
			}
			if err != nil {
				t.Fatalf("NextCronOccurrence() 返回错误: %v", err)
			}
			if !got.Equal(tt.want) {
				t.Fatalf("NextCronOccurrence() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestIDsAndTruncation(t *testing.T) {
	t.Parallel()
	runID1, err := NewRunID()
	if err != nil {
		t.Fatalf("NewRunID() 返回错误: %v", err)
	}
	runID2, err := NewRunID()
	if err != nil {
		t.Fatalf("NewRunID() 返回错误: %v", err)
	}
	if len(runID1) != 36 || runID1 == runID2 {
		t.Fatalf("NewRunID() 结果异常: %q, %q", runID1, runID2)
	}

	token, err := NewRandomToken(16)
	if err != nil {
		t.Fatalf("NewRandomToken() 返回错误: %v", err)
	}
	if len(token) != 32 {
		t.Fatalf("NewRandomToken(16) 长度 = %d, want 32", len(token))
	}
	if _, tokenErr := NewRandomToken(0); tokenErr == nil {
		t.Fatalf("NewRandomToken(0) 应返回错误")
	}
	hashed := HashCallbackToken(token)
	if len(hashed) != 64 || hashed == token {
		t.Fatalf("HashCallbackToken() 结果异常: %q", hashed)
	}
	otherToken, err := NewRandomToken(16)
	if err != nil {
		t.Fatalf("NewRandomToken(16) 返回错误: %v", err)
	}
	if HashCallbackToken(otherToken) == hashed {
		t.Fatalf("不同令牌不应得到相同哈希")
	}
	if !VerifyCallbackToken(token, hashed) {
		t.Fatal("合法回调令牌应通过校验")
	}
	if VerifyCallbackToken(otherToken, hashed) || VerifyCallbackToken(token, "") || VerifyCallbackToken("", hashed) {
		t.Fatal("非法或缺失回调令牌不应通过校验")
	}

	raw := "ab\x00中文字符串"
	sanitized := sanitizeText(raw)
	if strings.ContainsRune(sanitized, 0) || !utf8.ValidString(sanitized) {
		t.Fatalf("sanitizeText() 未清理 NUL 或非法 UTF-8: %q", sanitized)
	}
	truncated := truncateUTF8(strings.Repeat("中", 10), 10)
	if len(truncated) > 10 || !utf8.ValidString(truncated) {
		t.Fatalf("truncateUTF8() 截断结果非法: %q (len=%d)", truncated, len(truncated))
	}
	if truncateUTF8("abc", 0) != "" {
		t.Fatalf("truncateUTF8(_, 0) 应返回空串")
	}
}

func TestBuildTargetURL(t *testing.T) {
	t.Parallel()
	got, err := buildTargetURL("https://example.com/", "/jobs/ok?x=1")
	if err != nil {
		t.Fatalf("buildTargetURL() 返回错误: %v", err)
	}
	if got != "https://example.com/jobs/ok?x=1" {
		t.Fatalf("buildTargetURL() = %q", got)
	}
	if _, err := buildTargetURL("", "/jobs"); err == nil {
		t.Fatalf("空 base_url 应返回错误")
	}
	if _, err := buildTargetURL("https://example.com", ""); err == nil {
		t.Fatalf("空 target_path 应返回错误")
	}
}

func TestOutcomeForStatusClass(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		class      contract.HTTPStatusClass
		allowAsync bool
		want       string
	}{
		{name: "200 同步成功", class: contract.StatusSyncSuccess, want: AttemptOutcomeSucceeded},
		{name: "202 允许异步", class: contract.StatusAsyncAccepted, allowAsync: true, want: AttemptOutcomeAccepted202},
		{name: "202 禁止异步", class: contract.StatusAsyncAccepted, allowAsync: false, want: AttemptOutcomePermanentErr},
		{name: "429 限流可重试", class: contract.StatusRateLimited, want: AttemptOutcomeRetryableErr},
		{name: "5xx 服务端异常可重试", class: contract.StatusServerError, want: AttemptOutcomeRetryableErr},
		{name: "4xx 永久失败", class: contract.StatusClientError, want: AttemptOutcomePermanentErr},
		{name: "未预期状态码永久失败", class: contract.StatusUnexpected, want: AttemptOutcomePermanentErr},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := outcomeForStatusClass(tc.class, tc.allowAsync); got != tc.want {
				t.Fatalf("outcomeForStatusClass(%q, %v) = %q，期望 %q", tc.class, tc.allowAsync, got, tc.want)
			}
		})
	}
}
