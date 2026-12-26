package scheduler

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// 默认退避策略参数：基础延迟 1 秒、上限 5 分钟、抖动比例 20%。
const (
	DefaultBackoffBase        = 1 * time.Second
	DefaultBackoffMax         = 5 * time.Minute
	DefaultBackoffJitterRatio = 0.2
)

// BackoffPolicy 表示指数退避与 Jitter 策略参数。
type BackoffPolicy struct {
	Base        time.Duration
	Max         time.Duration
	JitterRatio float64
}

// DefaultBackoffPolicy 返回默认的指数退避策略。
func DefaultBackoffPolicy() BackoffPolicy {
	return BackoffPolicy{
		Base:        DefaultBackoffBase,
		Max:         DefaultBackoffMax,
		JitterRatio: DefaultBackoffJitterRatio,
	}
}

func (p BackoffPolicy) normalized() BackoffPolicy {
	if p.Base <= 0 {
		p.Base = DefaultBackoffBase
	}
	if p.Max <= 0 {
		p.Max = DefaultBackoffMax
	}
	if p.Base > p.Max {
		p.Base = p.Max
	}
	if p.JitterRatio < 0 {
		p.JitterRatio = 0
	}
	if p.JitterRatio > 1 {
		p.JitterRatio = 1
	}
	return p
}

// Delay 计算第 attempt 次尝试失败后的指数退避延迟（含 Jitter）。
func (p BackoffPolicy) Delay(attempt int) time.Duration {
	p = p.normalized()
	if attempt < 1 {
		attempt = 1
	}
	base := p.Base
	for i := 1; i < attempt; i++ {
		if base >= p.Max/2 {
			base = p.Max
			break
		}
		base *= 2
	}
	if base > p.Max {
		base = p.Max
	}
	if p.JitterRatio == 0 {
		return base
	}
	factor := 1 + jitterUnit()*p.JitterRatio
	delayed := time.Duration(float64(base) * factor)
	if delayed > p.Max {
		delayed = p.Max
	}
	if delayed < 0 {
		return base
	}
	return delayed
}

// ComputeBackoff 是 BackoffPolicy.Delay 的包级便捷函数。
func ComputeBackoff(attempt int, policy BackoffPolicy) time.Duration {
	return policy.Delay(attempt)
}

func jitterUnit() float64 {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return 0
	}
	value := binary.BigEndian.Uint64(buf[:]) >> 11
	return float64(value) / float64(uint64(1)<<53)
}

// ParseRetryAfter 解析 429 响应中的 Retry-After 头，支持秒数与 HTTP-date 两种格式。
func ParseRetryAfter(raw string, now time.Time) (time.Duration, error) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return 0, nil
	}
	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil {
		if seconds < 0 {
			return 0, errors.New("scheduler: Retry-After 秒数不能为负数")
		}
		if seconds > math.MaxInt64/int64(time.Second) {
			return 0, errors.New("scheduler: Retry-After 秒数超出范围")
		}
		return time.Duration(seconds) * time.Second, nil
	}
	target, err := http.ParseTime(value)
	if err != nil {
		return 0, fmt.Errorf("scheduler: 解析 Retry-After 失败: %w", err)
	}
	if now.IsZero() {
		now = time.Now()
	}
	delay := target.Sub(now)
	if delay < 0 {
		return 0, nil
	}
	return delay, nil
}

// NextRetryDelay 优先遵循 429 Retry-After，解析失败或未携带时回退到指数退避 + Jitter。
func NextRetryDelay(attempt int, policy BackoffPolicy, retryAfter string, now time.Time) time.Duration {
	if delay, err := ParseRetryAfter(retryAfter, now); err == nil && delay > 0 {
		return delay
	}
	return policy.Delay(attempt)
}

// EffectiveHTTPTimeout 按超时预算约束钳制单次 HTTP 超时，保证不超过调度租约时长的一半。
func EffectiveHTTPTimeout(configured, dispatchLeaseTTL time.Duration) time.Duration {
	if dispatchLeaseTTL <= 0 {
		dispatchLeaseTTL = DefaultDispatchLeaseTTL
	}
	maxTimeout := dispatchLeaseTTL / 2
	if configured <= 0 {
		configured = DefaultHTTPTimeout
	}
	if configured > maxTimeout {
		return maxTimeout
	}
	return configured
}
