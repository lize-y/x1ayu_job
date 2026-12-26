package scheduler

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
)

// ParseCronSchedule 使用 robfig/cron/v3 解析标准 Cron 表达式并绑定任务时区。
//
// 仅用于表达式解析与下一次触发时间计算，不在内存中注册定时回调。
func ParseCronSchedule(expr, timezone string) (cron.Schedule, error) {
	spec := strings.TrimSpace(expr)
	if spec == "" {
		return nil, errors.New("scheduler: Cron 表达式不能为空")
	}
	tz := strings.TrimSpace(timezone)
	if tz == "" {
		tz = "UTC"
	}
	if !strings.HasPrefix(spec, "TZ=") && !strings.HasPrefix(spec, "CRON_TZ=") {
		spec = "CRON_TZ=" + tz + " " + spec
	}
	parser := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)
	schedule, err := parser.Parse(spec)
	if err != nil {
		return nil, fmt.Errorf("scheduler: 解析 Cron 表达式失败: %w", err)
	}
	return schedule, nil
}

// NextCronOccurrence 计算给定时间之后的下一次 Cron 触发时间，并返回 UTC 时间。
func NextCronOccurrence(expr, timezone string, from time.Time) (time.Time, error) {
	schedule, err := ParseCronSchedule(expr, timezone)
	if err != nil {
		return time.Time{}, err
	}
	if from.IsZero() {
		from = time.Now().UTC()
	}
	next := schedule.Next(from.UTC())
	if next.IsZero() {
		return time.Time{}, errors.New("scheduler: Cron 表达式在未来五年内没有可触发时间")
	}
	return next.UTC(), nil
}
