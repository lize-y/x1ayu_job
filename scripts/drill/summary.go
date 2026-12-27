package main

import (
	"fmt"
	"strings"
	"time"

	"github.com/lize-y/x1ayu_job/internal/platform/metrics"
)

// printDrillA 输出演练 A 的实测结果与验收结论。
func printDrillA(result drillAMetrics) {
	fmt.Println("  ┌─ 演练 A 实测指标 ─────────────────────────────────────────────")
	fmt.Printf("  │ 任务数 / 网关总收包 / 重复下发数 : %d / %d / %d（零双发=%v）\n",
		result.TaskCount, result.GatewayTotal, result.DuplicateCount, result.DuplicateCount == 0)
	fmt.Printf("  │ 总耗时 / 实际 QPS                : %s / %.2f req/s\n",
		result.TotalDuration.Round(time.Millisecond), result.QPS)
	fmt.Printf("  │ 单次投递延迟 P50 / P95 / P99     : %s / %s / %s\n",
		result.P50.Round(time.Microsecond), result.P95.Round(time.Microsecond), result.P99.Round(time.Microsecond))
	fmt.Printf("  │ TraceID 全链路一致               : %d / %d\n", result.TraceMatched, result.TaskCount)
	fmt.Printf("  │ /metrics 校验                    : %s=%v, %s=%v\n",
		metrics.MetricDispatchTotal, result.DispatchMetricOK,
		metrics.MetricDispatchDurationSeconds, result.DurationMetricOK)
	printMetricsExcerpt("演练 A", result.MetricsExcerpt)
	fmt.Println("  └──────────────────────────────────────────────────────────────")
}

// printDrillB 输出演练 B 三个子场景的实测结果与验收结论。
func printDrillB(result drillBMetrics) {
	fmt.Println("  ┌─ 演练 B 实测指标 ─────────────────────────────────────────────")
	fmt.Printf("  │ B1 心跳续租保活      : 心跳=%d 次, 耗时=%s, 终态=%s (attempt=%d)\n",
		result.B1Heartbeats, result.B1Elapsed.Round(time.Millisecond), result.B1Status, result.B1Attempt)
	fmt.Printf("  │ B2 ACCEPTED 超时 DEAD: 终态=%s (attempt=%d), 回收耗时=%s, River 告警=%d 条, 晚到回调=%s\n",
		result.B2Status, result.B2Attempt, result.B2ReclaimElapsed.Round(time.Millisecond),
		result.B2RiverAlerts, result.B2LateCallback)
	fmt.Printf("  │ B3 DISPATCHING 强杀  : 回收 RETRY_WAIT 耗时=%s, 旧 attempt 回调=%s, 终态=%s (attempt=%d)\n",
		result.B3ReclaimElapsed.Round(time.Millisecond), result.B3StaleCallback,
		result.B3FinalStatus, result.B3FinalAttempt)
	fmt.Printf("  │ /metrics %s{stage=\"ACCEPTED\",action=\"DEAD\"} 命中: %v\n",
		metrics.MetricLeaseReclaimedTotal, result.B2MetricsHit)
	printMetricsExcerpt("演练 B", result.MetricsExcerpt)
	fmt.Println("  └──────────────────────────────────────────────────────────────")
}

// printDrillC 输出演练 C 的实测结果与验收结论。
func printDrillC(result drillCMetrics) {
	fmt.Println("  ┌─ 演练 C 实测指标 ─────────────────────────────────────────────")
	fmt.Printf("  │ 批量任务数 / 每条 attempts / 全部 DEAD : %d / %d / %d\n",
		result.TaskCount, result.RetryAttempts, result.DeadCount)
	fmt.Printf("  │ 退避死信总耗时                         : %s\n", result.DeadDuration.Round(time.Millisecond))
	fmt.Printf("  │ River scheduler.alert 同事务入队      : %d 条\n", result.RiverAlerts)
	fmt.Printf("  │ 批量重放新建 PENDING                   : %d 条, 收敛终态 SUCCEEDED=%d 条, 重放耗时=%s\n",
		result.ReplayedCount, result.ReplayedFinal, result.ReplayDuration.Round(time.Millisecond))
	fmt.Printf("  │ 原 DEAD 现场不可变                     : 被修改=%d 条\n", result.OriginalMutated)
	fmt.Printf("  │ TraceID 贯通（job_runs ↔ river_job）  : %d / %d\n", result.TraceMatched, result.TaskCount)
	printMetricsExcerpt("演练 C", result.MetricsExcerpt)
	fmt.Println("  └──────────────────────────────────────────────────────────────")
}

// printMetricsExcerpt 输出 /metrics 真实摘录（缩进截断，便于终端阅读）。
func printMetricsExcerpt(title, excerpt string) {
	if strings.TrimSpace(excerpt) == "" {
		return
	}
	fmt.Printf("  │ %s /metrics 真实摘录：\n", title)
	lines := strings.Split(excerpt, "\n")
	maxLines := reportedLogEntries
	if len(lines) < maxLines {
		maxLines = len(lines)
	}
	for i := 0; i < maxLines; i++ {
		fmt.Printf("  │   %s\n", lines[i])
	}
	if len(lines) > maxLines {
		fmt.Printf("  │   ...（其余 %d 行见日志文件）\n", len(lines)-maxLines)
	}
}

// printSummary 输出全部演练的最终汇总与验收结论。
func printSummary(projectID string, opts drillOptions, a *drillAMetrics, b *drillBMetrics, c *drillCMetrics) {
	fmt.Println()
	fmt.Printf("=== 演练汇总（project_id=%s，范围=%s）===\n", projectID, opts.Scope)
	if a != nil {
		fmt.Printf("  [A] count=%d QPS=%.2f P50=%s P95=%s P99=%s 重复下发=%d 零双发=%v /metrics=%v TraceID=%d/%d\n",
			a.TaskCount, a.QPS,
			a.P50.Round(time.Microsecond), a.P95.Round(time.Microsecond), a.P99.Round(time.Microsecond),
			a.DuplicateCount, a.DuplicateCount == 0, a.DispatchMetricOK && a.DurationMetricOK, a.TraceMatched, a.TaskCount)
	}
	if b != nil {
		fmt.Printf("  [B] B1=%s(心跳%d) B2=%s(River告警%d,晚到=%s,/metrics=%v) B3 回收=%s 旧回调=%s 终态=%s\n",
			b.B1Status, b.B1Heartbeats, b.B2Status, b.B2RiverAlerts, b.B2LateCallback, b.B2MetricsHit,
			b.B3ReclaimElapsed.Round(time.Millisecond), b.B3StaleCallback, b.B3FinalStatus)
	}
	if c != nil {
		fmt.Printf("  [C] DEAD=%d River告警=%d 重放=%d 终态=%d 原现场被改=%d TraceID=%d/%d\n",
			c.DeadCount, c.RiverAlerts, c.ReplayedCount, c.ReplayedFinal, c.OriginalMutated, c.TraceMatched, c.TaskCount)
	}
	fmt.Println("=== 结论：全部演练断言通过 ===")
}
