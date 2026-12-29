// Package notify 提供异常告警抽象与钉钉自定义机器人告警实现。
// 告警内容会自动脱敏，避免密钥、令牌、签名或 Cookie 等敏感信息外发。
package notify

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// DefaultDingTalkTimeout 为钉钉告警请求的默认超时时间。
const DefaultDingTalkTimeout = 5 * time.Second

// dingTalkRateLimitErrCode 为钉钉自定义机器人每分钟 20 条限流错误码。
const dingTalkRateLimitErrCode = 130101

// ErrRateLimited 表示钉钉告警触发限流（HTTP 429 或 errcode=130101），
// 调用方应延长退避静默期而非立即重试。
var ErrRateLimited = errors.New("notify: 钉钉告警触发频率限制")

// redactedText 为告警文本脱敏后的统一占位符。
const redactedText = "[REDACTED]"

// 公共告警事件类型常量，供调度领域与告警领域共享，避免两者相互 import。
const (
	// AlertEventDead 表示执行记录进入 DEAD 终态。
	AlertEventDead = "DEAD"
	// AlertEventLeaseExpired 表示租约过期被回收。
	AlertEventLeaseExpired = "LEASE_EXPIRED"
	// AlertEventDBError 表示数据库连接或执行异常（绕过 River 直发全局机器人）。
	AlertEventDBError = "DB_ERROR"
)

// 接入点级告警模式常量，与 migrations/00003_init_alert_settings.sql 的 CHECK 约束一致。
const (
	// AlertModeGlobal 跟随全局钉钉告警配置。
	AlertModeGlobal = "GLOBAL"
	// AlertModeCustom 使用接入点专属钉钉机器人配置。
	AlertModeCustom = "CUSTOM"
	// AlertModeDisabled 关闭该接入点的异步告警。
	AlertModeDisabled = "DISABLED"
)

// defaultDingTalkHTTPClient 为包级共享的钉钉告警 HTTP 客户端，避免每次构造发送器都新建连接池。
var defaultDingTalkHTTPClient = &http.Client{
	// 禁止跟随重定向，避免 Webhook 中的访问令牌被转发到非预期地址。
	CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

// AlertEvent 表示需要在状态流转事务内原子入队的公共告警事件模型。
// 由 internal/domain/scheduler 产出，internal/domain/alert 消费，经 platform/notify 解耦两个领域包。
type AlertEvent struct {
	TraceID      string
	EventType    string
	ProjectID    string
	JobKey       string
	RunID        string
	Attempt      int
	ErrorMessage string
	OccurredAt   time.Time
}

// Alert 表示一条标准化的任务异常告警模型。
// 当 MarkdownBody 非空时，钉钉发送器直接使用该脱敏正文（用于聚合汇总消息）；
// 否则按单条事件默认模板渲染。
type Alert struct {
	Title        string
	Level        string
	Env          string
	ProjectID    string
	JobKey       string
	RunID        string
	Attempt      int
	TraceID      string
	Summary      string
	OccurredAt   time.Time
	MarkdownBody string
}

// SanitizeSummary 对外部错误摘要或文本做敏感信息脱敏与长度截断，供聚合器构建汇总消息复用。
func SanitizeSummary(raw string, maxRunes int) string {
	return sanitizeText(raw, maxRunes)
}

// Notifier 抽象告警发送能力，便于在未配置 Webhook 时降级为无操作实现。
type Notifier interface {
	Send(ctx context.Context, alert Alert) error
}

// NoopNotifier 为安全降级实现：未配置告警 Webhook 时直接返回成功。
type NoopNotifier struct{}

// NewNoopNotifier 创建空操作告警发送器。
func NewNoopNotifier() *NoopNotifier {
	return &NoopNotifier{}
}

// Send 丢弃告警并返回 nil，确保未配置 Webhook 时不影响主业务链路。
func (*NoopNotifier) Send(_ context.Context, _ Alert) error {
	return nil
}

// DingTalkNotifier 通过钉钉自定义机器人 Webhook 发送 Markdown 告警。
type DingTalkNotifier struct {
	webhookURL string
	secret     string
	timeout    time.Duration
	client     *http.Client
	now        func() time.Time
}

// NewDingTalkNotifier 创建钉钉告警发送器。
// timeout 小于等于 0 时使用 5 秒默认超时；错误信息不回显 Webhook 或密钥。
func NewDingTalkNotifier(webhookURL, secret string, timeout time.Duration) (*DingTalkNotifier, error) {
	trimmedURL := strings.TrimSpace(webhookURL)
	if trimmedURL == "" {
		return nil, errors.New("notify: 钉钉 Webhook URL 不能为空")
	}
	parsed, err := url.Parse(trimmedURL)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return nil, errors.New("notify: 钉钉 Webhook URL 非法")
	}
	if timeout <= 0 {
		timeout = DefaultDingTalkTimeout
	}
	return &DingTalkNotifier{
		webhookURL: trimmedURL,
		secret:     strings.TrimSpace(secret),
		timeout:    timeout,
		client:     defaultDingTalkHTTPClient,
		now:        time.Now,
	}, nil
}

// NewNotifier 依据是否配置 Webhook 返回钉钉发送器或空操作发送器。
func NewNotifier(webhookURL, secret string, timeout time.Duration) (Notifier, error) {
	if strings.TrimSpace(webhookURL) == "" {
		return NewNoopNotifier(), nil
	}
	return NewDingTalkNotifier(webhookURL, secret, timeout)
}

// Send 组装 Markdown 告警并通过钉钉 Webhook 发送，受 context 与超时双重控制。
func (n *DingTalkNotifier) Send(ctx context.Context, alert Alert) error {
	if n == nil {
		return errors.New("notify: 钉钉告警发送器未初始化")
	}
	payload, err := buildDingTalkPayload(alert)
	if err != nil {
		return err
	}
	targetURL, err := n.signedURL(n.now().UTC())
	if err != nil {
		return err
	}

	reqCtx, cancel := context.WithTimeout(ctx, n.timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, targetURL, bytes.NewReader(payload))
	if err != nil {
		return errors.New("notify: 构造钉钉告警请求失败")
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")

	resp, err := n.client.Do(req)
	if err != nil {
		if reqCtx.Err() != nil {
			return fmt.Errorf("notify: 钉钉告警请求超时或取消: %w", reqCtx.Err())
		}
		// 不包装底层 url.Error，避免其中携带含 access_token 的完整 Webhook 地址。
		return errors.New("notify: 发送钉钉告警请求失败")
	}

	bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	closeErr := resp.Body.Close()
	if readErr != nil {
		return fmt.Errorf("notify: 读取钉钉告警响应失败: %w", readErr)
	}
	if closeErr != nil {
		return fmt.Errorf("notify: 关闭钉钉告警响应失败: %w", closeErr)
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		return fmt.Errorf("%w: HTTP 429", ErrRateLimited)
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("notify: 钉钉告警返回 HTTP 状态码 %d", resp.StatusCode)
	}

	var result dingTalkResponse
	if err := json.Unmarshal(bodyBytes, &result); err != nil {
		return errors.New("notify: 钉钉告警响应不是合法 JSON")
	}
	if result.ErrCode == dingTalkRateLimitErrCode {
		return fmt.Errorf("%w: errcode=%d errmsg=%s",
			ErrRateLimited, result.ErrCode, sanitizeText(result.ErrMsg, 128))
	}
	if result.ErrCode != 0 {
		return fmt.Errorf("notify: 钉钉告警业务错误 errcode=%d errmsg=%s",
			result.ErrCode, sanitizeText(result.ErrMsg, 128))
	}
	return nil
}

type dingTalkResponse struct {
	ErrCode int    `json:"errcode"`
	ErrMsg  string `json:"errmsg"`
}

type dingTalkPayload struct {
	MsgType  string           `json:"msgtype"`
	Markdown dingTalkMarkdown `json:"markdown"`
}

type dingTalkMarkdown struct {
	Title string `json:"title"`
	Text  string `json:"text"`
}

func buildDingTalkPayload(alert Alert) ([]byte, error) {
	title := sanitizeText(alert.Title, 128)
	if title == "" {
		title = "任务异常告警"
	}
	level := sanitizeText(alert.Level, 32)
	if level == "" {
		level = "error"
	}
	env := sanitizeText(alert.Env, 32)
	occurredAt := alert.OccurredAt.UTC()
	if occurredAt.IsZero() {
		occurredAt = time.Now().UTC()
	}

	var text string
	if strings.TrimSpace(alert.MarkdownBody) != "" {
		text = sanitizeMultiline(alert.MarkdownBody, 4000)
	} else {
		summary := sanitizeText(alert.Summary, 1000)
		if summary == "" {
			summary = "无补充摘要"
		}

		text = strings.Join([]string{
			"### " + title,
			"- **环境**: " + env,
			"- **级别**: " + level,
			"- **项目**: " + sanitizeText(alert.ProjectID, 128),
			"- **任务**: " + sanitizeText(alert.JobKey, 128),
			"- **Run ID**: " + sanitizeText(alert.RunID, 128),
			"- **Attempt**: " + strconv.Itoa(alert.Attempt),
			"- **Trace ID**: " + sanitizeText(alert.TraceID, 128),
			"- **发生时间**: " + occurredAt.Format(time.RFC3339),
			"- **错误摘要**: " + summary,
		}, "\n")
	}

	payload := dingTalkPayload{
		MsgType: "markdown",
		Markdown: dingTalkMarkdown{
			Title: title,
			Text:  text,
		},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("notify: 序列化钉钉告警失败: %w", err)
	}
	return raw, nil
}

func (n *DingTalkNotifier) signedURL(now time.Time) (string, error) {
	parsed, err := url.Parse(n.webhookURL)
	if err != nil {
		return "", errors.New("notify: 钉钉 Webhook URL 非法")
	}
	if n.secret != "" {
		timestamp := strconv.FormatInt(now.UnixMilli(), 10)
		query := parsed.Query()
		query.Set("timestamp", timestamp)
		query.Set("sign", dingTalkSign(timestamp, n.secret))
		parsed.RawQuery = query.Encode()
	}
	return parsed.String(), nil
}

// dingTalkSign 按钉钉官方规则计算 HMAC-SHA256 签名：
// 以 secret 为密钥，对 timestamp + "\n" + secret 签名后再做 Base64。
func dingTalkSign(timestamp, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	if _, err := mac.Write([]byte(timestamp + "\n" + secret)); err != nil {
		return ""
	}
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

var (
	bearerPattern      = regexp.MustCompile(`(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]+`)
	cookiePattern      = regexp.MustCompile(`(?i)\b(cookie)\b(\s*[:=]\s*)[^\r\n]+`)
	sensitiveKVPattern = regexp.MustCompile(
		`(?i)\b(password|passwd|secret|access_token|token|authorization|signature|sign|api[_-]?key)\b(\s*[:=]\s*)("[^"]*"|'[^']*'|[^\s,;&]+)`,
	)
)

func sanitizeText(raw string, maxRunes int) string {
	cleaned := strings.NewReplacer("\r", " ", "\n", " ", "\t", " ").Replace(strings.TrimSpace(raw))
	cleaned = strings.Join(strings.Fields(cleaned), " ")
	if cleaned == "" {
		return ""
	}
	cleaned = bearerPattern.ReplaceAllString(cleaned, "$1 "+redactedText)
	cleaned = cookiePattern.ReplaceAllString(cleaned, "$1$2"+redactedText)
	cleaned = sensitiveKVPattern.ReplaceAllString(cleaned, "$1$2"+redactedText)
	if maxRunes <= 0 {
		return cleaned
	}
	runes := []rune(cleaned)
	if len(runes) <= maxRunes {
		return cleaned
	}
	return string(runes[:maxRunes]) + "..."
}

// sanitizeMultiline 保留多行 Markdown 结构的同时对每行敏感信息脱敏并限制总长度。
func sanitizeMultiline(raw string, maxRunes int) string {
	lines := strings.Split(strings.ReplaceAll(raw, "\r\n", "\n"), "\n")
	for i, line := range lines {
		line = bearerPattern.ReplaceAllString(line, "$1 "+redactedText)
		line = cookiePattern.ReplaceAllString(line, "$1$2"+redactedText)
		line = sensitiveKVPattern.ReplaceAllString(line, "$1$2"+redactedText)
		lines[i] = line
	}
	cleaned := strings.TrimSpace(strings.Join(lines, "\n"))
	if maxRunes <= 0 {
		return cleaned
	}
	runes := []rune(cleaned)
	if len(runes) <= maxRunes {
		return cleaned
	}
	return string(runes[:maxRunes]) + "..."
}
