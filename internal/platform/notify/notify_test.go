package notify

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

func independentSign(timestamp, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	if _, err := mac.Write([]byte(timestamp + "\n" + secret)); err != nil {
		return ""
	}
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

func TestDingTalkSign(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		timestamp string
		secret    string
	}{
		{name: "固定时间戳与密钥", timestamp: "1700000000000", secret: "SEC_test_secret"},
		{name: "空密钥仍按公式计算", timestamp: "1", secret: ""},
		{name: "含换行密钥", timestamp: "1700000000000", secret: "SEC_line1\nSEC_line2"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := dingTalkSign(tc.timestamp, tc.secret)
			want := independentSign(tc.timestamp, tc.secret)
			if got != want {
				t.Fatalf("dingTalkSign(%q, %q) = %q，期望 %q", tc.timestamp, tc.secret, got, want)
			}
			if got == "" {
				t.Fatal("签名结果不能为空")
			}
		})
	}
}

func TestDingTalkSignKnownVector(t *testing.T) {
	t.Parallel()

	// 使用 openssl 独立计算得到的固定向量，防止签名算法实现偏差。
	got := dingTalkSign("1700000000000", "SEC_test_secret")
	if got != "Y2r6fEfRGij3p64GVF+/CNlZCaiH3LPZwPU9dtabvjU=" {
		t.Fatalf("已知向量签名不匹配: %q", got)
	}
}

func TestSignedURLIncludesSignatureQuery(t *testing.T) {
	t.Parallel()

	notifier, err := NewDingTalkNotifier(
		"https://oapi.dingtalk.com/robot/send?access_token=token-abc",
		"SEC_test_secret",
		time.Second,
	)
	if err != nil {
		t.Fatalf("创建钉钉发送器失败: %v", err)
	}
	now := time.UnixMilli(1700000000123).UTC()
	signed, err := notifier.signedURL(now)
	if err != nil {
		t.Fatalf("生成签名 URL 失败: %v", err)
	}
	parsed, err := url.Parse(signed)
	if err != nil {
		t.Fatalf("签名 URL 解析失败: %v", err)
	}
	query := parsed.Query()
	if query.Get("access_token") != "token-abc" {
		t.Fatalf("原有 access_token 丢失: %q", query.Get("access_token"))
	}
	if query.Get("timestamp") != "1700000000123" {
		t.Fatalf("timestamp = %q", query.Get("timestamp"))
	}
	if got, want := query.Get("sign"), dingTalkSign("1700000000123", "SEC_test_secret"); got != want {
		t.Fatalf("sign = %q，期望 %q", got, want)
	}
}

func TestNewDingTalkNotifierValidation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		webhookURL string
		wantErr    bool
	}{
		{name: "正常 https", webhookURL: "https://oapi.dingtalk.com/robot/send?access_token=x", wantErr: false},
		{name: "正常 http", webhookURL: "http://127.0.0.1:8080/robot/send", wantErr: false},
		{name: "空地址", webhookURL: "  ", wantErr: true},
		{name: "非法协议", webhookURL: "ftp://example.com/robot", wantErr: true},
		{name: "缺少主机", webhookURL: "https:///robot/send", wantErr: true},
		{name: "解析失败", webhookURL: "://bad", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			notifier, err := NewDingTalkNotifier(tc.webhookURL, "SEC_should-not-leak", 0)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("期望校验失败，实际 notifier=%+v", notifier)
				}
				if strings.Contains(err.Error(), "should-not-leak") {
					t.Fatalf("错误信息泄露密钥: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("期望成功，实际错误: %v", err)
			}
			if notifier.timeout != DefaultDingTalkTimeout {
				t.Fatalf("默认超时 = %v，期望 %v", notifier.timeout, DefaultDingTalkTimeout)
			}
		})
	}
}

func TestNewNotifierDegradesToNoop(t *testing.T) {
	t.Parallel()

	notifier, err := NewNotifier("  ", "", time.Second)
	if err != nil {
		t.Fatalf("空 Webhook 不应返回错误: %v", err)
	}
	if _, ok := notifier.(*NoopNotifier); !ok {
		t.Fatalf("未配置 Webhook 应降级为 NoopNotifier，实际 %T", notifier)
	}
	if sendErr := notifier.Send(context.Background(), Alert{Title: "测试"}); sendErr != nil {
		t.Fatalf("NoopNotifier.Send 应返回 nil: %v", sendErr)
	}

	configured, err := NewNotifier("https://oapi.dingtalk.com/robot/send?access_token=x", "SEC_x", time.Second)
	if err != nil {
		t.Fatalf("配置 Webhook 应创建钉钉发送器: %v", err)
	}
	if _, ok := configured.(*DingTalkNotifier); !ok {
		t.Fatalf("配置 Webhook 应返回 DingTalkNotifier，实际 %T", configured)
	}
}

func TestNoopNotifier(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := NewNoopNotifier().Send(ctx, Alert{Summary: "已取消上下文仍应安全降级"}); err != nil {
		t.Fatalf("NoopNotifier.Send 返回错误: %v", err)
	}
	var zero NoopNotifier
	if err := zero.Send(context.Background(), Alert{}); err != nil {
		t.Fatalf("零值 NoopNotifier 应可用: %v", err)
	}
}

func TestDingTalkSendSuccessAndSanitize(t *testing.T) {
	t.Parallel()

	type capturedRequest struct {
		query url.Values
		body  []byte
	}
	requests := make(chan capturedRequest, 1)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "read failed", http.StatusInternalServerError)
			return
		}
		requests <- capturedRequest{query: r.URL.Query(), body: body}
		w.Header().Set("Content-Type", "application/json")
		if _, writeErr := w.Write([]byte(`{"errcode":0,"errmsg":"ok"}`)); writeErr != nil {
			t.Errorf("写入模拟响应失败: %v", writeErr)
		}
	}))
	defer server.Close()

	notifier, err := NewDingTalkNotifier(server.URL+"/robot/send?access_token=webhook-token-secret", "SEC_test_secret", time.Second)
	if err != nil {
		t.Fatalf("创建发送器失败: %v", err)
	}

	alert := Alert{
		Title:      "任务进入 DEAD\nAuthorization: Bearer title-secret",
		Level:      "critical",
		Env:        "prod",
		ProjectID:  "proj-01",
		JobKey:     "daily-sync",
		RunID:      "run-123",
		Attempt:    3,
		TraceID:    "trace-abc",
		Summary:    "请求失败 password=super-secret token: tok-123 Cookie: sid=abc; token=ok? sign=deadbeef",
		OccurredAt: time.UnixMilli(1700000000000).UTC(),
	}
	if err := notifier.Send(context.Background(), alert); err != nil {
		t.Fatalf("发送告警失败: %v", err)
	}

	var captured capturedRequest
	select {
	case captured = <-requests:
	case <-time.After(2 * time.Second):
		t.Fatal("未收到模拟钉钉请求")
	}

	if captured.query.Get("access_token") != "webhook-token-secret" {
		t.Fatalf("access_token 异常: %q", captured.query.Get("access_token"))
	}
	if captured.query.Get("timestamp") == "" || captured.query.Get("sign") == "" {
		t.Fatalf("缺少 timestamp 或 sign: %v", captured.query)
	}

	var payload struct {
		MsgType  string `json:"msgtype"`
		Markdown struct {
			Title string `json:"title"`
			Text  string `json:"text"`
		} `json:"markdown"`
	}
	if err := json.Unmarshal(captured.body, &payload); err != nil {
		t.Fatalf("请求体不是合法 JSON: %v，原始=%s", err, string(captured.body))
	}
	if payload.MsgType != "markdown" {
		t.Fatalf("msgtype = %q，期望 markdown", payload.MsgType)
	}
	body := string(captured.body)
	for _, rawSecret := range []string{"title-secret", "super-secret", "tok-123", "sid=abc", "deadbeef"} {
		if strings.Contains(body, rawSecret) {
			t.Fatalf("告警内容泄露敏感信息 %q: %s", rawSecret, body)
		}
	}
	for _, wantField := range []string{
		"prod", "critical", "proj-01", "daily-sync", "run-123", "Attempt", "3",
		"trace-abc", "2023-11-14T22:13:20Z", "[REDACTED]", "错误摘要",
	} {
		if !strings.Contains(payload.Markdown.Text, wantField) {
			t.Fatalf("Markdown 告警缺少字段 %q:\n%s", wantField, payload.Markdown.Text)
		}
	}
	if strings.Contains(payload.Markdown.Title, "\n") {
		t.Fatalf("标题中的换行未清理: %q", payload.Markdown.Title)
	}
}

func TestDingTalkSendErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		statusCode int
		body       string
		wantSubstr string
	}{
		{
			name:       "钉钉业务错误码",
			statusCode: http.StatusOK,
			body:       `{"errcode":310000,"errmsg":"sign mismatch token=leak-value"}`,
			wantSubstr: "errcode=310000",
		},
		{
			name:       "HTTP 500",
			statusCode: http.StatusInternalServerError,
			body:       `{"errcode":0,"errmsg":"internal body-secret"}`,
			wantSubstr: "HTTP 状态码 500",
		},
		{
			name:       "响应非 JSON",
			statusCode: http.StatusOK,
			body:       "not-json",
			wantSubstr: "不是合法 JSON",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.statusCode)
				if _, writeErr := w.Write([]byte(tc.body)); writeErr != nil {
					t.Errorf("写入模拟响应失败: %v", writeErr)
				}
			}))
			defer server.Close()

			notifier, err := NewDingTalkNotifier(server.URL+"/robot/send?access_token=webhook-token-secret", "SEC_secret", time.Second)
			if err != nil {
				t.Fatalf("创建发送器失败: %v", err)
			}
			sendErr := notifier.Send(context.Background(), Alert{Title: "告警", Summary: "摘要"})
			if sendErr == nil {
				t.Fatal("期望发送失败")
			}
			if !strings.Contains(sendErr.Error(), tc.wantSubstr) {
				t.Fatalf("错误信息 %q 未包含 %q", sendErr.Error(), tc.wantSubstr)
			}
			for _, secret := range []string{"webhook-token-secret", "SEC_secret", "leak-value", "body-secret"} {
				if strings.Contains(sendErr.Error(), secret) {
					t.Fatalf("错误信息泄露敏感内容 %q: %v", secret, sendErr.Error())
				}
			}
		})
	}
}

func TestDingTalkSendTimeoutAndCancel(t *testing.T) {
	t.Parallel()

	t.Run("超时", func(t *testing.T) {
		t.Parallel()
		var mu sync.Mutex
		requestArrived := false
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			requestArrived = true
			mu.Unlock()
			select {
			case <-r.Context().Done():
			case <-time.After(300 * time.Millisecond):
			}
			w.WriteHeader(http.StatusGatewayTimeout)
		}))
		defer server.Close()

		notifier, err := NewDingTalkNotifier(server.URL+"/robot/send?access_token=webhook-token-secret", "SEC_secret", 30*time.Millisecond)
		if err != nil {
			t.Fatalf("创建发送器失败: %v", err)
		}
		start := time.Now()
		sendErr := notifier.Send(context.Background(), Alert{Title: "超时测试", Summary: "测试"})
		if sendErr == nil {
			t.Fatal("期望超时错误")
		}
		if !errors.Is(sendErr, context.DeadlineExceeded) {
			t.Fatalf("错误应包装 context.DeadlineExceeded，实际 %v", sendErr)
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("超时控制未生效，耗时 %v", elapsed)
		}
		if strings.Contains(sendErr.Error(), "webhook-token-secret") {
			t.Fatalf("超时错误泄露 Webhook Token: %v", sendErr)
		}
		mu.Lock()
		arrived := requestArrived
		mu.Unlock()
		if !arrived {
			t.Fatal("服务端应已收到请求")
		}
	})

	t.Run("上下文已取消", func(t *testing.T) {
		t.Parallel()
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer server.Close()

		notifier, err := NewDingTalkNotifier(server.URL+"/robot/send", "", time.Second)
		if err != nil {
			t.Fatalf("创建发送器失败: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		sendErr := notifier.Send(ctx, Alert{Title: "取消测试"})
		if sendErr == nil {
			t.Fatal("期望取消错误")
		}
		if !errors.Is(sendErr, context.Canceled) {
			t.Fatalf("错误应包装 context.Canceled，实际 %v", sendErr)
		}
	})
}

func TestDingTalkSendNilNotifier(t *testing.T) {
	t.Parallel()

	var notifier *DingTalkNotifier
	if err := notifier.Send(context.Background(), Alert{}); err == nil {
		t.Fatal("nil DingTalkNotifier 应返回错误")
	}
}
