package jobsdk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/lize-y/x1ayu_job/pkg/contract"
)

const (
	defaultCallbackTimeout = 10 * time.Second
	maxCallbackDrainBytes  = 4096
)

// CallbackClient 负责把异步任务执行结果按契约回报给调度中心。
type CallbackClient struct {
	client *http.Client
	now    func() time.Time
}

// NewCallbackClient 创建回调客户端；client 为 nil 时使用默认 10 秒超时的 HTTP 客户端。
func NewCallbackClient(client *http.Client) *CallbackClient {
	if client == nil {
		client = &http.Client{Timeout: defaultCallbackTimeout}
	}
	return &CallbackClient{client: client, now: time.Now}
}

// Report 按 docs/contract.md 向调度中心回调端点发送执行结果。
//
// callbackURL、projectID、callbackToken 与 traceID 通常来自触发请求头与 TriggerContext，
// 严禁在日志或错误信息中输出 callbackToken。
func (c *CallbackClient) Report(
	ctx context.Context,
	callbackURL, projectID, callbackToken, traceID string,
	req contract.CallbackRequest,
) error {
	if strings.TrimSpace(callbackURL) == "" {
		return errors.New("jobsdk: callbackURL 不能为空")
	}
	if strings.TrimSpace(projectID) == "" {
		return errors.New("jobsdk: projectID 不能为空")
	}
	if strings.TrimSpace(callbackToken) == "" {
		return errors.New("jobsdk: callbackToken 不能为空")
	}
	if req.RunID == "" || req.Attempt <= 0 {
		return errors.New("jobsdk: 回调请求缺少合法的 run_id 或 attempt")
	}
	if req.Status != contract.CallbackStatusSucceeded && req.Status != contract.CallbackStatusFailed {
		return errors.New("jobsdk: 回调 status 仅允许 SUCCEEDED 或 FAILED")
	}
	if req.FinishedAt.IsZero() {
		req.FinishedAt = c.now().UTC()
	} else {
		req.FinishedAt = req.FinishedAt.UTC()
	}

	body, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("jobsdk: 序列化回调请求失败: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, callbackURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("jobsdk: 构造回调请求失败: %w", err)
	}
	httpReq.Header.Set(contract.HeaderContentType, contract.ContentTypeJSON)
	httpReq.Header.Set(contract.HeaderProjectID, projectID)
	httpReq.Header.Set(contract.HeaderCallbackToken, callbackToken)
	if traceID != "" {
		httpReq.Header.Set(contract.HeaderTraceID, traceID)
	}

	resp, err := c.client.Do(httpReq)
	if err != nil {
		return fmt.Errorf("jobsdk: 发送回调请求失败: %w", err)
	}
	_, readErr := io.Copy(io.Discard, io.LimitReader(resp.Body, maxCallbackDrainBytes))
	closeErr := resp.Body.Close()
	if readErr != nil {
		return fmt.Errorf("jobsdk: 读取回调响应失败: %w", readErr)
	}
	if closeErr != nil {
		return fmt.Errorf("jobsdk: 关闭回调响应失败: %w", closeErr)
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("jobsdk: 回调接口返回状态码 %d", resp.StatusCode)
	}
	return nil
}
