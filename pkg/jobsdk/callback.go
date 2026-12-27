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
	heartbeatPathSuffix    = "/heartbeat"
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
// callbackURL、projectID、callbackToken 与 traceID 通常来自触发请求头与 TriggerContext；
// traceID 留空时自动回退读取 ctx 中注入的 TriggerContext.TraceID，保证异步回调透传原链路 TraceID；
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
	trace := strings.TrimSpace(traceID)
	if trace == "" && ctx != nil {
		if info, ok := TriggerFromContext(ctx); ok {
			trace = strings.TrimSpace(info.TraceID)
		}
	}
	if trace != "" {
		httpReq.Header.Set(contract.HeaderTraceID, trace)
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

// ExtendLease 按 docs/contract.md 向调度中心心跳续租端点发送续租请求。
//
// callbackURL 支持传入触发时的原 X-Callback-URL（自动拼接 /heartbeat）或直接传入心跳 URL；
// callbackToken 为触发请求头下发的 X-Callback-Token，严禁在日志或错误信息中输出。
// 请求头透传触发时的 X-Trace-ID：优先取 req.TraceID（若传入），否则从触发上下文 ctx 中读取 TraceID。
// 请求体中的 RunID 缺省时从 callbackURL 末段路径解析，ProjectID 缺省时使用 projectID 参数。
func (c *CallbackClient) ExtendLease(
	ctx context.Context,
	callbackURL, projectID, callbackToken string,
	req contract.HeartbeatRequest,
) (contract.HeartbeatResponse, error) {
	if strings.TrimSpace(callbackURL) == "" {
		return contract.HeartbeatResponse{}, errors.New("jobsdk: callbackURL 不能为空")
	}
	if strings.TrimSpace(projectID) == "" {
		return contract.HeartbeatResponse{}, errors.New("jobsdk: projectID 不能为空")
	}
	if strings.TrimSpace(callbackToken) == "" {
		return contract.HeartbeatResponse{}, errors.New("jobsdk: callbackToken 不能为空")
	}
	heartbeatURL := resolveHeartbeatURL(callbackURL)
	if req.RunID == "" {
		req.RunID = runIDFromCallbackURL(callbackURL)
	}
	if req.RunID == "" || req.Attempt <= 0 {
		return contract.HeartbeatResponse{}, errors.New("jobsdk: 心跳请求缺少合法的 run_id 或 attempt")
	}
	if req.ProjectID == "" {
		req.ProjectID = strings.TrimSpace(projectID)
	}

	body, err := json.Marshal(req)
	if err != nil {
		return contract.HeartbeatResponse{}, fmt.Errorf("jobsdk: 序列化心跳请求失败: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, heartbeatURL, bytes.NewReader(body))
	if err != nil {
		return contract.HeartbeatResponse{}, fmt.Errorf("jobsdk: 构造心跳请求失败: %w", err)
	}
	httpReq.Header.Set(contract.HeaderContentType, contract.ContentTypeJSON)
	httpReq.Header.Set(contract.HeaderProjectID, projectID)
	httpReq.Header.Set(contract.HeaderCallbackToken, callbackToken)
	if traceID := strings.TrimSpace(req.TraceID); traceID != "" {
		httpReq.Header.Set(contract.HeaderTraceID, traceID)
	} else if ctx != nil {
		if info, ok := TriggerFromContext(ctx); ok && strings.TrimSpace(info.TraceID) != "" {
			httpReq.Header.Set(contract.HeaderTraceID, strings.TrimSpace(info.TraceID))
		}
	}

	resp, err := c.client.Do(httpReq)
	if err != nil {
		return contract.HeartbeatResponse{}, fmt.Errorf("jobsdk: 发送心跳请求失败: %w", err)
	}

	rawBody, readErr := io.ReadAll(io.LimitReader(resp.Body, maxCallbackDrainBytes))
	closeErr := resp.Body.Close()
	if readErr != nil {
		return contract.HeartbeatResponse{}, fmt.Errorf("jobsdk: 读取心跳响应失败: %w", readErr)
	}
	if closeErr != nil {
		return contract.HeartbeatResponse{}, fmt.Errorf("jobsdk: 关闭心跳响应失败: %w", closeErr)
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		var errResp contract.ErrorResponse
		if json.Unmarshal(rawBody, &errResp) == nil && errResp.Code != "" {
			return contract.HeartbeatResponse{}, fmt.Errorf("jobsdk: 心跳接口返回状态码 %d（%s）", resp.StatusCode, errResp.Code)
		}
		return contract.HeartbeatResponse{}, fmt.Errorf("jobsdk: 心跳接口返回状态码 %d", resp.StatusCode)
	}

	var heartbeatResp contract.HeartbeatResponse
	if len(bytes.TrimSpace(rawBody)) > 0 {
		if decodeErr := json.Unmarshal(rawBody, &heartbeatResp); decodeErr != nil {
			return contract.HeartbeatResponse{}, fmt.Errorf("jobsdk: 心跳响应不是合法 JSON: %w", decodeErr)
		}
	}
	if heartbeatResp.Code == "" {
		heartbeatResp.Code = contract.ResponseCodeOK
	}
	return heartbeatResp, nil
}

// resolveHeartbeatURL 将原 callback_url 自动拼接为 /heartbeat 心跳地址，已带后缀时原样返回。
func resolveHeartbeatURL(callbackURL string) string {
	trimmed := strings.TrimSpace(callbackURL)
	if strings.HasSuffix(strings.TrimRight(trimmed, "/"), heartbeatPathSuffix) {
		return trimmed
	}
	return strings.TrimRight(trimmed, "/") + heartbeatPathSuffix
}

// runIDFromCallbackURL 从回调 URL 路径末段解析 run_id，便于调用方仅传入 callbackURL 即可续租。
func runIDFromCallbackURL(callbackURL string) string {
	trimmed := strings.TrimSuffix(strings.TrimRight(strings.TrimSpace(callbackURL), "/"), heartbeatPathSuffix)
	idx := strings.LastIndex(trimmed, "/")
	if idx < 0 || idx == len(trimmed)-1 {
		return ""
	}
	return trimmed[idx+1:]
}
