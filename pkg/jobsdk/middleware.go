package jobsdk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lize-y/x1ayu_job/pkg/contract"
)

// 错误响应消息常量，避免把验签细节、密钥或签名原文泄露给调用方。
const (
	defaultMaxBodyBytes = 1 << 20
	msgUnauthorized     = "签名校验失败或时间戳超出允许窗口"
	msgReplay           = "重复请求或 Nonce 已使用"
	msgInvalidBody      = "请求体不是合法的触发契约 JSON"
	msgBodyTooLarge     = "请求体超过大小限制"
)

// VerifyConfig 表示入站验签中间件的配置。
type VerifyConfig struct {
	// ProjectID 非空时要求请求 X-Project-ID 必须与之匹配。
	ProjectID string
	// ActiveKeyID 与 ActiveSecret 为当前密钥，可直接配置而无需显式传入 Lookup。
	ActiveKeyID  string
	ActiveSecret string
	// SecondaryKeyID 与 SecondarySecret 为双 Key 轮换保留的旧密钥。
	SecondaryKeyID  string
	SecondarySecret string
	// Lookup 可覆盖默认的双 Key 查找器，用于多项目或数据库查 Key 场景。
	Lookup contract.KeyLookup
	// NonceStore 为可选 Nonce 防重放检查器，为 nil 时跳过 Nonce 去重。
	NonceStore NonceStore
	// NonceTTL 为 Nonce 记录保留时长，零值使用 contract.DefaultNonceTTL。
	NonceTTL time.Duration
	// MaxTimestampSkew 为时间戳允许偏移窗口，零值使用 contract.DefaultTimestampSkew。
	MaxTimestampSkew time.Duration
	// MaxBodyBytes 为请求体最大字节数，零值默认 1 MiB。
	MaxBodyBytes int64
	// Now 为时间基准函数，零值使用 time.Now，便于测试注入。
	Now func() time.Time
}

// TriggerContext 表示验签并解析后注入请求 context 的触发元信息。
type TriggerContext struct {
	// Request 为已解析的触发请求体。
	Request contract.TriggerRequest
	// RawBody 为原始请求体字节流，供需要二次解析的处理器使用。
	RawBody []byte
	// CallbackURL 为调度中心异步回调入口。
	CallbackURL string
	// CallbackToken 为回调鉴权令牌明文，严禁写入日志。
	CallbackToken string
	// TraceID 为全链路追踪 ID。
	TraceID string
	// Replay 表示本次请求是否为死信重放。
	Replay bool
	// KeyID 为本次验签命中的密钥版本号。
	KeyID string
}

type triggerContextKey struct{}

// TriggerFromContext 从 context 中取出触发元信息，不存在时返回 false。
func TriggerFromContext(ctx context.Context) (TriggerContext, bool) {
	if ctx == nil {
		return TriggerContext{}, false
	}
	info, ok := ctx.Value(triggerContextKey{}).(TriggerContext)
	return info, ok
}

// WithTriggerContext 将已解析的触发元信息写入 context，便于异步任务在主请求结束后继续透传 TraceID。
// 典型场景：处理器在 202 响应后启动后台协程执行长任务，需携带原触发上下文与 TraceID。
func WithTriggerContext(ctx context.Context, info TriggerContext) context.Context {
	return context.WithValue(ctx, triggerContextKey{}, info)
}

// VerifyMiddleware 返回入站请求验签中间件。
//
// 中间件自动读取并恢复原始请求体、校验 HMAC-SHA256 双 Key 签名与时间戳窗口、执行可选 Nonce
// 防重放检查，并将解析后的 TriggerContext 注入 context 后交给下游处理器。
func VerifyMiddleware(cfg VerifyConfig) func(http.Handler) http.Handler {
	lookup := cfg.Lookup
	if lookup == nil {
		lookup = contract.KeyPair{
			ActiveKeyID:     cfg.ActiveKeyID,
			ActiveSecret:    cfg.ActiveSecret,
			SecondaryKeyID:  cfg.SecondaryKeyID,
			SecondarySecret: cfg.SecondarySecret,
		}
	}
	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = defaultMaxBodyBytes
	}
	nonceTTL := cfg.NonceTTL
	if nonceTTL <= 0 {
		nonceTTL = contract.DefaultNonceTTL
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rawBody, err := readLimitedBody(r.Body, maxBody)
			if err != nil {
				writeErrorCode(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, msgBodyTooLarge)
				return
			}
			if r.Body != nil {
				closeErr := r.Body.Close()
				if closeErr != nil {
					writeErrorCode(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, msgInvalidBody)
					return
				}
			}

			projectID := strings.TrimSpace(r.Header.Get(contract.HeaderProjectID))
			keyID := strings.TrimSpace(r.Header.Get(contract.HeaderKeyID))
			timestamp := strings.TrimSpace(r.Header.Get(contract.HeaderTimestamp))
			nonce := strings.TrimSpace(r.Header.Get(contract.HeaderNonce))
			signature := strings.TrimSpace(r.Header.Get(contract.HeaderSignature))
			runID := strings.TrimSpace(r.Header.Get(contract.HeaderRunID))
			attemptRaw := strings.TrimSpace(r.Header.Get(contract.HeaderAttempt))
			idempotencyKey := strings.TrimSpace(r.Header.Get(contract.HeaderIdempotencyKey))

			verifyErr := contract.Verify(contract.VerifyInput{
				Method:    r.Method,
				Path:      requestPathWithQuery(r),
				ProjectID: projectID,
				KeyID:     keyID,
				Timestamp: timestamp,
				Nonce:     nonce,
				RunID:     runID,
				Attempt:   attemptRaw,
				Signature: signature,
				Body:      rawBody,
				Now:       nowFn(),
				MaxSkew:   cfg.MaxTimestampSkew,
				Lookup:    lookup,
			})
			if verifyErr != nil {
				writeErrorCode(w, http.StatusUnauthorized, contract.ErrorCodeUnauthorized, msgUnauthorized)
				return
			}
			if cfg.ProjectID != "" && projectID != cfg.ProjectID {
				writeErrorCode(w, http.StatusForbidden, contract.ErrorCodeForbidden, "项目标识与执行方配置不匹配")
				return
			}

			if cfg.NonceStore != nil {
				fresh, nonceErr := cfg.NonceStore.CheckAndStore(r.Context(), projectID, nonce, nonceTTL)
				if nonceErr != nil {
					if errors.Is(nonceErr, context.Canceled) || errors.Is(nonceErr, context.DeadlineExceeded) {
						// 客户端取消或超时时不输出响应体，避免向已断开连接写入。
						return
					}
					writeErrorCode(w, http.StatusInternalServerError, contract.ErrorCodeInternalError, "Nonce 防重放校验失败")
					return
				}
				if !fresh {
					writeErrorCode(w, http.StatusUnauthorized, contract.ErrorCodeUnauthorized, msgReplay)
					return
				}
			}

			attemptHeader, parseAttemptErr := strconv.Atoi(attemptRaw)
			if parseAttemptErr != nil || attemptHeader <= 0 {
				writeErrorCode(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, msgInvalidBody)
				return
			}

			var triggerReq contract.TriggerRequest
			if unmarshalErr := json.Unmarshal(rawBody, &triggerReq); unmarshalErr != nil {
				writeErrorCode(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, msgInvalidBody)
				return
			}
			if triggerReq.RunID == "" || triggerReq.ProjectID == "" || triggerReq.JobKey == "" ||
				triggerReq.IdempotencyKey == "" || triggerReq.Attempt <= 0 {
				writeErrorCode(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, msgInvalidBody)
				return
			}
			if triggerReq.RunID != runID || triggerReq.ProjectID != projectID ||
				triggerReq.Attempt != attemptHeader || triggerReq.IdempotencyKey != idempotencyKey {
				writeErrorCode(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, "请求体字段与签名请求头不一致")
				return
			}

			replay, replayErr := parseReplayHeader(r.Header.Get(contract.HeaderReplay), triggerReq.Replay)
			if replayErr != nil {
				writeErrorCode(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, "X-Replay 请求头取值非法")
				return
			}
			if triggerReq.Replay != replay {
				writeErrorCode(w, http.StatusBadRequest, contract.ErrorCodeInvalidArgument, "请求体 replay 与 X-Replay 请求头不一致")
				return
			}

			info := TriggerContext{
				Request:       triggerReq,
				RawBody:       rawBody,
				CallbackURL:   strings.TrimSpace(r.Header.Get(contract.HeaderCallbackURL)),
				CallbackToken: strings.TrimSpace(r.Header.Get(contract.HeaderCallbackToken)),
				TraceID:       strings.TrimSpace(r.Header.Get(contract.HeaderTraceID)),
				Replay:        replay,
				KeyID:         keyID,
			}
			r.Body = io.NopCloser(bytes.NewReader(rawBody))
			ctx := context.WithValue(r.Context(), triggerContextKey{}, info)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func requestPathWithQuery(r *http.Request) string {
	if r.URL == nil {
		return ""
	}
	if uri := r.URL.RequestURI(); uri != "" {
		return uri
	}
	return r.URL.Path
}

func parseReplayHeader(raw string, bodyReplay bool) (bool, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return bodyReplay, nil
	}
	replay, err := strconv.ParseBool(raw)
	if err != nil {
		return false, err
	}
	return replay, nil
}

func readLimitedBody(body io.Reader, maxBytes int64) ([]byte, error) {
	if body == nil {
		return nil, nil
	}
	limited := io.LimitReader(body, maxBytes+1)
	rawBody, err := io.ReadAll(limited)
	if err != nil {
		return nil, err
	}
	if int64(len(rawBody)) > maxBytes {
		return nil, errors.New("jobsdk: 请求体超过大小限制")
	}
	return rawBody, nil
}
