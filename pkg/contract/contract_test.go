package contract

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestClassifyHTTPStatus(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		code int
		want HTTPStatusClass
	}{
		{name: "200 同步成功", code: 200, want: StatusSyncSuccess},
		{name: "202 异步受理", code: 202, want: StatusAsyncAccepted},
		{name: "429 限流可重试", code: 429, want: StatusRateLimited},
		{name: "400 契约错误", code: 400, want: StatusClientError},
		{name: "401 鉴权错误", code: 401, want: StatusClientError},
		{name: "403 权限错误", code: 403, want: StatusClientError},
		{name: "404 资源不存在", code: 404, want: StatusClientError},
		{name: "409 幂等冲突", code: 409, want: StatusClientError},
		{name: "422 参数错误", code: 422, want: StatusClientError},
		{name: "499 其他 4xx", code: 499, want: StatusClientError},
		{name: "500 服务端异常", code: 500, want: StatusServerError},
		{name: "502 网关异常", code: 502, want: StatusServerError},
		{name: "503 服务不可用", code: 503, want: StatusServerError},
		{name: "504 网关超时", code: 504, want: StatusServerError},
		{name: "599 其他 5xx", code: 599, want: StatusServerError},
		{name: "201 非契约 2xx", code: 201, want: StatusUnexpected},
		{name: "204 非契约 2xx", code: 204, want: StatusUnexpected},
		{name: "301 重定向", code: 301, want: StatusUnexpected},
		{name: "100 信息响应", code: 100, want: StatusUnexpected},
		{name: "0 非法状态码", code: 0, want: StatusUnexpected},
		{name: "600 越界状态码", code: 600, want: StatusUnexpected},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := ClassifyHTTPStatus(tt.code); got != tt.want {
				t.Fatalf("ClassifyHTTPStatus(%d) = %q, want %q", tt.code, got, tt.want)
			}
		})
	}
}

func TestCanonicalString(t *testing.T) {
	t.Parallel()
	emptyHash := sha256.Sum256(nil)
	abcHash := sha256.Sum256([]byte("abc"))
	tests := []struct {
		name string
		in   SignInput
		want string
	}{
		{
			name: "包含查询串与 abc 请求体",
			in: SignInput{
				Method:    "post",
				Path:      "/internal/jobs/execute?mode=fast",
				ProjectID: "order-center",
				KeyID:     "k_202612_v1",
				Timestamp: "1700000000",
				Nonce:     "nonce123",
				RunID:     "run-001",
				Attempt:   "2",
				Body:      []byte("abc"),
			},
			want: "POST\n/internal/jobs/execute?mode=fast\norder-center\nk_202612_v1\n1700000000\nnonce123\nrun-001\n2\n" +
				hex.EncodeToString(abcHash[:]),
		},
		{
			name: "空请求体使用空串摘要",
			in: SignInput{
				Method:    "PUT",
				Path:      "/jobs/ok",
				ProjectID: "p1",
				KeyID:     "k1",
				Timestamp: "1",
				Nonce:     "n1",
				RunID:     "r1",
				Attempt:   "1",
			},
			want: "PUT\n/jobs/ok\np1\nk1\n1\nn1\nr1\n1\n" + hex.EncodeToString(emptyHash[:]),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := CanonicalString(tt.in)
			if got != tt.want {
				t.Fatalf("CanonicalString() = %q, want %q", got, tt.want)
			}
			if strings.HasSuffix(got, "\n") {
				t.Fatalf("CanonicalString() 末尾不应包含额外换行")
			}
			if lines := strings.Split(got, "\n"); len(lines) != 9 {
				t.Fatalf("CanonicalString() 行数 = %d, want 9", len(lines))
			}
		})
	}
}

func TestSignKnownVector(t *testing.T) {
	t.Parallel()
	in := SignInput{
		Method:    "POST",
		Path:      "/internal/jobs/execute?mode=fast",
		ProjectID: "order-center",
		KeyID:     "k_202612_v1",
		Timestamp: "1700000000",
		Nonce:     "nonce123",
		RunID:     "run-001",
		Attempt:   "2",
		Body:      []byte("abc"),
	}
	want := "v1=8de31b31ecd7662c90a7e047c5d83d8b0e882c646619afc5465f2b8da93dfc1f"
	if got := Sign("test-secret", in); got != want {
		t.Fatalf("Sign() = %q, want %q", got, want)
	}
	if !VerifySignature("test-secret", want, in) {
		t.Fatalf("VerifySignature() 对正确签名应返回 true")
	}
	if VerifySignature("other-secret", want, in) {
		t.Fatalf("VerifySignature() 对错误密钥应返回 false")
	}
}

func TestKeyPairLookupSecret(t *testing.T) {
	t.Parallel()
	pair := KeyPair{
		ActiveKeyID:     "k_active",
		ActiveSecret:    "secret-active",
		SecondaryKeyID:  "k_secondary",
		SecondarySecret: "secret-secondary",
	}
	tests := []struct {
		name      string
		keyID     string
		want      string
		wantFound bool
	}{
		{name: "命中 active", keyID: "k_active", want: "secret-active", wantFound: true},
		{name: "命中 secondary", keyID: "k_secondary", want: "secret-secondary", wantFound: true},
		{name: "未知 key", keyID: "k_unknown", want: "", wantFound: false},
		{name: "空 key", keyID: "", want: "", wantFound: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, ok := pair.LookupSecret("any-project", tt.keyID)
			if got != tt.want || ok != tt.wantFound {
				t.Fatalf("LookupSecret() = (%q, %v), want (%q, %v)", got, ok, tt.want, tt.wantFound)
			}
		})
	}

	emptyPair := KeyPair{}
	if _, ok := emptyPair.LookupSecret("p", "k_active"); ok {
		t.Fatalf("空 KeyPair 不应命中任何密钥")
	}
}

func TestVerify(t *testing.T) {
	t.Parallel()
	const (
		projectID = "order-center"
		keyID     = "k_active"
		secret    = "secret-active"
		ts        = "1700000000"
	)
	now := time.Unix(1700000000, 0)
	body := []byte(`{"run_id":"run-1"}`)
	baseInput := SignInput{
		Method:    "POST",
		Path:      "/api/v1/jobs/execute?x=1",
		ProjectID: projectID,
		KeyID:     keyID,
		Timestamp: ts,
		Nonce:     "abcdef0123456789",
		RunID:     "run-1",
		Attempt:   "1",
		Body:      body,
	}
	validSig := Sign(secret, baseInput)
	pair := KeyPair{
		ActiveKeyID:     keyID,
		ActiveSecret:    secret,
		SecondaryKeyID:  "k_old",
		SecondarySecret: "secret-old",
	}

	oldInput := baseInput
	oldInput.KeyID = "k_old"
	oldSig := Sign("secret-old", oldInput)

	tests := []struct {
		name    string
		input   VerifyInput
		wantErr error
	}{
		{
			name: "active 密钥验签成功",
			input: VerifyInput{
				Method: baseInput.Method, Path: baseInput.Path, ProjectID: projectID, KeyID: keyID,
				Timestamp: ts, Nonce: baseInput.Nonce, RunID: "run-1", Attempt: "1",
				Signature: validSig, Body: body, Now: now, Lookup: pair,
			},
		},
		{
			name: "secondary 旧密钥轮换验签成功",
			input: VerifyInput{
				Method: baseInput.Method, Path: baseInput.Path, ProjectID: projectID, KeyID: "k_old",
				Timestamp: ts, Nonce: baseInput.Nonce, RunID: "run-1", Attempt: "1",
				Signature: oldSig, Body: body, Now: now, Lookup: pair,
			},
		},
		{
			name: "时间窗正向恰好 300s 通过",
			input: VerifyInput{
				Method: baseInput.Method, Path: baseInput.Path, ProjectID: projectID, KeyID: keyID,
				Timestamp: ts, Nonce: baseInput.Nonce, RunID: "run-1", Attempt: "1",
				Signature: validSig, Body: body, Now: now.Add(300 * time.Second), Lookup: pair,
			},
		},
		{
			name: "时间窗负向恰好 300s 通过",
			input: VerifyInput{
				Method: baseInput.Method, Path: baseInput.Path, ProjectID: projectID, KeyID: keyID,
				Timestamp: ts, Nonce: baseInput.Nonce, RunID: "run-1", Attempt: "1",
				Signature: validSig, Body: body, Now: now.Add(-300 * time.Second), Lookup: pair,
			},
		},
		{
			name: "时间戳超前 301s 拒绝",
			input: VerifyInput{
				Method: baseInput.Method, Path: baseInput.Path, ProjectID: projectID, KeyID: keyID,
				Timestamp: ts, Nonce: baseInput.Nonce, RunID: "run-1", Attempt: "1",
				Signature: validSig, Body: body, Now: now.Add(301 * time.Second), Lookup: pair,
			},
			wantErr: ErrTimestampOutOfWindow,
		},
		{
			name: "时间戳滞后 301s 拒绝",
			input: VerifyInput{
				Method: baseInput.Method, Path: baseInput.Path, ProjectID: projectID, KeyID: keyID,
				Timestamp: ts, Nonce: baseInput.Nonce, RunID: "run-1", Attempt: "1",
				Signature: validSig, Body: body, Now: now.Add(-301 * time.Second), Lookup: pair,
			},
			wantErr: ErrTimestampOutOfWindow,
		},
		{
			name: "未知 key 拒绝",
			input: VerifyInput{
				Method: baseInput.Method, Path: baseInput.Path, ProjectID: projectID, KeyID: "k_unknown",
				Timestamp: ts, Nonce: baseInput.Nonce, RunID: "run-1", Attempt: "1",
				Signature: validSig, Body: body, Now: now, Lookup: pair,
			},
			wantErr: ErrUnknownKey,
		},
		{
			name: "请求体被篡改签名失败",
			input: VerifyInput{
				Method: baseInput.Method, Path: baseInput.Path, ProjectID: projectID, KeyID: keyID,
				Timestamp: ts, Nonce: baseInput.Nonce, RunID: "run-1", Attempt: "1",
				Signature: validSig, Body: []byte(`{"run_id":"tampered"}`), Now: now, Lookup: pair,
			},
			wantErr: ErrInvalidSignature,
		},
		{
			name: "路径被篡改签名失败",
			input: VerifyInput{
				Method: baseInput.Method, Path: "/api/v1/jobs/execute?x=2", ProjectID: projectID, KeyID: keyID,
				Timestamp: ts, Nonce: baseInput.Nonce, RunID: "run-1", Attempt: "1",
				Signature: validSig, Body: body, Now: now, Lookup: pair,
			},
			wantErr: ErrInvalidSignature,
		},
		{
			name: "时间戳格式非法",
			input: VerifyInput{
				Method: baseInput.Method, Path: baseInput.Path, ProjectID: projectID, KeyID: keyID,
				Timestamp: "1700000000.5", Nonce: baseInput.Nonce, RunID: "run-1", Attempt: "1",
				Signature: validSig, Body: body, Now: now, Lookup: pair,
			},
			wantErr: ErrInvalidTimestamp,
		},
		{
			name: "缺少签名字段",
			input: VerifyInput{
				Method: baseInput.Method, Path: baseInput.Path, ProjectID: projectID, KeyID: keyID,
				Timestamp: ts, Nonce: baseInput.Nonce, RunID: "run-1", Attempt: "1",
				Signature: "", Body: body, Now: now, Lookup: pair,
			},
			wantErr: ErrMissingField,
		},
		{
			name: "Lookup 为空",
			input: VerifyInput{
				Method: baseInput.Method, Path: baseInput.Path, ProjectID: projectID, KeyID: keyID,
				Timestamp: ts, Nonce: baseInput.Nonce, RunID: "run-1", Attempt: "1",
				Signature: validSig, Body: body, Now: now, Lookup: nil,
			},
			wantErr: ErrUnknownKey,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := Verify(tt.input)
			if tt.wantErr == nil {
				if err != nil {
					t.Fatalf("Verify() 返回错误: %v", err)
				}
				return
			}
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Verify() error = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestKeyLookupFunc(t *testing.T) {
	t.Parallel()
	var nilLookup KeyLookupFunc
	if _, ok := nilLookup.LookupSecret("p", "k"); ok {
		t.Fatalf("nil KeyLookupFunc 不应命中")
	}
	lookup := KeyLookupFunc(func(projectID, keyID string) (string, bool) {
		if projectID == "p" && keyID == "k" {
			return "s", true
		}
		return "", false
	})
	secret, ok := lookup.LookupSecret("p", "k")
	if !ok || secret != "s" {
		t.Fatalf("LookupSecret() = (%q, %v), want (s, true)", secret, ok)
	}
	if _, ok := lookup.LookupSecret("p", "other"); ok {
		t.Fatalf("未命中时应返回 false")
	}
}

func TestHeartbeatDTOJSONContract(t *testing.T) {
	t.Parallel()

	req := HeartbeatRequest{
		RunID:           "run-0001",
		ProjectID:       "order-center",
		JobKey:          "close-order",
		Attempt:         2,
		ExtendSeconds:   120,
		ProgressMessage: "processed 50%",
	}
	reqBody, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("序列化 HeartbeatRequest 失败: %v", err)
	}
	var decodedReq map[string]any
	if unmarshalErr := json.Unmarshal(reqBody, &decodedReq); unmarshalErr != nil {
		t.Fatalf("反序列化 HeartbeatRequest 失败: %v", unmarshalErr)
	}
	for _, field := range []string{"run_id", "project_id", "job_key", "attempt", "extend_seconds", "progress_message"} {
		if _, ok := decodedReq[field]; !ok {
			t.Fatalf("HeartbeatRequest JSON 缺少字段 %q: %s", field, string(reqBody))
		}
	}

	leaseUntil := time.Date(2026, 12, 26, 6, 35, 0, 0, time.UTC)
	resp := HeartbeatResponse{
		Code:       ResponseCodeOK,
		Message:    "heartbeat processed",
		LeaseUntil: leaseUntil,
		Result:     "extended",
		RunStatus:  "ACCEPTED",
		Attempt:    2,
	}
	respBody, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("序列化 HeartbeatResponse 失败: %v", err)
	}
	var decodedResp struct {
		Code       string    `json:"code"`
		Message    string    `json:"message"`
		LeaseUntil time.Time `json:"lease_until"`
		Result     string    `json:"result"`
		RunStatus  string    `json:"run_status"`
	}
	if unmarshalErr := json.Unmarshal(respBody, &decodedResp); unmarshalErr != nil {
		t.Fatalf("反序列化 HeartbeatResponse 失败: %v", unmarshalErr)
	}
	if decodedResp.Code != ResponseCodeOK || decodedResp.Message != "heartbeat processed" ||
		!decodedResp.LeaseUntil.Equal(leaseUntil) || decodedResp.Result != "extended" || decodedResp.RunStatus != "ACCEPTED" {
		t.Fatalf("HeartbeatResponse JSON 往返异常: %+v", decodedResp)
	}
}
