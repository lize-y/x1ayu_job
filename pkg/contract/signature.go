package contract

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"
)

// 签名与验签哨兵错误，错误信息不包含密钥、签名原文或时间戳细节以外的敏感数据。
var (
	// ErrMissingField 表示缺少必要的签名字段。
	ErrMissingField = errors.New("contract: 缺少必要签名字段")
	// ErrInvalidTimestamp 表示时间戳不是合法的 Unix 秒字符串。
	ErrInvalidTimestamp = errors.New("contract: 时间戳格式非法")
	// ErrTimestampOutOfWindow 表示请求时间戳超出允许的时间窗。
	ErrTimestampOutOfWindow = errors.New("contract: 时间戳超出允许时间窗")
	// ErrUnknownKey 表示未找到与 X-Key-ID 匹配的可用密钥。
	ErrUnknownKey = errors.New("contract: 未找到匹配的签名密钥")
	// ErrInvalidSignature 表示 HMAC 签名校验失败。
	ErrInvalidSignature = errors.New("contract: 签名校验失败")
)

// SignInput 表示构造 Canonical String 与计算签名所需的全部输入。
type SignInput struct {
	// Method 为全大写 HTTP 方法，例如 POST。
	Method string
	// Path 为包含查询串的请求路径，不含 scheme 与 host。
	Path string
	// ProjectID 为接入项目标识。
	ProjectID string
	// KeyID 为签名使用的密钥版本号。
	KeyID string
	// Timestamp 为十进制 Unix 秒时间戳字符串。
	Timestamp string
	// Nonce 为单次请求随机串。
	Nonce string
	// RunID 为执行实例 ID。
	RunID string
	// Attempt 为十进制投递尝试序号字符串。
	Attempt string
	// Body 为原始请求体字节流。
	Body []byte
}

// KeyLookup 定义按项目与密钥版本号查找 HMAC Secret 的最小接口。
type KeyLookup interface {
	// LookupSecret 返回匹配的密钥明文；ok 为 false 表示未知密钥或密钥不可用。
	LookupSecret(projectID, keyID string) (secret string, ok bool)
}

// KeyLookupFunc 允许普通函数适配 KeyLookup 接口。
type KeyLookupFunc func(projectID, keyID string) (secret string, ok bool)

// LookupSecret 实现 KeyLookup 接口。
func (f KeyLookupFunc) LookupSecret(projectID, keyID string) (string, bool) {
	if f == nil {
		return "", false
	}
	return f(projectID, keyID)
}

// KeyPair 表示单个接入点的 active 与可选 secondary 双 Key 轮换配置。
type KeyPair struct {
	// ActiveKeyID 为出站签名使用的当前密钥版本号。
	ActiveKeyID string
	// ActiveSecret 为当前密钥明文。
	ActiveSecret string
	// SecondaryKeyID 为轮换过渡期保留的旧密钥版本号。
	SecondaryKeyID string
	// SecondarySecret 为旧密钥明文。
	SecondarySecret string
}

// LookupSecret 按 X-Key-ID 同时匹配 active 与 secondary 密钥，实现平滑轮换验签。
func (p KeyPair) LookupSecret(_, keyID string) (string, bool) {
	if keyID == "" {
		return "", false
	}
	if p.ActiveKeyID != "" && keyID == p.ActiveKeyID && p.ActiveSecret != "" {
		return p.ActiveSecret, true
	}
	if p.SecondaryKeyID != "" && keyID == p.SecondaryKeyID && p.SecondarySecret != "" {
		return p.SecondarySecret, true
	}
	return "", false
}

// VerifyInput 表示一次入站请求验签所需的全部信息。
type VerifyInput struct {
	Method    string
	Path      string
	ProjectID string
	KeyID     string
	Timestamp string
	Nonce     string
	RunID     string
	Attempt   string
	Signature string
	Body      []byte
	// Now 为验签基准时间，零值表示使用 time.Now()，便于单测注入。
	Now time.Time
	// MaxSkew 为允许的时间戳偏移窗口，零值表示使用 DefaultTimestampSkew。
	MaxSkew time.Duration
	// Lookup 为按项目与 Key ID 查找密钥的查找器。
	Lookup KeyLookup
}

// CanonicalString 按契约的 9 行固定顺序与 \n 拼接签名原文，末尾不附加换行。
func CanonicalString(in SignInput) string {
	bodySum := sha256.Sum256(in.Body)
	lines := [9]string{
		strings.ToUpper(in.Method),
		in.Path,
		in.ProjectID,
		in.KeyID,
		in.Timestamp,
		in.Nonce,
		in.RunID,
		in.Attempt,
		hex.EncodeToString(bodySum[:]),
	}
	return strings.Join(lines[:], "\n")
}

// Sign 使用指定 Secret 对输入执行 HMAC-SHA256 签名，返回 v1=<hex> 格式的签名头值。
func Sign(secret string, in SignInput) string {
	mac := hmac.New(sha256.New, []byte(secret))
	if _, err := mac.Write([]byte(CanonicalString(in))); err != nil {
		return ""
	}
	return SignaturePrefix + hex.EncodeToString(mac.Sum(nil))
}

// VerifySignature 使用常量时间比较校验签名头值是否与输入匹配。
func VerifySignature(secret, signature string, in SignInput) bool {
	expected := Sign(secret, in)
	return hmac.Equal([]byte(expected), []byte(signature))
}

// Verify 校验入站请求的时间戳窗口、密钥查找结果与 HMAC-SHA256 签名。
func Verify(in VerifyInput) error {
	if in.Method == "" || in.Path == "" || in.ProjectID == "" || in.KeyID == "" ||
		in.Timestamp == "" || in.Nonce == "" || in.RunID == "" || in.Attempt == "" || in.Signature == "" {
		return ErrMissingField
	}

	ts, err := parseUnixSeconds(in.Timestamp)
	if err != nil {
		return err
	}

	now := in.Now
	if now.IsZero() {
		now = time.Now()
	}
	maxSkew := in.MaxSkew
	if maxSkew <= 0 {
		maxSkew = DefaultTimestampSkew
	}
	delta := now.Sub(time.Unix(ts, 0))
	if delta < 0 {
		delta = -delta
	}
	if delta > maxSkew {
		return ErrTimestampOutOfWindow
	}

	if in.Lookup == nil {
		return ErrUnknownKey
	}
	secret, ok := in.Lookup.LookupSecret(in.ProjectID, in.KeyID)
	if !ok || secret == "" {
		return ErrUnknownKey
	}

	signingInput := SignInput{
		Method:    in.Method,
		Path:      in.Path,
		ProjectID: in.ProjectID,
		KeyID:     in.KeyID,
		Timestamp: in.Timestamp,
		Nonce:     in.Nonce,
		RunID:     in.RunID,
		Attempt:   in.Attempt,
		Body:      in.Body,
	}
	if !VerifySignature(secret, in.Signature, signingInput) {
		return ErrInvalidSignature
	}
	return nil
}

func parseUnixSeconds(raw string) (int64, error) {
	if raw == "" {
		return 0, ErrInvalidTimestamp
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, ErrInvalidTimestamp
		}
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, ErrInvalidTimestamp
	}
	return value, nil
}
