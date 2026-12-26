package jobsdk

import (
	"context"
	"sync"
	"time"

	"github.com/lize-y/x1ayu_job/pkg/contract"
)

// NonceStore 定义入站请求 Nonce 防重放检查器接口。
type NonceStore interface {
	// CheckAndStore 原子记录 Nonce；首次出现返回 true，TTL 内重复出现返回 false。
	CheckAndStore(ctx context.Context, projectID, nonce string, ttl time.Duration) (bool, error)
}

// MemoryNonceStore 是基于进程内 map 的 Nonce 去重存储，适用于单实例网关或 Mock 演练。
type MemoryNonceStore struct {
	mu      sync.Mutex
	entries map[string]time.Time
	now     func() time.Time
}

// NewMemoryNonceStore 创建进程内 Nonce 去重存储。
func NewMemoryNonceStore() *MemoryNonceStore {
	return &MemoryNonceStore{
		entries: make(map[string]time.Time),
		now:     time.Now,
	}
}

// CheckAndStore 实现 NonceStore 接口，并在每次调用时清理已过期的记录以控制内存占用。
func (s *MemoryNonceStore) CheckAndStore(ctx context.Context, projectID, nonce string, ttl time.Duration) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if ttl <= 0 {
		ttl = contract.DefaultNonceTTL
	}
	now := s.now()
	key := projectID + "\x00" + nonce

	s.mu.Lock()
	defer s.mu.Unlock()

	for existingKey, expiresAt := range s.entries {
		if !expiresAt.After(now) {
			delete(s.entries, existingKey)
		}
	}
	if expiresAt, exists := s.entries[key]; exists && expiresAt.After(now) {
		return false, nil
	}
	s.entries[key] = now.Add(ttl)
	return true, nil
}
