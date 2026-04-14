// token_cache.go 提供了对 Docker Registry 认证令牌的缓存管理功能，减少向镜像仓库请求令牌的频率。

package api

import (
	"sync"
	"time"
)

// TokenCache Token缓存管理器
type TokenCache struct {
	mu     sync.RWMutex
	tokens map[string]*CachedToken
}

type CachedToken struct {
	Token     string
	ExpiresAt time.Time
	Scope     string
}

func NewTokenCache() *TokenCache {
	return &TokenCache{
		tokens: make(map[string]*CachedToken),
	}
}

func (tc *TokenCache) Get(key string) (string, bool) {
	tc.mu.RLock()
	defer tc.mu.RUnlock()
	cached, exists := tc.tokens[key]
	if !exists { return "", false }
	if time.Now().Add(30*time.Second).After(cached.ExpiresAt) { return "", false }
	return cached.Token, true
}

func (tc *TokenCache) Set(key, token, scope string, expiresIn int) {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	tc.tokens[key] = &CachedToken{
		Token:     token,
		ExpiresAt: time.Now().Add(time.Duration(expiresIn) * time.Second),
		Scope:     scope,
	}
}
