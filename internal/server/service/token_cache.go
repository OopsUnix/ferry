package service

import (
	"sync"
	"time"
)

// TokenCache Token缓存管理器
type TokenCache struct {
	mu     sync.RWMutex
	tokens map[string]*CachedToken
}

// CachedToken 缓存的Token信息
type CachedToken struct {
	Token     string
	ExpiresAt time.Time
	Scope     string
}

// NewTokenCache 创建新的Token缓存
func NewTokenCache() *TokenCache {
	return &TokenCache{
		tokens: make(map[string]*CachedToken),
	}
}

// Get 获取缓存的Token
func (tc *TokenCache) Get(key string) (string, bool) {
	tc.mu.RLock()
	defer tc.mu.RUnlock()
	
	cached, exists := tc.tokens[key]
	if !exists {
		return "", false
	}
	
	// 检查是否过期（提前30秒过期以避免边界情况）
	if time.Now().Add(30*time.Second).After(cached.ExpiresAt) {
		// 异步清理过期token
		go func() {
			tc.mu.Lock()
			delete(tc.tokens, key)
			tc.mu.Unlock()
		}()
		return "", false
	}
	
	return cached.Token, true
}

// Set 设置Token缓存
func (tc *TokenCache) Set(key, token, scope string, expiresIn int) {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	
	expiresAt := time.Now().Add(time.Duration(expiresIn) * time.Second)
	tc.tokens[key] = &CachedToken{
		Token:     token,
		ExpiresAt: expiresAt,
		Scope:     scope,
	}
}

// Clear 清空所有缓存
func (tc *TokenCache) Clear() {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	tc.tokens = make(map[string]*CachedToken)
}

// Size 返回缓存大小
func (tc *TokenCache) Size() int {
	tc.mu.RLock()
	defer tc.mu.RUnlock()
	return len(tc.tokens)
}