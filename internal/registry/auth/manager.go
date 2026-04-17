package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	ulog "docker-relay-service/internal/utils"
)

// TokenEntry 令牌条目
type TokenEntry struct {
	Token     string
	ExpiresAt time.Time
	Scope     string
}

// AuthManager 统一的认证管理器
type AuthManager struct {
	mu     sync.RWMutex
	tokens map[string]*TokenEntry
	client *http.Client
}

// NewAuthManager 创建认证管理器
func NewAuthManager(client *http.Client) *AuthManager {
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
	}
	return &AuthManager{
		tokens: make(map[string]*TokenEntry),
		client: client,
	}
}

// GetTokenKey 生成统一的缓存 Key
func (am *AuthManager) GetTokenKey(registry, service, scope string) string {
	// 统一转换为小写，确保跨平台/库的一致性
	return strings.ToLower(fmt.Sprintf("%s|%s|%s", registry, service, scope))
}

// GetCachedToken 获取缓存中的有效 Token
func (am *AuthManager) GetCachedToken(key string) (string, bool) {
	am.mu.RLock()
	defer am.mu.RUnlock()

	entry, ok := am.tokens[key]
	if !ok {
		return "", false
	}

	// 预留 60 秒缓冲区，确保 Token 在其有效期内
	if time.Now().Add(60 * time.Second).After(entry.ExpiresAt) {
		return "", false
	}

	return entry.Token, true
}

// SetToken 手动设置 Token (用于预热或外部更新)
func (am *AuthManager) SetToken(key, token, scope string, expiresIn int) {
	am.mu.Lock()
	defer am.mu.Unlock()

	am.tokens[key] = &TokenEntry{
		Token:     token,
		ExpiresAt: time.Now().Add(time.Duration(expiresIn) * time.Second),
		Scope:     scope,
	}
}

// FetchToken 从上游获取并缓存 Token
func (am *AuthManager) FetchToken(ctx context.Context, registry, realm, service, scope string) (string, error) {
	key := am.GetTokenKey(registry, service, scope)

	// 双重检查锁定
	if tok, ok := am.GetCachedToken(key); ok {
		return tok, nil
	}

	am.mu.Lock()
	defer am.mu.Unlock()

	// 再次检查
	if entry, ok := am.tokens[key]; ok {
		if time.Now().Add(60 * time.Second).Before(entry.ExpiresAt) {
			return entry.Token, nil
		}
	}

	ulog.Infof("正在为 %s 获取新 Token (Service: %s, Scope: %s)", registry, service, scope)

	q := url.Values{}
	q.Set("service", service)
	q.Set("scope", scope)
	
	u, err := url.Parse(realm)
	if err != nil {
		return "", fmt.Errorf("invalid realm URL: %w", err)
	}
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return "", err
	}

	resp, err := am.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("token request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode/100 != 2 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return "", fmt.Errorf("token request failed with status %d: %s", resp.StatusCode, string(b))
	}

	var tok struct {
		Token       string `json:"token"`
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
		IssuedAt    string `json:"issued_at"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&tok); err != nil {
		return "", fmt.Errorf("failed to decode token response: %w", err)
	}

	token := tok.Token
	if token == "" {
		token = tok.AccessToken
	}
	if token == "" {
		return "", errors.New("no token in response")
	}

	expiresIn := tok.ExpiresIn
	if expiresIn <= 0 {
		expiresIn = 3600 // 默认 1 小时
	}

	expiry := time.Now().Add(time.Duration(expiresIn) * time.Second)
	if tok.IssuedAt != "" {
		if t, err := time.Parse(time.RFC3339, tok.IssuedAt); err == nil {
			expiry = t.Add(time.Duration(expiresIn) * time.Second)
		}
	}

	am.tokens[key] = &TokenEntry{
		Token:     token,
		ExpiresAt: expiry,
		Scope:     scope,
	}

	return token, nil
}

// ParseWwwAuthenticate 解析 WWW-Authenticate 头
func ParseWwwAuthenticate(hdr string) map[string]string {
	res := make(map[string]string)
	if !strings.HasPrefix(strings.ToLower(strings.TrimSpace(hdr)), "bearer ") {
		return res
	}
	
	s := hdr[len("Bearer "):]
	parts := strings.Split(s, ",")
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		kv := strings.SplitN(p, "=", 2)
		if len(kv) != 2 {
			continue
		}
		key := strings.TrimSpace(kv[0])
		val := strings.Trim(strings.TrimSpace(kv[1]), "\"")
		res[strings.ToLower(key)] = val
	}
	return res
}
