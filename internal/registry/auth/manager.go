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

	ulog "github.com/oopsunix/ferry/internal/utils"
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

	failMu    sync.Mutex
	failures  map[string]time.Time // token 端点失败冷却表: 冷却截止时间
	failCount map[string]int       // token 端点连续失败次数 (用于指数升级冷却时长)
}

const (
	tokenFailCooldown    = 60 * time.Second // 首次失败冷却期
	maxTokenFailCooldown = 30 * time.Minute // 连续失败冷却上限 (确定性故障快速出局)
)

// NewAuthManager 创建认证管理器
func NewAuthManager(client *http.Client) *AuthManager {
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
	}
	return &AuthManager{
		tokens:    make(map[string]*TokenEntry),
		client:    client,
		failures:  make(map[string]time.Time),
		failCount: make(map[string]int),
	}
}

// isCoolingDown 判断 token 端点是否处于失败冷却期。
// 不可达端点 (如被墙的 auth.docker.io) 的网络超时可达 30s, 若不冷却,
// 每次分片请求都会重新等待一轮超时, 造成传输并发计数虚高与首字节延迟。
func (am *AuthManager) isCoolingDown(key string) bool {
	am.failMu.Lock()
	defer am.failMu.Unlock()
	if expiry, ok := am.failures[key]; ok {
		if time.Now().Before(expiry) {
			return true
		}
		delete(am.failures, key) // 冷却期已过, 清除旧记录
	}
	return false
}

// markFailure 标记端点失败并进入指数升级的冷却期:
// 60s → 120s → 240s ... 封顶 30min。对 TLS 超时/403/525 等确定性故障,
// 避免每个冷却周期结束后都重新支付一整轮网络超时。
func (am *AuthManager) markFailure(key string) {
	am.failMu.Lock()
	defer am.failMu.Unlock()

	am.failCount[key]++
	cd := tokenFailCooldown
	for i := 1; i < am.failCount[key] && cd < maxTokenFailCooldown; i++ {
		cd *= 2
	}
	if cd > maxTokenFailCooldown {
		cd = maxTokenFailCooldown
	}
	am.failures[key] = time.Now().Add(cd)
}

// clearFailure 端点请求成功后清除冷却记录
func (am *AuthManager) clearFailure(key string) {
	am.failMu.Lock()
	delete(am.failures, key)
	delete(am.failCount, key)
	am.failMu.Unlock()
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

	// 失败冷却: 不可达端点快速失败, 避免每个分片请求都重新等待一整轮网络超时
	if am.isCoolingDown(key) {
		return "", fmt.Errorf("token endpoint cooling down (recent failure): %s", realm)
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
		am.markFailure(key)
		return "", fmt.Errorf("token request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode/100 != 2 {
		am.markFailure(key)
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

	am.clearFailure(key)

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
