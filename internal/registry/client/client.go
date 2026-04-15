// client.go 封装了与上游 Docker Registry 交互的 HTTP 客户端，支持 Bearer 认证、Manifest 获取、Blob 范围请求等核心功能。

package client

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"docker-relay-service/internal/config"
	"docker-relay-service/internal/registry/model"
)

type Client struct {
	http   *http.Client
	mu     sync.Mutex
	tokens map[string]tokenEntry
}

// New 创建一个针对镜像仓库调用优化的HTTP客户端
func New() *Client {
	tr := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		TLSClientConfig:     &tls.Config{MinVersion: tls.VersionTLS12},
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 10,
		MaxConnsPerHost:     0,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
		ForceAttemptHTTP2:   true,
	}

	timeout := 15 * time.Second
	if config.IsInitialized() {
		timeout = time.Duration(config.GetDownloadTimeout()) * time.Second
	}

	return &Client{http: &http.Client{Transport: tr, Timeout: timeout}, tokens: make(map[string]tokenEntry)}
}

// Do 使用优化的客户端执行通用HTTP请求
func (c *Client) Do(req *http.Request) (*http.Response, error) {
	return c.http.Do(req)
}

// PingV2 检查Docker Registry API的/v2/端点可用性
func (c *Client) PingV2(ctx context.Context, base string) (int, error) {
	base = strings.TrimSpace(base)
	url := strings.TrimRight(base, "/") + "/v2/"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	return resp.StatusCode, nil
}

// HeadManifest 对/v2/<repo>/manifests/<reference>执行HEAD请求
func (c *Client) HeadManifest(ctx context.Context, base, repo, reference string) (*http.Response, string, error) {
	base = strings.TrimSpace(base)
	url := strings.TrimRight(base, "/") + "/v2/" + strings.TrimLeft(repo, "/") + "/manifests/" + reference
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, url, nil)
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("Accept", strings.Join([]string{
		"application/vnd.docker.distribution.manifest.list.v2+json",
		"application/vnd.docker.distribution.manifest.v2+json",
		"application/vnd.oci.image.index.v1+json",
		"application/vnd.oci.image.manifest.v1+json",
	}, ", "))
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, "", err
	}
	if resp.StatusCode == http.StatusUnauthorized {
		token, terr := c.TokenFromWwwAuthenticate(ctx, resp.Header.Get("Www-Authenticate"), repo)
		if terr == nil && token != "" {
			resp.Body.Close()
			req2, _ := http.NewRequestWithContext(ctx, http.MethodHead, url, nil)
			req2.Header = req.Header.Clone()
			req2.Header.Set("Authorization", "Bearer "+token)
			resp2, err2 := c.http.Do(req2)
			if err2 != nil {
				return nil, "", err2
			}
			digest := resp2.Header.Get("Docker-Content-Digest")
			return resp2, digest, nil
		}
	}
	digest := resp.Header.Get("Docker-Content-Digest")
	return resp, digest, nil
}

// GetManifest 对/v2/<repo>/manifests/<reference>执行GET请求
func (c *Client) GetManifest(ctx context.Context, base, repo, reference string) (*http.Response, string, error) {
	base = strings.TrimSpace(base)
	url := strings.TrimRight(base, "/") + "/v2/" + strings.TrimLeft(repo, "/") + "/manifests/" + reference
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("Accept", strings.Join([]string{
		"application/vnd.docker.distribution.manifest.list.v2+json",
		"application/vnd.docker.distribution.manifest.v2+json",
		"application/vnd.oci.image.index.v1+json",
		"application/vnd.oci.image.manifest.v1+json",
	}, ", "))
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, "", err
	}
	if resp.StatusCode == http.StatusUnauthorized {
		token, terr := c.TokenFromWwwAuthenticate(ctx, resp.Header.Get("Www-Authenticate"), repo)
		if terr == nil && token != "" {
			resp.Body.Close()
			req2, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
			req2.Header = req.Header.Clone()
			req2.Header.Set("Authorization", "Bearer "+token)
			resp2, err2 := c.http.Do(req2)
			if err2 != nil {
				return nil, "", err2
			}
			return resp2, resp2.Header.Get("Content-Type"), nil
		}
	}
	return resp, resp.Header.Get("Content-Type"), nil
}

// ResolvePlatform 从清单列表/索引中选择匹配的描述符
func (c *Client) ResolvePlatform(ctx context.Context, base, repo, reference, os, arch, variant string) (string, string, error) {
	resp, ctype, err := c.GetManifest(ctx, base, repo, reference)
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if strings.Contains(ctype, "manifest.list") || strings.Contains(ctype, "image.index") {
		idx, err := model.DecodeIndex(body)
		if err != nil {
			return "", "", err
		}
		for _, d := range idx.Manifests {
			if d.Platform == nil {
				continue
			}
			if (os == "" || d.Platform.OS == os) && (arch == "" || d.Platform.Architecture == arch) && (variant == "" || d.Platform.Variant == variant) {
				return d.Digest, d.MediaType, nil
			}
		}
		return "", "", errors.New("no matching platform in manifest list")
	}
	if dg := resp.Header.Get("Docker-Content-Digest"); dg != "" {
		return dg, ctype, nil
	}
	_, dg, err := c.HeadManifest(ctx, base, repo, reference)
	return dg, ctype, err
}

// HeadBlob 对/v2/<repo>/blobs/<digest>执行HEAD请求
func (c *Client) HeadBlob(ctx context.Context, base, repo, digest string) (*http.Response, error) {
	base = strings.TrimSpace(base)
	url := strings.TrimRight(base, "/") + "/v2/" + strings.TrimLeft(repo, "/") + "/blobs/" + digest
	req, _ := http.NewRequestWithContext(ctx, http.MethodHead, url, nil)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusUnauthorized {
		token, terr := c.TokenFromWwwAuthenticate(ctx, resp.Header.Get("Www-Authenticate"), repo)
		if terr == nil && token != "" {
			resp.Body.Close()
			req2, _ := http.NewRequestWithContext(ctx, http.MethodHead, url, nil)
			req2.Header.Set("Authorization", "Bearer "+token)
			return c.http.Do(req2)
		}
	}
	return resp, nil
}

// GetBlob 对/v2/<repo>/blobs/<digest>执行GET请求
func (c *Client) GetBlob(ctx context.Context, base, repo, digest string) (*http.Response, error) {
	base = strings.TrimSpace(base)
	url := strings.TrimRight(base, "/") + "/v2/" + strings.TrimLeft(repo, "/") + "/blobs/" + digest
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusUnauthorized {
		token, terr := c.TokenFromWwwAuthenticate(ctx, resp.Header.Get("Www-Authenticate"), repo)
		if terr == nil && token != "" {
			resp.Body.Close()
			req2, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
			req2.Header.Set("Authorization", "Bearer "+token)
			return c.http.Do(req2)
		}
	}
	return resp, nil
}

// EnsureToken 确保特定仓库和作用域的令牌已就绪
func (c *Client) EnsureToken(ctx context.Context, base, repo, scope string) (string, error) {
	url := strings.TrimRight(base, "/") + "/v2/"
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := c.http.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusUnauthorized {
		return c.FetchTokenWithOverride(ctx, resp.Header.Get("Www-Authenticate"), repo, scope)
	}
	return "", nil
}

type tokenEntry struct {
	token  string
	expiry time.Time
}

func (c *Client) tokenKey(realm, service, scope string) string {
	return realm + "|" + service + "|" + scope
}

// TokenFromWwwAuthenticate 解析WWW-Authenticate头并获取Bearer token
func (c *Client) TokenFromWwwAuthenticate(ctx context.Context, hdr string, repo string) (string, error) {
	return c.FetchTokenWithOverride(ctx, hdr, repo, "")
}

// FetchTokenWithOverride 解析WWW-Authenticate头并获取Token，支持显式指定的 scope
func (c *Client) FetchTokenWithOverride(ctx context.Context, hdr string, repo string, overrideScope string) (string, error) {
	if hdr == "" {
		return "", errors.New("missing Www-Authenticate")
	}
	if !strings.HasPrefix(strings.ToLower(strings.TrimSpace(hdr)), "bearer ") {
		return "", fmt.Errorf("unsupported auth scheme: %s", hdr)
	}
	params := parseAuthParams(hdr[len("Bearer "):])
	realm := params["realm"]
	service := params["service"]
	scope := params["scope"]

	// 优先使用显式指定的 scope
	if overrideScope != "" {
		scope = overrideScope
	} else if scope == "" && repo != "" {
		scope = "repository:" + strings.TrimLeft(repo, "/") + ":pull"
	}

	if realm == "" || service == "" || scope == "" {
		return "", fmt.Errorf("incomplete auth params: realm=%q service=%q scope=%q", realm, service, scope)
	}
	key := c.tokenKey(realm, service, scope)
	c.mu.Lock()
	if ent, ok := c.tokens[key]; ok {
		if time.Until(ent.expiry) > 60*time.Second {
			tok := ent.token
			c.mu.Unlock()
			return tok, nil
		}
	}
	c.mu.Unlock()
	q := url.Values{}
	q.Set("service", service)
	q.Set("scope", scope)
	u, _ := url.Parse(realm)
	u.RawQuery = q.Encode()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	resp, err := c.http.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return "", fmt.Errorf("token request failed: %d %s", resp.StatusCode, string(b))
	}
	var tok struct {
		Token       string `json:"token"`
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
		IssuedAt    string `json:"issued_at"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&tok); err != nil {
		return "", err
	}
	token := tok.Token
	if token == "" {
		token = tok.AccessToken
	}
	if token == "" {
		return "", errors.New("no token in response")
	}
	expiry := time.Now().Add(time.Duration(tok.ExpiresIn) * time.Second)
	if tok.IssuedAt != "" {
		if t, err := time.Parse(time.RFC3339, tok.IssuedAt); err == nil && tok.ExpiresIn > 0 {
			expiry = t.Add(time.Duration(tok.ExpiresIn) * time.Second)
		}
	}
	c.mu.Lock()
	c.tokens[key] = tokenEntry{token: token, expiry: expiry}
	c.mu.Unlock()
	return token, nil
}

func (c *Client) GetBlobRange(ctx context.Context, base, repo, digest string, start, end int64) (*http.Response, error) {
	base = strings.TrimSpace(base)
	blobURL := strings.TrimRight(base, "/") + "/v2/" + strings.TrimLeft(repo, "/") + "/blobs/" + digest

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, blobURL, nil)
	if end >= 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
	} else {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", start))
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode == http.StatusUnauthorized {
		token, terr := c.TokenFromWwwAuthenticate(ctx, resp.Header.Get("Www-Authenticate"), repo)
		if terr == nil && token != "" {
			resp.Body.Close()
			req2, _ := http.NewRequestWithContext(ctx, http.MethodGet, blobURL, nil)
			if end >= 0 {
				req2.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
			} else {
				req2.Header.Set("Range", fmt.Sprintf("bytes=%d-", start))
			}
			req2.Header.Set("Authorization", "Bearer "+token)
			return c.http.Do(req2)
		}
	}

	return resp, nil
}

func parseAuthParams(s string) map[string]string {
	out := map[string]string{}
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
		out[strings.ToLower(key)] = val
	}
	return out
}

// NewOptimized 创建一个针对高并发、多镜源场景深度优化的HTTP客户端
func NewOptimized(timeout time.Duration, maxIdleConnsPerHost int) *Client {
	tr := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		TLSClientConfig:     &tls.Config{MinVersion: tls.VersionTLS12},
		MaxIdleConns:        1000,                // 显著提高总空闲连接数
		MaxIdleConnsPerHost: maxIdleConnsPerHost, // 动态调整每个主机的并发空闲连接
		MaxConnsPerHost:     0,                   // 不限制总连接，由调用方(并发度)控制
		IdleConnTimeout:     120 * time.Second,   // 延长空闲连接存活时间
		DisableCompression:  true,
		ForceAttemptHTTP2:   true,                // 强制尝试 HTTP/2
		WriteBufferSize:     64 * 1024,           // 增大缓冲区
		ReadBufferSize:      64 * 1024,
	}
	return &Client{http: &http.Client{Transport: tr, Timeout: timeout}, tokens: make(map[string]tokenEntry)}
}

// NewWithTimeout 创建具有自定义超时时间的客户端 (保持兼容性)
func NewWithTimeout(timeout time.Duration) *Client {
	return NewOptimized(timeout, 10)
}
