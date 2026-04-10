package registry

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/ioutil"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"docker-relay-service/internal/config"
	ulog "docker-relay-service/internal/utils"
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

	// 使用配置的超时时间，如果配置未初始化则使用默认值15秒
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

// PingV2 检查Docker Registry API的/v2/端点可用性，返回HTTP状态码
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

// HeadManifest 对/v2/<repo>/manifests/<reference>执行HEAD请求，处理Bearer认证
// 返回响应和Docker-Content-Digest摘要值（如果可用）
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
		token, terr := c.tokenFromWwwAuthenticate(ctx, resp.Header.Get("Www-Authenticate"), repo)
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

// GetManifest 对/v2/<repo>/manifests/<reference>执行GET请求，处理Bearer认证
// 返回响应和内容类型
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
		token, terr := c.tokenFromWwwAuthenticate(ctx, resp.Header.Get("Www-Authenticate"), repo)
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
// 返回所选清单的摘要和媒体类型
func (c *Client) ResolvePlatform(ctx context.Context, base, repo, reference, os, arch, variant string) (string, string, error) {
	resp, ctype, err := c.GetManifest(ctx, base, repo, reference)
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()
	body, _ := ioutil.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if strings.Contains(ctype, "manifest.list") || strings.Contains(ctype, "image.index") {
		idx, err := decodeIndex(body)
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

// HeadBlob 对/v2/<repo>/blobs/<digest>执行HEAD请求，处理Bearer认证
func (c *Client) HeadBlob(ctx context.Context, base, repo, digest string) (*http.Response, error) {
	base = strings.TrimSpace(base)
	url := strings.TrimRight(base, "/") + "/v2/" + strings.TrimLeft(repo, "/") + "/blobs/" + digest
	req, _ := http.NewRequestWithContext(ctx, http.MethodHead, url, nil)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusUnauthorized {
		token, terr := c.tokenFromWwwAuthenticate(ctx, resp.Header.Get("Www-Authenticate"), repo)
		if terr == nil && token != "" {
			resp.Body.Close()
			req2, _ := http.NewRequestWithContext(ctx, http.MethodHead, url, nil)
			req2.Header.Set("Authorization", "Bearer "+token)
			return c.http.Do(req2)
		}
	}
	return resp, nil
}

// GetBlob 对/v2/<repo>/blobs/<digest>执行GET请求，处理Bearer认证
func (c *Client) GetBlob(ctx context.Context, base, repo, digest string) (*http.Response, error) {
	base = strings.TrimSpace(base)
	url := strings.TrimRight(base, "/") + "/v2/" + strings.TrimLeft(repo, "/") + "/blobs/" + digest
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusUnauthorized {
		token, terr := c.tokenFromWwwAuthenticate(ctx, resp.Header.Get("Www-Authenticate"), repo)
		if terr == nil && token != "" {
			resp.Body.Close()
			req2, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
			req2.Header.Set("Authorization", "Bearer "+token)
			return c.http.Do(req2)
		}
	}
	return resp, nil
}

// GetBlobRange 对/v2/<repo>/blobs/<digest>执行带Range头的GET请求，处理Bearer认证
func (c *Client) GetBlobRange(ctx context.Context, base, repo, digest string, start, end int64) (*http.Response, error) {
	base = strings.TrimSpace(base)
	url := strings.TrimRight(base, "/") + "/v2/" + strings.TrimLeft(repo, "/") + "/blobs/" + digest

	// 调试日志：记录Range请求开始
	if end >= 0 {
		ulog.Debug(fmt.Sprintf("发起Range请求: %s bytes=%d-%d", url, start, end))
	} else {
		ulog.Debug(fmt.Sprintf("发起Range请求: %s bytes=%d-", url, start))
	}

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if end >= 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
	} else {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", start))
	}

	resp, err := c.http.Do(req)
	if err != nil {
		ulog.Error(fmt.Sprintf("Range请求失败: %v", err))
		return nil, err
	}

	if resp.StatusCode == http.StatusUnauthorized {
		ulog.Debug("收到401响应，尝试Bearer认证")
		token, terr := c.tokenFromWwwAuthenticate(ctx, resp.Header.Get("Www-Authenticate"), repo)
		if terr == nil && token != "" {
			resp.Body.Close()
			ulog.Debug("获取到Bearer token，重新发起请求")
			req2, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
			if end >= 0 {
				req2.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
			} else {
				req2.Header.Set("Range", fmt.Sprintf("bytes=%d-", start))
			}
			req2.Header.Set("Authorization", "Bearer "+token)
			resp2, err2 := c.http.Do(req2)
			if err2 == nil {
				ulog.Debug(fmt.Sprintf("认证后Range请求成功: status=%d, content-length=%d", resp2.StatusCode, resp2.ContentLength))
			}
			return resp2, err2
		} else {
			ulog.Error(fmt.Sprintf("获取Bearer token失败: %v", terr))
		}
	} else {
		ulog.Debug(fmt.Sprintf("Range请求成功: status=%d, content-length=%d", resp.StatusCode, resp.ContentLength))
	}

	return resp, nil
}

type tokenEntry struct {
	token  string
	expiry time.Time
}

// tokenKey 生成token缓存的键值
func (c *Client) tokenKey(realm, service, scope string) string {
	return realm + "|" + service + "|" + scope
}

// tokenFromWwwAuthenticate 解析WWW-Authenticate头并获取Bearer token
// 如果scope不存在，将设置为repository:<repo>:pull
func (c *Client) tokenFromWwwAuthenticate(ctx context.Context, hdr string, repo string) (string, error) {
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
	if scope == "" && repo != "" {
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

// parseAuthParams 解析以逗号分隔的key="value"对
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

// NewWithTimeout 创建具有自定义超时时间的客户端
func NewWithTimeout(timeout time.Duration) *Client {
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
	return &Client{http: &http.Client{Transport: tr, Timeout: timeout}, tokens: make(map[string]tokenEntry)}
}
