// client.go 封装了与上游 Docker Registry 交互的 HTTP 客户端，支持 Bearer 认证、Manifest 获取、Blob 范围请求等核心功能。

package client

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/oopsunix/ferry/internal/config"
	"github.com/oopsunix/ferry/internal/registry/auth"
	"github.com/oopsunix/ferry/internal/registry/model"
)

type Client struct {
	http        *http.Client
	mu          sync.Mutex
	AuthManager *auth.AuthManager

	// authCache 缓存各镜像源首次探测到的认证参数 (realm/service),
	// 使后续分片请求不再重复发起 GET /v2/ 探测 (每分片一次的隐藏往返开销)
	authMu    sync.RWMutex
	authCache map[string]authChallenge
}

// authChallenge 镜像源认证挑战参数; noAuth 表示该源 /v2/ 无需认证
type authChallenge struct {
	realm   string
	service string
	noAuth  bool
}

// New 创建一个针对镜像仓库调用优化的HTTP客户端
func New() *Client {
	return NewWithAuth(nil)
}

// NewWithAuth 创建一个带有指定认证管理器的客户端
func NewWithAuth(am *auth.AuthManager) *Client {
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

	httpClient := &http.Client{Transport: tr, Timeout: timeout}
	
	if am == nil {
		am = auth.NewAuthManager(httpClient)
	}

	return &Client{
		http:        httpClient,
		AuthManager: am,
	}
}

const (
	DefaultUserAgent = "docker/24.0.7 go/go1.21.5 git-commit/afdd53b kernel/5.15.0-91-generic os/linux arch/amd64"
)

// Do 使用优化的客户端执行通用HTTP请求
func (c *Client) Do(req *http.Request) (*http.Response, error) {
	if req.Header.Get("User-Agent") == "" {
		req.Header.Set("User-Agent", DefaultUserAgent)
	}
	return c.http.Do(req)
}

// DoWithAuth 执行请求并处理上游的 401 认证挑战，实现认证终结。
func (c *Client) DoWithAuth(ctx context.Context, req *http.Request, repo string) (*http.Response, error) {
	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}

	// 仅对 HEAD 和 GET 请求进行透明认证重试
	if resp.StatusCode == http.StatusUnauthorized && (req.Method == http.MethodGet || req.Method == http.MethodHead) {
		wwwAuth := resp.Header.Get("Www-Authenticate")
		token, terr := c.TokenFromWwwAuthenticate(ctx, wwwAuth, repo)
		if terr == nil && token != "" {
			resp.Body.Close()
			// 复制原始请求并注入 Authorization
			req2 := req.Clone(ctx)
			req2.Header.Set("Authorization", "Bearer "+token)
			return c.Do(req2)
		}
	}

	return resp, nil
}

// PingV2 检查Docker Registry API的/v2/端点可用性
func (c *Client) PingV2(ctx context.Context, base string) (int, error) {
	base = strings.TrimSpace(base)
	url := strings.TrimRight(base, "/") + "/v2/"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, err
	}
	resp, err := c.Do(req)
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
	
	resp, err := c.DoWithAuth(ctx, req, repo)
	if err != nil {
		return nil, "", err
	}
	
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, "", fmt.Errorf("head manifest failed with status: %d", resp.StatusCode)
	}

	digest := resp.Header.Get("Docker-Content-Digest")
	return resp, digest, nil
}

// defaultManifestAccept 清单请求的默认 Accept 类型列表
const defaultManifestAccept = "application/vnd.docker.distribution.manifest.list.v2+json, " +
	"application/vnd.docker.distribution.manifest.v2+json, " +
	"application/vnd.oci.image.index.v1+json, " +
	"application/vnd.oci.image.manifest.v1+json"

// GetManifest 对/v2/<repo>/manifests/<reference>执行GET请求
// accept 为空时使用默认的类型列表，非空时透传调用方的 Accept（由镜像源完成媒体类型协商）
func (c *Client) GetManifest(ctx context.Context, base, repo, reference, accept string) (*http.Response, string, error) {
	base = strings.TrimSpace(base)
	url := strings.TrimRight(base, "/") + "/v2/" + strings.TrimLeft(repo, "/") + "/manifests/" + reference
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, "", err
	}
	if accept == "" {
		accept = defaultManifestAccept
	}
	req.Header.Set("Accept", accept)

	resp, err := c.DoWithAuth(ctx, req, repo)
	if err != nil {
		return nil, "", err
	}

	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, "", fmt.Errorf("get manifest failed with status: %d", resp.StatusCode)
	}

	return resp, resp.Header.Get("Content-Type"), nil
}


// ResolvePlatform 从清单列表/索引中选择匹配的描述符
func (c *Client) ResolvePlatform(ctx context.Context, base, repo, reference, os, arch, variant string) (string, string, error) {
	resp, ctype, err := c.GetManifest(ctx, base, repo, reference, "")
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
	return c.DoWithAuth(ctx, req, repo)
}

// GetBlob 对/v2/<repo>/blobs/<digest>执行GET请求
func (c *Client) GetBlob(ctx context.Context, base, repo, digest string) (*http.Response, error) {
	base = strings.TrimSpace(base)
	url := strings.TrimRight(base, "/") + "/v2/" + strings.TrimLeft(repo, "/") + "/blobs/" + digest
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	return c.DoWithAuth(ctx, req, repo)
}


// getAuthChallenge 获取镜像源已缓存的认证参数
func (c *Client) getAuthChallenge(base string) (authChallenge, bool) {
	c.authMu.RLock()
	defer c.authMu.RUnlock()
	ch, ok := c.authCache[base]
	return ch, ok
}

// setAuthChallenge 缓存镜像源认证参数 (懒初始化, 兼容多种构造函数)
func (c *Client) setAuthChallenge(base string, ch authChallenge) {
	c.authMu.Lock()
	defer c.authMu.Unlock()
	if c.authCache == nil {
		c.authCache = make(map[string]authChallenge)
	}
	c.authCache[base] = ch
}

// EnsureToken 确保特定仓库和作用域的令牌已就绪。
// 快速路径: 认证参数在首次探测后缓存, 令牌有效期内直接复用, 不再为每个分片
// 重复发起 GET /v2/ 探测 (原本每分片一次额外往返, 是拖慢大镜像拉取的隐藏开销)。
// 令牌过期/失效时由 DoWithAuth 对实际请求的 401 透明重试兕底。
func (c *Client) EnsureToken(ctx context.Context, base, repo, scope string) (string, error) {
	base = strings.TrimRight(strings.TrimSpace(base), "/")

	if ch, ok := c.getAuthChallenge(base); ok {
		if ch.noAuth {
			return "", nil
		}
		return c.fetchTokenForParams(ctx, ch.realm, ch.service, repo, scope)
	}

	// 首次: 探测 /v2/ 认证挑战并缓存参数
	url := base + "/v2/"
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := c.http.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusUnauthorized {
		hdr := resp.Header.Get("Www-Authenticate")
		params := auth.ParseWwwAuthenticate(hdr)
		if params["realm"] != "" {
			c.setAuthChallenge(base, authChallenge{realm: params["realm"], service: params["service"]})
		}
		return c.FetchTokenWithOverride(ctx, hdr, repo, scope)
	}

	// 该镜像源无需认证
	c.setAuthChallenge(base, authChallenge{noAuth: true})
	return "", nil
}

// TokenFromWwwAuthenticate 解析WWW-Authenticate头并获取Bearer token
func (c *Client) TokenFromWwwAuthenticate(ctx context.Context, hdr string, repo string) (string, error) {
	return c.FetchTokenWithOverride(ctx, hdr, repo, "")
}

// FetchTokenWithOverride 解析WWW-Authenticate头并获取Token，支持显式指定的 scope
func (c *Client) FetchTokenWithOverride(ctx context.Context, hdr string, repo string, overrideScope string) (string, error) {
	params := auth.ParseWwwAuthenticate(hdr)
	return c.fetchTokenForParams(ctx, params["realm"], params["service"], repo, overrideScope)
}

// fetchTokenForParams 依据认证参数获取令牌 (统一归一化缓存 Key, 实现 Token 复用)
func (c *Client) fetchTokenForParams(ctx context.Context, realm, service, repo, overrideScope string) (string, error) {
	scope := overrideScope
	if scope == "" && repo != "" {
		scope = "repository:" + strings.TrimLeft(repo, "/") + ":pull"
	}

	if realm == "" || service == "" || scope == "" {
		return "", fmt.Errorf("incomplete auth params: realm=%q service=%q scope=%q", realm, service, scope)
	}

	// 识别 Registry 域名，用于缓存 Key
	// 如果是 Docker Hub 相关的 Service，统一使用 docker.io 作为 Key 实现 Token 复用
	registry := GetRegistryFromURL(realm)
	if registry == "" {
		registry = service
	}
	if service == "registry.docker.io" {
		registry = "docker.io"
	}

	return c.AuthManager.FetchToken(ctx, registry, realm, service, scope)
}

// GetRegistryFromURL 从 URL 中提取 Registry 域名 (例如 auth.docker.io -> docker.io)
func GetRegistryFromURL(u string) string {
	parsed, err := url.Parse(u)
	if err != nil {
		return ""
	}
	host := strings.ToLower(parsed.Hostname())
	if host == "" {
		return ""
	}
	
	if strings.Contains(host, "docker.io") || strings.Contains(host, "docker.com") {
		return "docker.io"
	}
	if strings.Contains(host, "ghcr.io") {
		return "ghcr.io"
	}
	if strings.Contains(host, "quay.io") {
		return "quay.io"
	}
	if strings.Contains(host, "gcr.io") {
		return "gcr.io"
	}
	
	return host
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

	return c.DoWithAuth(ctx, req, repo)
}


// NewOptimized 创建一个针对高并发、多镜源场景深度优化的HTTP客户端
func NewOptimized(timeout time.Duration, maxIdleConnsPerHost int, am *auth.AuthManager) *Client {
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
	httpClient := &http.Client{Transport: tr, Timeout: timeout}
	
	if am == nil {
		am = auth.NewAuthManager(httpClient)
	}

	return &Client{
		http:        httpClient,
		AuthManager: am,
	}
}

// NewWithTimeout 创建具有自定义超时时间的客户端 (保持兼容性)
func NewWithTimeout(timeout time.Duration) *Client {
	return NewOptimized(timeout, 10, nil)
}
