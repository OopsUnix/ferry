package service

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"docker-relay-service/internal/config"
	"docker-relay-service/internal/monitoring"
	"docker-relay-service/internal/registry"
	ulog "docker-relay-service/internal/utils"
)

// Handler 服务处理器
type Handler struct {
	client         *registry.Client
	base           string
	stats          *monitoring.StatsCollector
	accel          bool
	accConc        int
	accPart        int64
	tokenCache     *TokenCache
	multiMirrorSvc *registry.MultiMirrorService
	useMultiMirror bool
}

// NewHandler 创建新的服务处理器
func NewHandler(client *registry.Client, base string, stats *monitoring.StatsCollector, accel bool, accConc int, accPart int64) *Handler {
	handler := &Handler{
		client:         client,
		base:           base,
		stats:          stats,
		accel:          accel,
		accConc:        accConc,
		accPart:        accPart,
		tokenCache:     NewTokenCache(),
		useMultiMirror: false,
	}

	// 尝试初始化多镜源服务
	if err := handler.initMultiMirrorService(); err != nil {
		ulog.Warn(fmt.Sprintf("多镜源服务初始化失败，使用单镜源模式: %v", err))
	}

	return handler
}

// initMultiMirrorService 初始化多镜源服务
func (h *Handler) initMultiMirrorService() error {
	// 读取镜源配置文件
	mirrorURLs, err := h.loadMirrorURLs()
	if err != nil {
		return fmt.Errorf("加载镜源配置失败: %v", err)
	}

	if len(mirrorURLs) <= 1 {
		return fmt.Errorf("镜源数量不足，需要至少2个镜源才能启用多镜源模式")
	}

	// 获取全局配置
	cfg := config.GetGlobalConfig()

	// 创建多镜源服务配置
	multiMirrorConfig := &registry.MultiMirrorConfig{
		MirrorURLs:       mirrorURLs,
		MaxConnPerMirror: 4,
		ChunkSize:        h.accPart,
		MaxConcurrency:   len(mirrorURLs) * 4,
		CacheDir:         cfg.Download.Cache.Dir,
		CacheEnabled:     true, // 使用缓存配置中的enabled字段
		ConnectTimeout:   30 * time.Second,
		ReadTimeout:      60 * time.Second,
		MaxRetries:       3,
		RetryDelay:       1 * time.Second,
		BufferSize:       1024 * 1024,      // 1MB
		MaxMemoryUsage:   48 * 1024 * 1024, // 48MB
	}

	// 创建多镜源服务
	multiMirrorSvc, err := registry.NewMultiMirrorService(multiMirrorConfig)
	if err != nil {
		return fmt.Errorf("创建多镜源服务失败: %v", err)
	}

	h.multiMirrorSvc = multiMirrorSvc
	h.useMultiMirror = true

	return nil
}

// loadMirrorURLs 加载镜源URL列表
func (h *Handler) loadMirrorURLs() ([]string, error) {
	// 从全局镜源池获取镜源列表
	var mirrorURLs []string

	// 添加主镜源
	if h.base != "" {
		mirrorURLs = append(mirrorURLs, h.base)
	}

	// 从全局镜源池获取镜源
	if config.GlobalMirrorPool != nil {
		poolMirrors := config.GlobalMirrorPool.GetMirrors()
		mirrorURLs = append(mirrorURLs, poolMirrors...)
	} else {
		// 如果全局镜源池未初始化，尝试直接从文件读取
		ulog.Info("全局镜源池未初始化，尝试直接从mirrors.txt读取")
		fileMirrors, err := config.LoadMirrors("mirrors.txt")
		if err != nil {
			ulog.Info(fmt.Sprintf("读取mirrors.txt失败: %v", err))
		} else {
			mirrorURLs = append(mirrorURLs, fileMirrors...)
		}
	}

	// 去重并过滤有效的URL
	uniqueURLs := make([]string, 0, len(mirrorURLs))
	seen := make(map[string]bool)

	for _, url := range mirrorURLs {
		if url != "" && !seen[url] {
			uniqueURLs = append(uniqueURLs, url)
			seen[url] = true
		}
	}

	return uniqueURLs, nil
}

// InjectMirrorStats 向多镜源服务注入初始性能统计数据（供启动测速使用）
func (h *Handler) InjectMirrorStats(mirror string, duration time.Duration, success bool) {
	if h.useMultiMirror && h.multiMirrorSvc != nil {
		h.multiMirrorSvc.UpdateMirrorStats(mirror, duration, success)
	}
}

// SetupRoutes 设置服务路由
func (h *Handler) SetupRoutes() *http.ServeMux {
	mux := http.NewServeMux()
	// 注意：必须先注册具体路径，再注册通用路径
	mux.HandleFunc("/auth", h.handleAuth)
	mux.HandleFunc("/", h.handleV2)
	return mux
}

// GetMultiMirrorService 获取多镜源服务实例
func (h *Handler) GetMultiMirrorService() *registry.MultiMirrorService {
	return h.multiMirrorSvc
}

// handleV2 处理 /v2/ 请求
func (h *Handler) handleV2(w http.ResponseWriter, r *http.Request) {
	// 检查是否是认证请求
	if strings.HasSuffix(r.URL.Path, "/auth") {
		h.handleAuth(w, r)
		return
	}

	// Try acceleration for blob GET without Range
	if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/blobs/") {
		// parse repo and digest
		// path: /v2/<repo>/blobs/<digest>
		p := strings.TrimPrefix(r.URL.Path, "/v2/")
		idx := strings.Index(p, "/blobs/")
		if idx > 0 {
			repo := p[:idx]
			digest := strings.TrimPrefix(p[idx+len("/blobs/"):], "/")
			if h.accel && r.Header.Get("Range") == "" {
				// accelerated path
				// set headers early when possible
				// we perform HEAD to get size and then stream parts in order
				hr, herr := h.client.HeadBlob(r.Context(), h.base, repo, digest)
				if herr != nil {
					http.Error(w, "upstream head error: "+herr.Error(), http.StatusBadGateway)
					return
				}
				size := hr.ContentLength
				// propagate some headers from HEAD
				for k, vv := range hr.Header {
					for _, v := range vv {
						// skip Transfer-Encoding on HEAD
						w.Header().Add(k, v)
					}
				}
				if size > 0 {
					w.Header().Set("Content-Length", fmt.Sprintf("%d", size))
				}
				w.Header().Set("Accept-Ranges", "bytes")
				w.WriteHeader(http.StatusOK)

				// 优先使用多镜源服务的流式传输
				if h.useMultiMirror && h.multiMirrorSvc != nil {
					// 使用多镜源流式下载blob
					req := registry.DownloadRequest{
						Repository: repo,
						Digest:     digest,
					}

					startTime := time.Now()
					// 使用流式传输，直接写入响应
					err := h.multiMirrorSvc.DownloadBlobStreaming(r.Context(), req, w)
					if err != nil {
						h.stats.AddError(err.Error())
						ulog.Error(fmt.Sprintf("流式下载失败: %v", err))
						return
					}

					duration := time.Since(startTime)
					speed := float64(size) / duration.Seconds() / 1024 / 1024 // MB/s
					h.stats.AddDownloadWithStats(repo, digest, size, duration,
						speed, speed, false)

					ulog.Info(fmt.Sprintf("流式下载完成: %s/%s %d bytes, 速度: %.2f MB/s",
						repo, digest[:12], size, speed))
					return
				}
			}
		}
	}

	// default: transparent reverse proxy
	upstream := strings.TrimRight(h.base, "/") + r.URL.Path
	if r.URL.RawQuery != "" {
		upstream += "?" + r.URL.RawQuery
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, upstream, r.Body)
	if err != nil {
		http.Error(w, "bad upstream request", http.StatusBadGateway)
		return
	}

	// pass through important headers, excluding Host to avoid mismatched SNI/virtual host
	for k, vv := range r.Header {
		if strings.EqualFold(k, "Host") {
			continue
		}
		for _, v := range vv {
			req.Header.Add(k, v)
		}
	}
	resp, err := h.client.Do(req)
	if err != nil {
		h.stats.AddError(err.Error())
		http.Error(w, "upstream error: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	// copy status and headers, but modify Www-Authenticate for token proxy
	for k, vv := range resp.Header {
		for _, v := range vv {
			if strings.EqualFold(k, "Www-Authenticate") && resp.StatusCode == 401 {
				// 修改认证头，将realm改为本地Token服务
				modifiedAuth := h.modifyWwwAuthenticate(v, r.Host)
				w.Header().Add(k, modifiedAuth)
			} else {
				w.Header().Add(k, v)
			}
		}
	}
	w.WriteHeader(resp.StatusCode)
	h.ioCopy(w, resp.Body)
}

// modifyWwwAuthenticate 修改认证头
func (h *Handler) modifyWwwAuthenticate(authHeader, host string) string {
	// 将上游的认证realm替换为本地token服务
	// 例如: Bearer realm="https://auth.docker.io/token" -> Bearer realm="http://localhost:5443/v2/auth"
	if strings.Contains(authHeader, "Bearer") {
		// 简化处理：直接替换realm部分
		return fmt.Sprintf(`Bearer realm="http://%s/v2/auth",service="registry.docker.io"`, host)
	}
	return authHeader
}

// handleAuth 处理认证请求
func (h *Handler) handleAuth(w http.ResponseWriter, r *http.Request) {
	service := r.URL.Query().Get("service")
	scope := r.URL.Query().Get("scope")

	if service == "" || scope == "" {
		http.Error(w, "missing service or scope parameter", http.StatusBadRequest)
		return
	}

	// 创建缓存键
	cacheKey := fmt.Sprintf("%s:%s", service, scope)

	// 检查缓存
	if token, found := h.tokenCache.Get(cacheKey); found {
		response := map[string]interface{}{
			"token":        token,
			"access_token": token,
			"expires_in":   3600,
			"issued_at":    time.Now().Format(time.RFC3339),
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(response)
		return
	}

	// 获取上游token
	tokenURL, upstreamService, err := h.getUpstreamTokenURLAndService(r.Context())
	if err != nil {
		// 如果上游不需要认证，返回一个简单的token
		h.stats.AddError(err.Error())
		response := map[string]interface{}{
			"token":        "no-auth-required",
			"access_token": "no-auth-required",
			"expires_in":   3600,
			"issued_at":    time.Now().Format(time.RFC3339),
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(response)
		return
	}

	// 构建token请求URL，使用上游要求的service参数
	tokenReqURL := fmt.Sprintf("%s?service=%s&scope=%s", tokenURL,
		url.QueryEscape(upstreamService), url.QueryEscape(scope))

	// 请求上游token
	tokenReq, err := http.NewRequestWithContext(r.Context(), "GET", tokenReqURL, nil)
	if err != nil {
		h.stats.AddError(err.Error())
		// 提供fallback token
		response := map[string]interface{}{
			"token":        "fallback-token",
			"access_token": "fallback-token",
			"expires_in":   3600,
			"issued_at":    time.Now().Format(time.RFC3339),
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(response)
		return
	}

	tokenResp, err := h.client.Do(tokenReq)
	if err != nil {
		h.stats.AddError(err.Error())
		// 提供fallback token
		response := map[string]interface{}{
			"token":        "fallback-token",
			"access_token": "fallback-token",
			"expires_in":   3600,
			"issued_at":    time.Now().Format(time.RFC3339),
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(response)
		return
	}
	defer tokenResp.Body.Close()

	if tokenResp.StatusCode != http.StatusOK {
		h.stats.AddError(fmt.Sprintf("upstream token request failed: %d", tokenResp.StatusCode))
		// 提供fallback token
		response := map[string]interface{}{
			"token":        "fallback-token",
			"access_token": "fallback-token",
			"expires_in":   3600,
			"issued_at":    time.Now().Format(time.RFC3339),
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(response)
		return
	}

	// 解析token响应
	var tokenData map[string]interface{}
	if err := json.NewDecoder(tokenResp.Body).Decode(&tokenData); err != nil {
		h.stats.AddError(err.Error())
		http.Error(w, "failed to decode token response: "+err.Error(), http.StatusInternalServerError)
		return
	}

	// 缓存token
	if token, ok := tokenData["token"].(string); ok {
		if expiresIn, ok := tokenData["expires_in"].(float64); ok {
			h.tokenCache.Set(cacheKey, token, scope, int(expiresIn))
		} else {
			h.tokenCache.Set(cacheKey, token, scope, 3600) // 默认1小时
		}
	}

	// 返回token
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(tokenData)
}

// getUpstreamTokenURL 获取上游token URL
func (h *Handler) getUpstreamTokenURLAndService(ctx context.Context) (string, string, error) {
	upstreamURL := h.base + "/v2/"

	req, err := http.NewRequestWithContext(ctx, "GET", upstreamURL, nil)
	if err != nil {
		return "", "", err
	}

	resp, err := h.client.Do(req)
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusUnauthorized {
		authHeader := resp.Header.Get("Www-Authenticate")

		realm := h.parseRealmFromWwwAuthenticate(authHeader)
		service := h.parseServiceFromWwwAuthenticate(authHeader)

		if realm == "" || service == "" {
			return "", "", fmt.Errorf("failed to parse realm or service from Www-Authenticate header")
		}
		return realm, service, nil
	}

	return "", "", fmt.Errorf("unexpected status code: %d", resp.StatusCode)
}

// parseRealmFromWwwAuthenticate 从认证头中解析realm
func (h *Handler) parseRealmFromWwwAuthenticate(header string) string {
	re := regexp.MustCompile(`realm="([^"]+)"`)
	matches := re.FindStringSubmatch(header)
	if len(matches) > 1 {
		return matches[1]
	}
	return ""
}

func (h *Handler) parseServiceFromWwwAuthenticate(header string) string {
	re := regexp.MustCompile(`service="([^"]+)"`)
	matches := re.FindStringSubmatch(header)
	if len(matches) > 1 {
		return matches[1]
	}
	return ""
}

// ioCopy 高效复制数据
func (h *Handler) ioCopy(w http.ResponseWriter, body io.Reader) {
	buf := make([]byte, 32*1024)
	for {
		n, err := body.Read(buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}
