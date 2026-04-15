// handler.go 实现了 Docker V2 API 的 HTTP 处理器，负责处理认证路由和镜像代理/加速路由。

package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"docker-relay-service/internal/config"
	"docker-relay-service/internal/monitoring"
	"docker-relay-service/internal/registry/client"
	"docker-relay-service/internal/registry/model"
	"docker-relay-service/internal/registry/service"
	ulog "docker-relay-service/internal/utils"
)

// Handler 服务处理器
type Handler struct {
	client         *client.Client
	BaseURL        string
	stats          *monitoring.StatsCollector
	accel          bool
	accConc        int
	accPart        int64
	tokenCache     *TokenCache
	dockerSvc *service.DockerService
	IsHTTPS        bool
}

func NewHandler(c *client.Client, base string, stats *monitoring.StatsCollector, accel bool, accConc int, accPart int64) *Handler {
	h := &Handler{
		client:     c,
		BaseURL:    base,
		stats:      stats,
		accel:      accel,
		accConc:    accConc,
		accPart:    accPart,
		tokenCache: NewTokenCache(),
	}
	h.initDockerService()
	return h
}

func (h *Handler) initDockerService() {
	cfg := config.GetGlobalConfig()
	var mirrors []string
	mirrorSet := make(map[string]struct{})

	if config.GlobalMirrorPool != nil {
		for _, m := range config.GlobalMirrorPool.GetMirrors() {
			if _, exists := mirrorSet[m]; !exists {
				mirrors = append(mirrors, m)
				mirrorSet[m] = struct{}{}
			}
		}
	} else if h.BaseURL != "" {
		mirrors = append(mirrors, h.BaseURL)
	}

	// 从 mirror 列表中找到 docker-registry 的特定探测配置
	mCfg := cfg.GetMirrorConfig("docker-registry")
	sentinel := "library/alpine:latest"
	probeDuration := 24
	if mCfg != nil {
		sentinel = mCfg.SentinelImage
		probeDuration = mCfg.InitialProbeDisabledDuration
	}

	dCfg := &service.DockerConfig{
		MirrorURLs:                   mirrors,
		MaxConnPerMirror:             h.accConc, // 使用 Dispatcher 传入的模块并发
		ChunkSize:                    h.accPart, // 使用 Dispatcher 传入的分片大小 (<=0 为自适应)
		CacheDir:                     cfg.Download.Cache.Dir,
		CacheMaxSizeGB:               cfg.Download.Cache.MaxSizeGB,
		CacheEnabled:                 cfg.Download.Cache.Enabled,
		BufferSize:                   1024 * 1024,
		SentinelImage:                sentinel,
		InitialProbeDisabledDuration: probeDuration,
		Engine:                       cfg.Download.Engine,
	}
	svc, err := service.NewDockerService(dCfg)
	if err == nil {
		h.dockerSvc = svc
	}
}

func (h *Handler) SetupRoutes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/auth", h.handleAuth)
	mux.HandleFunc("/", h.handleV2)
	return mux
}

func (h *Handler) GetDockerService() *service.DockerService {
	return h.dockerSvc
}

func (h *Handler) handleV2(w http.ResponseWriter, r *http.Request) {
	if strings.HasSuffix(r.URL.Path, "/auth") {
		h.handleAuth(w, r)
		return
	}

	// 捕获清单请求（HEAD 或 GET）并触发分析
	if (r.Method == http.MethodGet || r.Method == http.MethodHead) && strings.Contains(r.URL.Path, "/manifests/") {
		pathParts := strings.Split(strings.TrimPrefix(r.URL.Path, "/v2/"), "/manifests/")
		if len(pathParts) >= 2 {
			repo := pathParts[0]
			tag := pathParts[1]
			if h.dockerSvc != nil {
				// 异步分析，允许 HEAD 请求快速返回并由中间件记录日志
				go func(r, t string) {
					h.dockerSvc.AnalyzeImageInventory(context.Background(), r, t)
				}(repo, tag)
			}
		}
	}

	if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/blobs/") {
		p := strings.TrimPrefix(r.URL.Path, "/v2/")
		idx := strings.Index(p, "/blobs/")
		if idx > 0 {
			repo := p[:idx]
			digest := strings.TrimPrefix(p[idx+len("/blobs/"):], "/")
			if h.accel && r.Header.Get("Range") == "" && h.dockerSvc != nil {
				dp := h.dockerSvc.GetResourceProvider(repo)
				meta, err := dp.GetMetadata(r.Context(), digest)
				if err == nil {
					// 设置响应头
					w.Header().Set("Content-Length", fmt.Sprintf("%d", meta.Size))
					w.Header().Set("Content-Type", "application/octet-stream")
					w.Header().Set("Docker-Content-Digest", digest)
					w.Header().Set("Accept-Ranges", "bytes")
					w.WriteHeader(http.StatusOK)

					req := model.DownloadRequest{Repository: repo, Digest: digest}
					if err := h.dockerSvc.DownloadBlobStreaming(r.Context(), req, w); err != nil {
						ulog.Errorf("加速流式下载失败 (%s): %v", digest[:12], err)
					}
					return
				}
				ulog.Warnf("获取元数据失败，回退到代理模式: %v", err)
			}
		}
	}

	// Proxy fallback
	upstream := strings.TrimRight(h.BaseURL, "/") + r.URL.Path
	if r.URL.RawQuery != "" {
		upstream += "?" + r.URL.RawQuery
	}
	req, _ := http.NewRequestWithContext(r.Context(), r.Method, upstream, r.Body)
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
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	for k, vv := range resp.Header {
		for _, v := range vv {
			if strings.EqualFold(k, "Www-Authenticate") && resp.StatusCode == 401 {
				w.Header().Add(k, h.modifyWwwAuthenticate(v, r.Host))
			} else {
				w.Header().Add(k, v)
			}
		}
	}
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
}

func (h *Handler) modifyWwwAuthenticate(authHeader, host string) string {
	if strings.Contains(authHeader, "Bearer") {
		scheme := "http"
		if h.IsHTTPS {
			scheme = "https"
		}

		// 提取上游的 service 名称（如果有），否则默认使用 registry.docker.io
		serviceName := "registry.docker.io"
		re := `service="([^"]+)"`
		if matches := ulog.ParseFromHeader(authHeader, re); matches != "" {
			serviceName = matches
		}

		return fmt.Sprintf(`Bearer realm="%s://%s/v2/auth",service="%s"`, scheme, host, serviceName)
	}
	return authHeader
}

func (h *Handler) handleAuth(w http.ResponseWriter, r *http.Request) {
	serviceName := r.URL.Query().Get("service")
	scope := r.URL.Query().Get("scope")

	if serviceName == "" || scope == "" {
		http.Error(w, "missing params", http.StatusBadRequest)
		return
	}

	cacheKey := serviceName + ":" + scope
	if t, ok := h.tokenCache.Get(cacheKey); ok {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{"token": t, "access_token": t, "expires_in": 3600})
		return
	}

	// 这里的 repo 暂时留空，重点是通过 scope 获取 token
	token, err := h.client.EnsureToken(r.Context(), h.BaseURL, "", scope)
	if err != nil {
		ulog.Errorf("获取上游 Token 失败: %v", err)
		w.WriteHeader(http.StatusUnauthorized)
		return
	}

	if token != "" {
		h.tokenCache.Set(cacheKey, token, scope, 3600)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{"token": token, "access_token": token, "expires_in": 3600})
		return
	}
	w.WriteHeader(http.StatusUnauthorized)
}
