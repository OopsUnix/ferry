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
	IsHTTPS        bool // 新增：记录是否开启 HTTPS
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
		IsHTTPS:        false,
	}

	if err := handler.initMultiMirrorService(); err != nil {
		ulog.Warnf("多镜源服务初始化失败: %v", err)
	}

	return handler
}

// initMultiMirrorService 初始化多镜源服务
func (h *Handler) initMultiMirrorService() error {
	mirrorURLs, err := h.loadMirrorURLs()
	if err != nil {
		return err
	}

	if len(mirrorURLs) <= 1 {
		return fmt.Errorf("镜源数量不足")
	}

	cfg := config.GetGlobalConfig()
	multiMirrorConfig := &registry.MultiMirrorConfig{
		MirrorURLs:       mirrorURLs,
		MaxConnPerMirror: 4,
		ChunkSize:        h.accPart,
		MaxConcurrency:   len(mirrorURLs) * 4,
		CacheDir:         cfg.Download.Cache.Dir,
		CacheEnabled:     true,
		ConnectTimeout:   30 * time.Second,
		ReadTimeout:      60 * time.Second,
		MaxRetries:       3,
		RetryDelay:       1 * time.Second,
		BufferSize:       1024 * 1024,
		MaxMemoryUsage:   48 * 1024 * 1024,
	}

	svc, err := registry.NewMultiMirrorService(multiMirrorConfig)
	if err != nil {
		return err
	}

	h.multiMirrorSvc = svc
	h.useMultiMirror = true
	return nil
}

// loadMirrorURLs 加载镜源URL列表
func (h *Handler) loadMirrorURLs() ([]string, error) {
	var mirrorURLs []string
	if h.base != "" {
		mirrorURLs = append(mirrorURLs, h.base)
	}
	if config.GlobalMirrorPool != nil {
		mirrorURLs = append(mirrorURLs, config.GlobalMirrorPool.GetMirrors()...)
	}
	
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

// InjectMirrorStats 向多镜源服务注入初始性能统计数据
func (h *Handler) InjectMirrorStats(mirror string, duration time.Duration, success bool) {
	if h.useMultiMirror && h.multiMirrorSvc != nil {
		h.multiMirrorSvc.UpdateMirrorStats(mirror, duration, success)
	}
}

// SetupRoutes 设置服务路由
func (h *Handler) SetupRoutes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/auth", h.handleAuth)
	mux.HandleFunc("/", h.handleV2)
	return mux
}

func (h *Handler) GetMultiMirrorService() *registry.MultiMirrorService {
	return h.multiMirrorSvc
}

func (h *Handler) handleV2(w http.ResponseWriter, r *http.Request) {
	if strings.HasSuffix(r.URL.Path, "/auth") {
		h.handleAuth(w, r)
		return
	}

	if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/blobs/") {
		p := strings.TrimPrefix(r.URL.Path, "/v2/")
		idx := strings.Index(p, "/blobs/")
		if idx > 0 {
			repo := p[:idx]
			digest := strings.TrimPrefix(p[idx+len("/blobs/"):], "/")
			if h.accel && r.Header.Get("Range") == "" {
				hr, herr := h.client.HeadBlob(r.Context(), h.base, repo, digest)
				if herr != nil {
					http.Error(w, "upstream head error: "+herr.Error(), http.StatusBadGateway)
					return
				}
				size := hr.ContentLength
				for k, vv := range hr.Header {
					for _, v := range vv { w.Header().Add(k, v) }
				}
				if size > 0 { w.Header().Set("Content-Length", fmt.Sprintf("%d", size)) }
				w.Header().Set("Accept-Ranges", "bytes")
				w.WriteHeader(http.StatusOK)

				if h.useMultiMirror && h.multiMirrorSvc != nil {
					req := registry.DownloadRequest{Repository: repo, Digest: digest}
					startTime := time.Now()
					err := h.multiMirrorSvc.DownloadBlobStreaming(r.Context(), req, w)
					if err != nil {
						h.stats.AddError(err.Error())
						ulog.Errorf("流式下载失败: repo=%s digest=%s err=%v", repo, digest[7:19], err)
						return
					}

					duration := time.Since(startTime)
					speed := float64(size) / duration.Seconds() / (1024 * 1024)
					h.stats.AddDownloadWithStats(repo, digest, size, duration, speed, speed, false)
					
					ulog.Infof("下载任务完成: repo=%-20s digest=%-12s size=%-10s speed=%-10.2f duration=%s", 
						repo, digest[7:19], ulog.FormatBytes(size), speed, duration.Truncate(time.Millisecond))
					return
				}
			}
		}
	}

	// transparent proxy
	upstream := strings.TrimRight(h.base, "/") + r.URL.Path
	if r.URL.RawQuery != "" { upstream += "?" + r.URL.RawQuery }
	req, _ := http.NewRequestWithContext(r.Context(), r.Method, upstream, r.Body)
	for k, vv := range r.Header {
		if strings.EqualFold(k, "Host") { continue }
		for _, v := range vv { req.Header.Add(k, v) }
	}
	resp, err := h.client.Do(req)
	if err != nil {
		h.stats.AddError(err.Error())
		http.Error(w, "upstream error: "+err.Error(), http.StatusBadGateway)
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
	h.ioCopy(w, resp.Body)
}

func (h *Handler) modifyWwwAuthenticate(authHeader, host string) string {
	if strings.Contains(authHeader, "Bearer") {
		scheme := "http"
		if h.IsHTTPS { scheme = "https" }
		return fmt.Sprintf(`Bearer realm="%s://%s/v2/auth",service="registry.docker.io"`, scheme, host)
	}
	return authHeader
}

func (h *Handler) handleAuth(w http.ResponseWriter, r *http.Request) {
	service := r.URL.Query().Get("service")
	scope := r.URL.Query().Get("scope")
	if service == "" || scope == "" {
		http.Error(w, "missing params", http.StatusBadRequest)
		return
	}

	cacheKey := service + ":" + scope
	if token, found := h.tokenCache.Get(cacheKey); found {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{"token": token, "access_token": token, "expires_in": 3600})
		return
	}

	tokenURL, upstreamService, err := h.getUpstreamTokenURLAndService(r.Context())
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{"token": "no-auth", "access_token": "no-auth"})
		return
	}

	tokenReqURL := fmt.Sprintf("%s?service=%s&scope=%s", tokenURL, url.QueryEscape(upstreamService), url.QueryEscape(scope))
	tokenReq, _ := http.NewRequestWithContext(r.Context(), "GET", tokenReqURL, nil)
	tokenResp, err := h.client.Do(tokenReq)
	if err != nil {
		http.Error(w, "token error", http.StatusInternalServerError)
		return
	}
	defer tokenResp.Body.Close()

	var tokenData map[string]interface{}
	json.NewDecoder(tokenResp.Body).Decode(&tokenData)
	if token, ok := tokenData["token"].(string); ok {
		h.tokenCache.Set(cacheKey, token, scope, 3600)
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(tokenData)
}

func (h *Handler) getUpstreamTokenURLAndService(ctx context.Context) (string, string, error) {
	upstreamURL := h.base + "/v2/"
	req, _ := http.NewRequestWithContext(ctx, "GET", upstreamURL, nil)
	resp, err := h.client.Do(req)
	if err != nil { return "", "", err }
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusUnauthorized {
		authHeader := resp.Header.Get("Www-Authenticate")
		realm := h.parseFromHeader(authHeader, `realm="([^"]+)"`)
		service := h.parseFromHeader(authHeader, `service="([^"]+)"`)
		if realm == "" || service == "" { return "", "", fmt.Errorf("parse error") }
		return realm, service, nil
	}
	return "", "", fmt.Errorf("no auth required")
}

func (h *Handler) parseFromHeader(header, pattern string) string {
	re := regexp.MustCompile(pattern)
	matches := re.FindStringSubmatch(header)
	if len(matches) > 1 { return matches[1] }
	return ""
}

func (h *Handler) ioCopy(w http.ResponseWriter, body io.Reader) {
	buf := make([]byte, 32*1024)
	for {
		n, err := body.Read(buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil { return }
		}
		if err != nil { return }
	}
}
