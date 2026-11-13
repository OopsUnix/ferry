// handler.go 实现了 Docker V2 API 的 HTTP 处理器，负责处理认证路由和镜像代理/加速路由。

package api

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/oopsunix/ferry/internal/registry/client"
	"github.com/oopsunix/ferry/internal/registry/model"
	"github.com/oopsunix/ferry/internal/registry/service"
	ulog "github.com/oopsunix/ferry/internal/utils"
)

// Handler 服务处理器
type Handler struct {
	client         *client.Client
	BaseURL        string
	accel          bool
	dockerSvc      *service.DockerService
	dockerServices map[string]*service.DockerService
	IsHTTPS        bool
}

func NewHandler(c *client.Client, base string, accel bool, ds *service.DockerService) *Handler {
	return &Handler{
		client:    c,
		BaseURL:   base,
		accel:     accel,
		dockerSvc: ds,
	}
}

func (h *Handler) SetDockerServices(svcs map[string]*service.DockerService) {
	h.dockerServices = svcs
}

func (h *Handler) GetDockerService() *service.DockerService {
	return h.dockerSvc
}

func (h *Handler) SetupRoutes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/auth", h.handleAuth)
	mux.HandleFunc("/", h.handleV2)
	return mux
}

// parseRegistryAndRepo 从路径中解析出 Registry 和 Repository
// 路径格式可能是:
// 1. /v2/library/alpine/manifests/latest (默认 docker.io)
// 2. /v2/ghcr.io/linuxserver/nginx/manifests/latest (明确指定 ghcr.io)
func (h *Handler) parseRegistryAndRepo(path string) (registry, repo, remainder string) {
	p := strings.TrimPrefix(path, "/v2/")
	parts := strings.Split(p, "/")

	if len(parts) > 0 && strings.Contains(parts[0], ".") {
		// 第一段包含点，认为是域名 (Registry)
		registry = parts[0]
		// 寻找 blobs 或 manifests 的位置来切分 repo 和 remainder
		for i, part := range parts[1:] {
			if part == "blobs" || part == "manifests" || part == "tags" {
				repo = strings.Join(parts[1:i+1], "/")
				remainder = strings.Join(parts[i+1:], "/")
				return
			}
		}
		repo = strings.Join(parts[1:], "/")
		return
	}

	// 默认为 docker.io
	registry = "docker.io"
	for i, part := range parts {
		if part == "blobs" || part == "manifests" || part == "tags" {
			repo = strings.Join(parts[:i], "/")
			remainder = strings.Join(parts[i:], "/")
			return
		}
	}
	repo = p
	return
}

func (h *Handler) handleV2(w http.ResponseWriter, r *http.Request) {
	// 1. 处理根路径探测 (Auth Termination 入口)
	if r.URL.Path == "/v2/" {
		w.Header().Set("Docker-Distribution-Api-Version", "registry/2.0")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, "{}")
		return
	}
	if r.URL.Path == "/v2" {
		w.Header().Set("Docker-Distribution-Api-Version", "registry/2.0")
		w.Header().Set("Location", "/v2/")
		w.WriteHeader(http.StatusMovedPermanently)
		fmt.Fprint(w, "<a href=\"/v2/\">Moved Permanently</a>.\n")
		return
	}

	if strings.HasSuffix(r.URL.Path, "/auth") {
		h.handleAuth(w, r)
		return
	}

	regName, repo, _ := h.parseRegistryAndRepo(r.URL.Path)

	// 根据解析出的 Registry 选取对应的服务实例
	ds := h.dockerSvc
	if h.dockerServices != nil {
		if specificDS, ok := h.dockerServices[regName]; ok {
			ds = specificDS
		}
	}

	// 清单加速：镜像源优先直出，失败才回退代理回源
	isManifest := (r.Method == http.MethodGet || r.Method == http.MethodHead) && strings.Contains(r.URL.Path, "/manifests/")
	manifestRef := ""
	if isManifest {
		if parts := strings.SplitN(r.URL.Path, "/manifests/", 2); len(parts) >= 2 {
			manifestRef = parts[1]
		}
	}
	if isManifest && h.accel && ds != nil && manifestRef != "" {
		body, ctype, digest, err := ds.GetManifestContent(r.Context(), repo, manifestRef, r.Header.Get("Accept"))
		if err == nil {
			if ctype != "" {
				w.Header().Set("Content-Type", ctype)
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(body)))
			if digest != "" {
				w.Header().Set("Docker-Content-Digest", digest)
			}
			w.Header().Set("Docker-Distribution-Api-Version", "registry/2.0")
			w.WriteHeader(http.StatusOK)
			if r.Method == http.MethodGet {
				w.Write(body)
			}
			ulog.Infof("[%s] manifest 直出镜像源: %s:%s (%s, %dB, %s)", regName, repo, manifestRef, ctype, len(body), digest)
			return
		}
		ulog.Warnf("[%s] manifest 镜像源直出失败，回退代理回源 (%s:%s): %v", regName, repo, manifestRef, err)
	}

	// 加速下载逻辑
	if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/blobs/") && h.accel && ds != nil {
		if idx := strings.Index(r.URL.Path, "/blobs/"); idx > 0 {
			digest := strings.TrimPrefix(r.URL.Path[idx+len("/blobs/"):], "/")
			start, end, isRange, wellFormed := parseByteRange(r.Header.Get("Range"))
			if !isRange || wellFormed { // 多段/畸形 Range 交由代理回源
				dp := ds.GetResourceProvider(repo)
				meta, err := dp.GetMetadata(r.Context(), digest)
				if err == nil {
					if !isRange {
						// 设置响应头
						w.Header().Set("Content-Length", fmt.Sprintf("%d", meta.Size))
						w.Header().Set("Content-Type", "application/octet-stream")
						w.Header().Set("Docker-Content-Digest", digest)
						w.Header().Set("Accept-Ranges", "bytes")
						w.WriteHeader(http.StatusOK)

						req := model.DownloadRequest{Repository: repo, Digest: digest}
						if err := ds.DownloadBlobStreaming(r.Context(), req, w); err != nil {
							ulog.Errorf("[%s] 加速流式下载失败 (%s): %v", regName, digest[:12], err)
						}
						return
					}

					// Range 请求: 折算为绝对字节区间后走区间加速
					start, end, ok := resolveByteRange(start, end, meta.Size)
					if !ok {
						w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", meta.Size))
						http.Error(w, "requested range not satisfiable", http.StatusRequestedRangeNotSatisfiable)
						return
					}
					w.Header().Set("Content-Length", fmt.Sprintf("%d", end-start+1))
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, meta.Size))
					w.Header().Set("Content-Type", "application/octet-stream")
					w.Header().Set("Docker-Content-Digest", digest)
					w.Header().Set("Accept-Ranges", "bytes")
					w.WriteHeader(http.StatusPartialContent)

					req := model.DownloadRequest{Repository: repo, Digest: digest}
					if err := ds.DownloadBlobRange(r.Context(), req, w, start, end); err != nil {
						ulog.Errorf("[%s] 区间加速下载失败 (%s): %v", regName, digest[:12], err)
					}
					return
				}
				ulog.Warnf("[%s] 获取元数据失败，回退到代理模式: %v", regName, err)
			}
		}
	}

	// Proxy fallback 动态回源
	targetReg := regName
	if targetReg == "docker.io" {
		targetReg = "registry-1.docker.io"
	}

	// 构建真实的 V2 请求路径（移除路径中的 Registry 前缀）
	v2Path := r.URL.Path
	if regName != "docker.io" && strings.HasPrefix(v2Path, "/v2/"+regName+"/") {
		v2Path = "/v2/" + strings.TrimPrefix(v2Path, "/v2/"+regName+"/")
	}

	upstream := fmt.Sprintf("https://%s%s", targetReg, v2Path)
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

	// 使用带透明认证的请求方法
	resp, err := h.client.DoWithAuth(r.Context(), req, repo)
	if err != nil {
		ulog.Errorf("[%s] 代理回源失败 (%s %s): %v", regName, r.Method, r.URL.Path, err)
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	for k, vv := range resp.Header {
		for _, v := range vv {
			if strings.EqualFold(k, "Www-Authenticate") && resp.StatusCode == 401 {
				w.Header().Add(k, h.modifyWwwAuthenticate(v, r.Host, regName))
			} else {
				w.Header().Add(k, v)
			}
		}
	}
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
}

func (h *Handler) modifyWwwAuthenticate(authHeader, host, registry string) string {
	if strings.Contains(authHeader, "Bearer") {
		scheme := "http"
		if h.IsHTTPS {
			scheme = "https"
		}

		// 提取上游的 service 名称，如果没找到则使用解析出的 registry
		serviceName := registry
		if registry == "docker.io" {
			serviceName = "registry.docker.io"
		}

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

	// 统一识别 Registry 标识 (目前默认为 docker.io，后续支持 ghcr.io)
	registry := "docker.io"
	if strings.Contains(serviceName, "ghcr.io") {
		registry = "ghcr.io"
	}

	key := h.client.AuthManager.GetTokenKey(registry, serviceName, scope)
	if t, ok := h.client.AuthManager.GetCachedToken(key); ok {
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
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{"token": token, "access_token": token, "expires_in": 3600})
		return
	}
	w.WriteHeader(http.StatusUnauthorized)
}

// parseByteRange 解析单段 Range 头（bytes=a-b / bytes=a- / bytes=-n）
// isRange=false 表示非 Range 请求；wellFormed=false 表示多段或语法畸形（交由代理回源）
// 后缀语义（bytes=-n）以 start<0 返回，由 resolveByteRange 结合文件大小折算
func parseByteRange(h string) (start, end int64, isRange, wellFormed bool) {
	if h == "" {
		return 0, 0, false, false
	}
	if !strings.HasPrefix(h, "bytes=") {
		return 0, 0, true, false
	}
	spec := strings.TrimPrefix(h, "bytes=")
	if strings.Contains(spec, ",") {
		return 0, 0, true, false // 多段 Range 不支持
	}
	dash := strings.Index(spec, "-")
	if dash < 0 {
		return 0, 0, true, false
	}
	s := strings.TrimSpace(spec[:dash])
	e := strings.TrimSpace(spec[dash+1:])
	if s == "" && e == "" {
		return 0, 0, true, false
	}
	if s == "" { // 后缀: 最后 n 字节 (n<=0 视为畸形, 交由代理回源)
		n, err := strconv.ParseInt(e, 10, 64)
		if err != nil || n <= 0 {
			return 0, 0, true, false
		}
		return -n, -1, true, true
	}
	start64, err := strconv.ParseInt(s, 10, 64)
	if err != nil || start64 < 0 {
		return 0, 0, true, false
	}
	if e == "" {
		return start64, -1, true, true
	}
	end64, err := strconv.ParseInt(e, 10, 64)
	if err != nil || end64 < start64 {
		return 0, 0, true, false
	}
	return start64, end64, true, true
}

// resolveByteRange 将 Range 语义折算为绝对字节区间（含端点），ok=false 表示不可满足（416）
func resolveByteRange(start, end, size int64) (int64, int64, bool) {
	if start < 0 { // 后缀: 最后 -start 字节
		n := -start
		if n <= 0 || size <= 0 {
			return 0, 0, false
		}
		if n > size {
			n = size
		}
		return size - n, size - 1, true
	}
	if start >= size {
		return 0, 0, false
	}
	if end < 0 || end >= size {
		end = size - 1
	}
	if start > end {
		return 0, 0, false
	}
	return start, end, true
}
