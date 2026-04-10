package admin

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"docker-relay-service/frontend"
	"docker-relay-service/internal/monitoring"
	"docker-relay-service/internal/registry"
)

// Handler 管理端处理器
type Handler struct {
	stats          *monitoring.StatsCollector
	base           string
	listenAddr     string
	multiMirrorSvc *registry.MultiMirrorService
}

// NewHandler 创建新的管理端处理器
func NewHandler(stats *monitoring.StatsCollector, base, listenAddr string, multiMirrorSvc *registry.MultiMirrorService) *Handler {
	return &Handler{
		stats:          stats,
		base:           base,
		listenAddr:     listenAddr,
		multiMirrorSvc: multiMirrorSvc,
	}
}

// SetupRoutes 设置管理端路由
func (h *Handler) SetupRoutes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/", h.handleRoot)       // 根路径显示监控 UI
	mux.HandleFunc("/stats", h.handleStats) // 统计 API
	mux.HandleFunc("/health", h.handleHealth)
	return mux
}

// handleRoot 处理根路径，渲染嵌入的监控页面
func (h *Handler) handleRoot(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	content, err := frontend.FS.ReadFile("dist/index.html")
	if err != nil {
		http.Error(w, "无法读取监控页面", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(content)
}

// handleStats 整合多镜源和基础服务的详细统计信息
func (h *Handler) handleStats(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	var response map[string]interface{}
	if h.multiMirrorSvc != nil {
		response = h.multiMirrorSvc.GetDetailedStats()
	} else {
		response = make(map[string]interface{})
	}

	response["timestamp"] = time.Now().Format(time.RFC3339)

	// 序列化为JSON
	jsonData, err := json.Marshal(response)
	if err != nil {
		http.Error(w, "Failed to generate stats JSON", http.StatusInternalServerError)
		return
	}
	w.Write(jsonData)
}

// handleHealth 处理健康检查
func (h *Handler) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, `{"status":"ok","timestamp":"%s","base_mirror":"%s"}`,
		time.Now().Format(time.RFC3339), h.base)
}
