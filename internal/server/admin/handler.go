package admin

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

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
	mux.HandleFunc("/", h.handleRoot)
	mux.HandleFunc("/stats", h.handleStats)
	mux.HandleFunc("/health", h.handleHealth)
	mux.HandleFunc("/multi-mirror-stats", h.handleMultiMirrorStats)
	mux.HandleFunc("/monitor", h.handleMonitorPage)
	return mux
}

// handleRoot 处理根路径
func (h *Handler) handleRoot(w http.ResponseWriter, r *http.Request) {
	fmt.Fprintf(w, "hubps-downloader admin\nbase mirror: %s\nlisten: %s\nnow: %s\n",
		h.base, h.listenAddr, time.Now().Format(time.RFC3339))
}

// handleStats 处理统计信息
func (h *Handler) handleStats(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	jsonData, err := h.stats.JSON()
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

// handleMultiMirrorStats 处理多镜源统计信息
func (h *Handler) handleMultiMirrorStats(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	if h.multiMirrorSvc == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprintf(w, `{"error":"多镜源服务未启用","timestamp":"%s"}`,
			time.Now().Format(time.RFC3339))
		return
	}

	// 获取详细统计信息
	detailedStats := h.multiMirrorSvc.GetDetailedStats()
	detailedStats["timestamp"] = time.Now().Format(time.RFC3339)
	detailedStats["status"] = "active"

	// 序列化为JSON
	jsonData, err := json.MarshalIndent(detailedStats, "", "  ")
	if err != nil {
		http.Error(w, "Failed to generate multi-mirror stats JSON", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
	w.Write(jsonData)
}

// handleMonitorPage 处理监控页面请求
func (h *Handler) handleMonitorPage(w http.ResponseWriter, r *http.Request) {
	// 获取项目根目录
	workDir, err := os.Getwd()
	if err != nil {
		http.Error(w, "无法获取工作目录", http.StatusInternalServerError)
		return
	}

	// 构建监控页面文件路径
	htmlPath := filepath.Join(workDir, "web", "multi-mirror-stats.html")

	// 检查文件是否存在
	if _, err := os.Stat(htmlPath); os.IsNotExist(err) {
		http.Error(w, "监控页面文件不存在", http.StatusNotFound)
		return
	}

	// 设置响应头
	w.Header().Set("Content-Type", "text/html; charset=utf-8")

	// 提供静态文件服务
	http.ServeFile(w, r, htmlPath)
}
