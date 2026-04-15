package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"docker-relay-service/frontend"
	"docker-relay-service/internal/monitoring"
	"docker-relay-service/internal/registry/service"
)

// AdminHandler 管理端处理器
type AdminHandler struct {
	stats      *monitoring.StatsCollector
	baseMirror string
	listenAddr string
	dockerSvc  *service.DockerService
}

func NewAdminHandler(stats *monitoring.StatsCollector, base, listenAddr string, dockerSvc *service.DockerService) *AdminHandler {
	return &AdminHandler{
		stats:      stats,
		baseMirror: base,
		listenAddr: listenAddr,
		dockerSvc:  dockerSvc,
	}
}

// SetupAdminRoutes 设置管理端路由
func (h *AdminHandler) SetupAdminRoutes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/", h.handleRoot)       // 根路径显示监控 UI
	mux.HandleFunc("/stats", h.handleStats) // 统计 API
	mux.HandleFunc("/health", h.handleHealth)
	return mux
}

// handleRoot 处理根路径，渲染嵌入的监控页面
func (h *AdminHandler) handleRoot(w http.ResponseWriter, r *http.Request) {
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
func (h *AdminHandler) handleStats(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	var response map[string]interface{}
	// 如果需要详细统计，可以通过 dockerSvc 获取
	if h.dockerSvc != nil {
		// 目前简化为返回基础状态，后续可扩展 GetDetailedStats
		response = make(map[string]interface{})
		response["status"] = "active"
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
func (h *AdminHandler) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, `{"status":"ok","timestamp":"%s","base_mirror":"%s"}`,
		time.Now().Format(time.RFC3339), h.baseMirror)
}
