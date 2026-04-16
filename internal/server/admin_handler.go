package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"docker-relay-service/frontend"
	"docker-relay-service/internal/registry/service"
)

// AdminHandler 管理端处理器
type AdminHandler struct {
	baseMirror string
	listenAddr string
	dockerSvc  *service.DockerService
}

func NewAdminHandler(base, listenAddr string, dockerSvc *service.DockerService) *AdminHandler {
	return &AdminHandler{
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

	response := make(map[string]interface{})

	// 1. 注入通用并发下载引擎的详细统计
	if h.dockerSvc != nil {
		engineStats := h.dockerSvc.GetEngineStats()
		if engineStats != nil {
			// 提取模块信息
			if modules, ok := engineStats["modules"]; ok {
				response["modules"] = modules
			}

			// 提取并平铺全局统计指标
			if total, ok := engineStats["total"].(map[string]interface{}); ok {
				response["active_workers"] = total["active_workers"]
				response["current_speed"] = total["current_speed"]
				response["total_bytes"] = total["total_bytes"]
				response["global_current_speed"] = total["global_current_speed"]
				response["global_total_bytes"] = total["global_total_bytes"]
			}
		}
	}

	// 2. 补全基础字段
	response["timestamp"] = time.Now().Format(time.RFC3339)

	// 序列化为JSON
	jsonData, err := json.MarshalIndent(response, "", "  ")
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
