package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/oopsunix/ferry/frontend"
	"github.com/oopsunix/ferry/internal/monitoring"
	"github.com/oopsunix/ferry/internal/registry/service"
)

// AdminHandler 管理端处理器
type AdminHandler struct {
	baseMirror     string
	listenAddr     string
	dockerServices map[string]*service.DockerService
}

func NewAdminHandler(base, listenAddr string, dockerServices map[string]*service.DockerService) *AdminHandler {
	return &AdminHandler{
		baseMirror:     base,
		listenAddr:     listenAddr,
		dockerServices: dockerServices,
	}
}

// SetupAdminRoutes 设置管理端路由
func (h *AdminHandler) SetupAdminRoutes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/", h.handleRoot)       // 根路径显示监控 UI
	mux.HandleFunc("/stats", h.handleStats) // 统计 API
	mux.Handle("/metrics", monitoring.Handler())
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
	allModules := make(map[string]interface{})

	var totalActiveWorkers int
	var totalCurrentSpeed float64
	var totalBytes int64
	var totalGlobalCurrentSpeed float64
	var totalGlobalBytes int64

	// 1. 遍历并注入所有并发下载引擎的详细统计
	for _, svc := range h.dockerServices {
		if svc == nil {
			continue
		}
		engineStats := svc.GetEngineStats()
		if engineStats == nil {
			continue
		}

		// 提取并合并模块信息 (使用追加模式避免覆盖)
		if modules, ok := engineStats["modules"].(map[string][]map[string]interface{}); ok {
			for name, mod := range modules {
				if existing, exists := allModules[name].([]map[string]interface{}); exists {
					allModules[name] = append(existing, mod...)
				} else {
					allModules[name] = mod
				}
			}
		}

		// 累加并提取全局统计指标
		if total, ok := engineStats["total"].(map[string]interface{}); ok {
			// active_workers/current_speed/total_bytes 可能是 int64 或 int32 (atomic.Load 返回值)
			if v, ok := total["active_workers"].(int64); ok {
				totalActiveWorkers += int(v)
			} else if v, ok := total["active_workers"].(int32); ok {
				totalActiveWorkers += int(v)
			} else if v, ok := total["active_workers"].(int); ok {
				totalActiveWorkers += v
			} else if v, ok := total["active_workers"].(float64); ok {
				totalActiveWorkers += int(v)
			}

			if v, ok := total["current_speed"].(int64); ok {
				totalCurrentSpeed += float64(v)
			} else if v, ok := total["current_speed"].(float64); ok {
				totalCurrentSpeed += v
			}

			if v, ok := total["total_bytes"].(int64); ok {
				totalBytes += v
			} else if v, ok := total["total_bytes"].(float64); ok {
				totalBytes += int64(v)
			}
			
			// 全局统计（如果多个 Service 共享一个全局 Engine，累加可能有误，但目前设计是独立的）
			// 这里我们取最大值作为全局趋势参考，或者取其中一个，因为 global 是所有引擎共享的
			if v, ok := total["global_current_speed"].(int64); ok {
				if float64(v) > totalGlobalCurrentSpeed { totalGlobalCurrentSpeed = float64(v) }
			} else if v, ok := total["global_current_speed"].(float64); ok {
				if v > totalGlobalCurrentSpeed { totalGlobalCurrentSpeed = v }
			}

			if v, ok := total["global_total_bytes"].(int64); ok {
				if v > totalGlobalBytes { totalGlobalBytes = v }
			} else if v, ok := total["global_total_bytes"].(float64); ok {
				if int64(v) > totalGlobalBytes { totalGlobalBytes = int64(v) }
			}
		}
	}

	response["modules"] = allModules
	response["active_workers"] = totalActiveWorkers
	response["current_speed"] = totalCurrentSpeed
	response["total_bytes"] = totalBytes
	response["global_current_speed"] = totalGlobalCurrentSpeed
	response["global_total_bytes"] = totalGlobalBytes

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
