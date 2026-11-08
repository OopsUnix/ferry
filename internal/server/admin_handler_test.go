// admin_handler_test.go 验证统计接口与 /metrics 端点:
// JSON 格式正确、包含关键性能指标、数据实时更新、响应时间 < 100ms。

package server

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/oopsunix/ferry/internal/config"
	"github.com/oopsunix/ferry/internal/registry/service"
)

func newTestDockerService(t *testing.T, cacheDir string) *service.DockerService {
	t.Helper()
	ds, err := service.NewDockerService(&service.DockerConfig{
		Registry:         "test.local",
		MirrorURLs:       []string{"http://mirror-a.test", "http://mirror-b.test"},
		MaxConnPerMirror: 2,
		CacheDir:         cacheDir,
		CacheMaxSizeGB:   1,
		CacheEnabled:     true,
		Engine:           config.EngineConfig{MaxConcurrency: 8, SliceSizeKB: 4096},
	})
	if err != nil {
		t.Fatalf("创建测试 DockerService 失败: %v", err)
	}
	return ds
}

// TestStatsEndpoint 验证 /stats 接口的 JSON 结构、实时性与响应延迟
func TestStatsEndpoint(t *testing.T) {
	ds := newTestDockerService(t, t.TempDir())

	// 注入两个镜源的表现数据，模拟运行态
	ds.ReportMirrorPerformance("http://mirror-a.test", 10<<20, 200*time.Millisecond, true, "")
	ds.ReportMirrorPerformance("http://mirror-b.test", 5<<20, 300*time.Millisecond, false, "")

	handler := NewAdminHandler("http://mirror-a.test", "127.0.0.1:0",
		map[string]*service.DockerService{"test.local": ds})
	ts := httptest.NewServer(handler.SetupAdminRoutes())
	defer ts.Close()

	// 1. JSON 格式与关键指标
	resp, err := http.Get(ts.URL + "/stats")
	if err != nil {
		t.Fatalf("请求 /stats 失败: %v", err)
	}
	defer resp.Body.Close()

	if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type 应为 application/json, 实际: %s", ct)
	}

	var payload map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatalf("/stats 返回的不是合法 JSON: %v", err)
	}

	for _, key := range []string{"modules", "active_workers", "current_speed", "total_bytes",
		"global_current_speed", "global_total_bytes", "timestamp"} {
		if _, ok := payload[key]; !ok {
			t.Errorf("/stats 缺少关键指标字段: %s", key)
		}
	}

	// 注入的镜源数据应出现在 modules 中
	modules, _ := payload["modules"].(map[string]interface{})
	if len(modules) == 0 {
		t.Error("/stats 应包含注入的镜源模块数据")
	}
	raw, _ := json.Marshal(payload)
	if !strings.Contains(string(raw), `"url":"http://mirror-a.test"`) {
		t.Errorf("/stats 未包含注入的镜源 URL, 实际: %s", string(raw))
	}
	if !strings.Contains(string(raw), `"status":"available"`) {
		t.Error("/stats 未包含镜源状态字段")
	}

	// 2. 数据实时更新: 再次上报后统计应反映新数据
	ds.ReportMirrorPerformance("http://mirror-c.test", 1<<20, 100*time.Millisecond, true, "")
	resp2, err := http.Get(ts.URL + "/stats")
	if err != nil {
		t.Fatalf("第二次请求 /stats 失败: %v", err)
	}
	defer resp2.Body.Close()
	var payload2 map[string]interface{}
	json.NewDecoder(resp2.Body).Decode(&payload2)
	raw2, _ := json.Marshal(payload2)
	if !strings.Contains(string(raw2), "http://mirror-c.test") {
		t.Error("上报新镜源后 /stats 应实时反映新数据")
	}

	// 3. 响应时间 < 100ms
	var maxElapsed time.Duration
	for i := 0; i < 20; i++ {
		start := time.Now()
		r, err := http.Get(ts.URL + "/stats")
		if err != nil {
			t.Fatalf("第 %d 次请求失败: %v", i, err)
		}
		r.Body.Close()
		if elapsed := time.Since(start); elapsed > maxElapsed {
			maxElapsed = elapsed
		}
	}
	if maxElapsed > 100*time.Millisecond {
		t.Errorf("/stats 最大响应时间 %v 超出 100ms 验收标准", maxElapsed)
	}
	t.Logf("/stats 20 次请求最大响应时间: %.2fms", float64(maxElapsed.Microseconds())/1000)
}

// TestMetricsEndpoint 验证 /metrics 挂载在管理路由上可用
func TestMetricsEndpoint(t *testing.T) {
	ds := newTestDockerService(t, t.TempDir())
	handler := NewAdminHandler("http://mirror-a.test", "127.0.0.1:0",
		map[string]*service.DockerService{"test.local": ds})
	ts := httptest.NewServer(handler.SetupAdminRoutes())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatalf("请求 /metrics 失败: %v", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("读取 /metrics 响应失败: %v", err)
	}
	if resp.StatusCode != 200 || !strings.Contains(string(body), "hubps_") {
		t.Errorf("/metrics 应返回 200 且包含 hubps_ 指标, 实际: %d", resp.StatusCode)
	}
}
