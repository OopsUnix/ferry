// prometheus_test.go 验证 Prometheus 指标埋点的正确性与 /metrics 端点响应延迟 (<50ms)。

package monitoring

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestPrometheusMetricsAccuracy 验证各指标输出数值与标签准确
func TestPrometheusMetricsAccuracy(t *testing.T) {
	ObserveDownload(true, time.Second, 1000)
	ObserveDownload(true, 2*time.Second, 2000)
	ObserveDownload(false, 500*time.Millisecond, 0)
	IncCacheHits()
	IncCacheHits()
	IncCacheMisses()
	SetCacheMetrics(1234567, 9)
	ObserveMirrorRequest("http://mirror-a.test", true, 100*time.Millisecond)
	ObserveMirrorRequest("http://mirror-a.test", true, 200*time.Millisecond)
	ObserveMirrorRequest("http://mirror-a.test", false, 0)
	ObserveMirrorRequest("http://mirror-b.test", false, 0)
	SetCircuitBreakerStatus("http://mirror-b.test", BreakerOpen)
	SetConnPoolMetrics("http://mirror-a.test", 50, 10, 40)

	w := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/metrics", nil)
	Handler().ServeHTTP(w, req)

	if w.Code != 200 {
		t.Fatalf("/metrics 返回状态码 %d", w.Code)
	}
	body := w.Body.String()

	expectations := []string{
		`hubps_downloads_total{status="success"} 2`,
		`hubps_downloads_total{status="failure"} 1`,
		`hubps_download_bytes_total 3000`,
		`hubps_cache_hits_total 2`,
		`hubps_cache_misses_total 1`,
		`hubps_cache_size_bytes 1.234567e+06`,
		`hubps_cache_files_total 9`,
		`hubps_mirror_requests_total{mirror="http://mirror-a.test",status="success"} 2`,
		`hubps_mirror_requests_total{mirror="http://mirror-a.test",status="failure"} 1`,
		`hubps_mirror_failures_total{mirror="http://mirror-b.test"} 1`,
		`hubps_circuit_breaker_status{mirror="http://mirror-b.test"} 1`,
		`hubps_connection_pool_size{mirror="http://mirror-a.test"} 50`,
		`hubps_connection_pool_active{mirror="http://mirror-a.test"} 10`,
		`hubps_connection_pool_available{mirror="http://mirror-a.test"} 40`,
	}
	for _, exp := range expectations {
		if !strings.Contains(body, exp) {
			t.Errorf("/metrics 输出缺少指标: %s", exp)
		}
	}

	// 耗时直方图应有观测样本
	if !strings.Contains(body, "hubps_download_duration_seconds_bucket") {
		t.Error("缺少下载耗时直方图指标 hubps_download_duration_seconds_bucket")
	}
}

// TestPrometheusScrapeLatency 验证指标暴露接口响应时间 < 50ms
func TestPrometheusScrapeLatency(t *testing.T) {
	h := Handler()

	// 预热 (首次抓取触发采集器惰性初始化)
	for i := 0; i < 3; i++ {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	}

	var maxElapsed time.Duration
	for i := 0; i < 50; i++ {
		w := httptest.NewRecorder()
		start := time.Now()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
		elapsed := time.Since(start)
		if elapsed > maxElapsed {
			maxElapsed = elapsed
		}
		if w.Code != 200 {
			t.Fatalf("第 %d 次抓取返回 %d", i, w.Code)
		}
	}
	if maxElapsed > 50*time.Millisecond {
		t.Errorf("/metrics 最大响应时间 %.2fms 超出 50ms 验收标准", float64(maxElapsed.Microseconds())/1000)
	}
	t.Logf("/metrics 50 次抓取最大响应时间: %.2fms", float64(maxElapsed.Microseconds())/1000)
}
