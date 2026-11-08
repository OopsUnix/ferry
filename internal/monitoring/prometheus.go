// prometheus.go 提供 Prometheus 标准化监控指标的注册、埋点与 /metrics 暴露能力。

package monitoring

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// 下载相关指标
var (
	downloadsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "hubps_downloads_total",
			Help: "总下载任务次数 (按 status=success|failure 分类)",
		},
		[]string{"status"},
	)

	downloadBytesTotal = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "hubps_download_bytes_total",
			Help: "从上游镜像源累计下载的字节数",
		},
	)

	downloadDuration = prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "hubps_download_duration_seconds",
			Help:    "单 Blob 下载耗时分布",
			Buckets: []float64{0.1, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300},
		},
	)

	activeDownloads = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "hubps_active_downloads",
			Help: "当前活跃下载任务数",
		},
	)
)

// 缓存相关指标
var (
	cacheHitsTotal = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "hubps_cache_hits_total",
			Help: "缓存命中次数",
		},
	)

	cacheMissesTotal = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "hubps_cache_misses_total",
			Help: "缓存未命中次数",
		},
	)

	cacheSizeBytes = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "hubps_cache_size_bytes",
			Help: "缓存已使用字节数",
		},
	)

	cacheFilesTotal = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "hubps_cache_files_total",
			Help: "缓存文件条目数",
		},
	)
)

// 镜源相关指标
var (
	mirrorRequestsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "hubps_mirror_requests_total",
			Help: "每个镜像源的请求次数 (按 status=success|failure 分类)",
		},
		[]string{"mirror", "status"},
	)

	mirrorFailuresTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "hubps_mirror_failures_total",
			Help: "每个镜像源的失败次数",
		},
		[]string{"mirror"},
	)

	mirrorLatencySeconds = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "hubps_mirror_latency_seconds",
			Help: "每个镜像源的最近一次请求延迟 (指数加权移动平均值)",
		},
		[]string{"mirror"},
	)

	circuitBreakerStatus = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "hubps_circuit_breaker_status",
			Help: "镜像源熔断器状态: 1=open(冷却中), 0.5=half_open(受限), 0=closed(正常)",
		},
		[]string{"mirror"},
	)
)

// 连接池相关指标
var (
	connPoolSize = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "hubps_connection_pool_size",
			Help: "每个镜像源连接池总大小",
		},
		[]string{"mirror"},
	)

	connPoolActive = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "hubps_connection_pool_active",
			Help: "每个镜像源活跃连接数",
		},
		[]string{"mirror"},
	)

	connPoolAvailable = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "hubps_connection_pool_available",
			Help: "每个镜像源可用连接数",
		},
		[]string{"mirror"},
	)
)

func init() {
	prometheus.MustRegister(
		downloadsTotal,
		downloadBytesTotal,
		downloadDuration,
		activeDownloads,
		cacheHitsTotal,
		cacheMissesTotal,
		cacheSizeBytes,
		cacheFilesTotal,
		mirrorRequestsTotal,
		mirrorFailuresTotal,
		mirrorLatencySeconds,
		circuitBreakerStatus,
		connPoolSize,
		connPoolActive,
		connPoolAvailable,
	)
}

// Handler 返回 /metrics 端点的 HTTP 处理器
func Handler() http.Handler {
	return promhttp.Handler()
}

// ---------- 下载指标埋点 ----------

// IncActiveDownloads 活跃下载 +1，返回递减函数供 defer 调用
func IncActiveDownloads() func() {
	activeDownloads.Inc()
	return activeDownloads.Dec
}

// ObserveDownload 记录一次完整 Blob 下载的结果
func ObserveDownload(success bool, duration time.Duration, bytes int64) {
	status := "failure"
	if success {
		status = "success"
	}
	downloadsTotal.WithLabelValues(status).Inc()
	downloadDuration.Observe(duration.Seconds())
	if bytes > 0 {
		downloadBytesTotal.Add(float64(bytes))
	}
}

// AddDownloadBytes 累加从上游下载的字节数
func AddDownloadBytes(bytes int64) {
	if bytes > 0 {
		downloadBytesTotal.Add(float64(bytes))
	}
}

// ---------- 缓存指标埋点 ----------

// IncCacheHits 缓存命中 +1
func IncCacheHits() { cacheHitsTotal.Inc() }

// IncCacheMisses 缓存未命中 +1
func IncCacheMisses() { cacheMissesTotal.Inc() }

// SetCacheMetrics 设置缓存使用量快照 (字节数与文件条目数)
func SetCacheMetrics(sizeBytes int64, files int) {
	cacheSizeBytes.Set(float64(sizeBytes))
	cacheFilesTotal.Set(float64(files))
}

// ---------- 镜源指标埋点 ----------

// ObserveMirrorRequest 记录一次对镜像源的请求结果与延迟
func ObserveMirrorRequest(mirror string, success bool, duration time.Duration) {
	status := "failure"
	if success {
		status = "success"
	}
	mirrorRequestsTotal.WithLabelValues(mirror, status).Inc()
	if !success {
		mirrorFailuresTotal.WithLabelValues(mirror).Inc()
	}
	if duration > 0 {
		mirrorLatencySeconds.WithLabelValues(mirror).Set(duration.Seconds())
	}
}

// 熔断器状态常量 (对应 gauge 取值)
const (
	BreakerClosed   = 0.0
	BreakerHalfOpen = 0.5
	BreakerOpen     = 1.0
)

// SetCircuitBreakerStatus 设置镜像源熔断器状态
func SetCircuitBreakerStatus(mirror string, status float64) {
	circuitBreakerStatus.WithLabelValues(mirror).Set(status)
}

// ---------- 连接池指标埋点 ----------

// SetConnPoolMetrics 设置镜像源连接池快照 (总大小/活跃/可用)
func SetConnPoolMetrics(mirror string, size, active, available int) {
	connPoolSize.WithLabelValues(mirror).Set(float64(size))
	connPoolActive.WithLabelValues(mirror).Set(float64(active))
	connPoolAvailable.WithLabelValues(mirror).Set(float64(available))
}
