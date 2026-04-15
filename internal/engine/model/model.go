// model.go 定义了通用分片下载引擎使用的核心数据结构。

package model

import (
	"time"
)

// DownloadRange 描述一个下载任务的字节范围
type DownloadRange struct {
	Start int64
	End   int64
}

// ChunkStatus 分片下载状态
type ChunkStatus int

const (
	ChunkPending   ChunkStatus = iota // 等待下载
	ChunkDownloading                  // 正在下载
	ChunkCompleted                    // 已完成并持久化
	ChunkFailed                       // 下载失败
)

// Chunk 描述一个分片任务的详细信息
type Chunk struct {
	ID           int            `json:"id"`
	Range        DownloadRange  `json:"range"`
	Status       ChunkStatus    `json:"status"`
	MirrorURL    string         `json:"mirror_url,omitempty"`
	RetryCount   int            `json:"retry_count"`
}

// ChunkResult 分片下载结果
type ChunkResult struct {
	ChunkID      int           `json:"chunk_id"`
	Size         int64         `json:"size"`
	Duration     time.Duration `json:"duration"`
	MirrorURL    string        `json:"mirror_url"`
	Error        error         `json:"error,omitempty"`
}

// NodePerformance 描述单个下载节点的实时性能画像
type NodePerformance struct {
	URL                 string        `json:"url"`
	Weight              float64       `json:"weight"`              // 综合权重 [0, 1]
	AvgBandwidth        float64       `json:"avg_bandwidth"`       // 有效带宽 (Bytes/s)
	AvgLatency          time.Duration `json:"avg_latency"`         // 平均延迟 (RTT)
	SuccessRate         float64       `json:"success_rate"`        // 成功率 [0, 1]
	TotalRequests       int64         `json:"total_requests"`
	ConsecutiveFailures int           `json:"consecutive_failures"`
	DisabledUntil       time.Time     `json:"disabled_until"`      // 熔断结束时间
}

// ResourceMetadata 描述待下载资源的元数据
type ResourceMetadata struct {
	ID           string `json:"id"`            // 全局唯一标识（通常为 SHA256）
	Size         int64  `json:"size"`          // 总大小（字节）
	Checksum     string `json:"checksum"`      // 整体校验和
	SupportRange bool   `json:"support_range"` // 是否支持分片下载
}
