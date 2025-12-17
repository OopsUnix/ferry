package monitoring

import (
	"encoding/json"
	"sync"
	"time"
)

// StatsCollector 收集服务器统计信息
type StatsCollector struct {
	mu        sync.Mutex
	health    []int
	errors    int
	lastErr   string
	downloads []DownloadRecord
}

// DownloadRecord 下载记录
type DownloadRecord struct {
	Repo         string        `json:"repo"`
	Digest       string        `json:"digest"`
	Bytes        int64         `json:"bytes"`
	Duration     time.Duration `json:"duration_ms"`
	Time         string        `json:"time"`
	AverageSpeed float64       `json:"average_speed_bps,omitempty"`
	PeakSpeed    float64       `json:"peak_speed_bps,omitempty"`
	Accelerated  bool          `json:"accelerated,omitempty"`
}

// Stats 统计信息结构
type Stats struct {
	Errors    int              `json:"errors"`
	LastError string           `json:"last_error"`
	Health    []int            `json:"health"`
	Downloads []DownloadRecord `json:"downloads"`
}

// NewStatsCollector 创建新的统计收集器
func NewStatsCollector() *StatsCollector {
	return &StatsCollector{}
}

// AddHealth 添加健康检查状态码
func (s *StatsCollector) AddHealth(code int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.health = append(s.health, code)
	if len(s.health) > 50 {
		s.health = s.health[len(s.health)-50:]
	}
}

// AddError 添加错误信息
func (s *StatsCollector) AddError(msg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.errors++
	s.lastErr = msg
}

// AddDownload 添加下载记录（不包含性能统计）
func (s *StatsCollector) AddDownload(repo, digest string, bytes int64, dur time.Duration) {
	s.AddDownloadWithStats(repo, digest, bytes, dur, 0, 0, false)
}

// AddDownloadWithStats 添加下载记录（包含性能统计）
func (s *StatsCollector) AddDownloadWithStats(repo, digest string, bytes int64, dur time.Duration, avgSpeed, peakSpeed float64, accelerated bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.downloads = append(s.downloads, DownloadRecord{
		Repo:         repo,
		Digest:       digest,
		Bytes:        bytes,
		Duration:     dur,
		Time:         time.Now().Format(time.RFC3339),
		AverageSpeed: avgSpeed,
		PeakSpeed:    peakSpeed,
		Accelerated:  accelerated,
	})
	if len(s.downloads) > 20 {
		s.downloads = s.downloads[len(s.downloads)-20:]
	}
}

// GetStats 获取统计信息
func (s *StatsCollector) GetStats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	// 复制切片以避免并发问题
	health := make([]int, len(s.health))
	copy(health, s.health)
	
	downloads := make([]DownloadRecord, len(s.downloads))
	copy(downloads, s.downloads)
	
	return Stats{
		Errors:    s.errors,
		LastError: s.lastErr,
		Health:    health,
		Downloads: downloads,
	}
}

// JSON 返回 JSON 格式的统计信息
func (s *StatsCollector) JSON() ([]byte, error) {
	stats := s.GetStats()
	return json.Marshal(stats)
}