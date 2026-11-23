// reputation.go 实现了节点信誉画像的持久化存储，支持异步定时落盘。

package scheduler

import (
	"encoding/json"
	"math"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oopsunix/ferry/internal/config"
	"github.com/oopsunix/ferry/internal/monitoring"
)

const (
	ReasonNone             = ""
	ReasonRangeUnsupported = "ERR_RANGE_UNSUPPORTED"
	ReasonRateLimit        = "ERR_RATE_LIMIT"
	ReasonAuthDenied       = "ERR_AUTH_DENIED"
	ReasonTimeout          = "ERR_TIMEOUT"
	ReasonUnavailable      = "ERR_UNAVAILABLE" // DNS 不存在 / 证书错误 / 连接拒绝等硬性不可达
)

// NodeReputation 节点长期信誉记录
type NodeReputation struct {
	URL              string    `json:"url"`
	Module           string    `json:"module,omitempty"` // 所属模块 (如 docker, github)
	FirstSeen        time.Time `json:"first_seen"`
	LastSuccess      time.Time `json:"last_success"`
	TotalBytes       int64     `json:"total_bytes"`
	TotalSuccess     int64     `json:"total_success"`
	TotalFail        int64     `json:"total_fail"`
	ConsecutiveFails int       `json:"consecutive_fails"` // 连续失败次数
	BackoffUntil     time.Time `json:"backoff_until"`     // 冷却期结束时间
	AvgSpeed         float64   `json:"avg_speed"`

	// 增强画像字段
	SupportsRange   bool   `json:"supports_range"`     // 是否支持 Range 请求
	Reason          string `json:"reason"`             // 节点受限/错误原因
	MaxFullFileSize int64  `json:"max_full_file_size"` // 允许的全量下载最大阈值 (字节)

	// 实时采样字段 (不参与持久化)
	recentBytes   atomic.Int64
	realtimeSpeed atomic.Int64
}

// ReputationStore 信誉库管理器
type ReputationStore struct {
	path      string
	nodes     map[string]*NodeReputation
	mu        sync.RWMutex
	dirty     bool
	lastSave  time.Time
	closeChan chan struct{}
	policy    config.ReputationPolicy
}

func NewReputationStore(path string, policy config.ReputationPolicy) (*ReputationStore, error) {
	s := &ReputationStore{
		path:      path,
		nodes:     make(map[string]*NodeReputation),
		closeChan: make(chan struct{}),
		policy:    policy,
	}

	// 加载现有数据
	if data, err := os.ReadFile(path); err == nil {
		if err := json.Unmarshal(data, &s.nodes); err == nil {
			s.nodes = make(map[string]*NodeReputation)
		}
	}

	// 启动后台持久化协程
	go s.autoSaveLoop()

	return s, nil
}

// Report 报告节点表现 (兼容旧接口)
func (s *ReputationStore) Report(module string, url string, bytes int64, duration time.Duration, success bool) {
	s.ReportWithReason(module, url, bytes, duration, success, ReasonNone)
}

// ReportWithReason 报告节点表现并携带归因原因
func (s *ReputationStore) ReportWithReason(module string, url string, bytes int64, duration time.Duration, success bool, reason string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	n, ok := s.nodes[url]
	if !ok {
		n = &NodeReputation{
			URL:             url,
			Module:          module,
			FirstSeen:       time.Now(),
			LastSuccess:     time.Now().Add(-1 * time.Hour),
			SupportsRange:   true,
			MaxFullFileSize: s.policy.DefaultMaxFullSize,
		}
		s.nodes[url] = n
	}

	// 记录实时下载量
	if success && bytes > 0 {
		n.recentBytes.Add(bytes)
	}

	// 更新归因原因
	if reason != ReasonNone {
		n.Reason = reason
		if reason == ReasonRangeUnsupported {
			n.SupportsRange = false
		}
	}

	if n.Module == "" && module != "" {
		n.Module = module
	}

	if success {
		n.LastSuccess = time.Now()
		n.TotalSuccess++
		n.TotalBytes += bytes
		n.ConsecutiveFails = 0
		n.BackoffUntil = time.Time{}

		if n.Reason != ReasonRangeUnsupported {
			n.Reason = ReasonNone
		}

		if duration.Seconds() > 0 {
			speed := float64(bytes) / duration.Seconds()
			smooth := s.policy.EWMASmoothFactor
			if n.AvgSpeed == 0 {
				n.AvgSpeed = speed
			} else {
				n.AvgSpeed = n.AvgSpeed*smooth + speed*(1.0-smooth)
			}

			// 动态阈值自适应
			if !n.SupportsRange && n.AvgSpeed > 500*1024 {
				if n.MaxFullFileSize < s.policy.MaxFullSizeLimit {
					n.MaxFullFileSize += 512 * 1024
				}
			}
		}
	} else {
		n.TotalFail++
		n.ConsecutiveFails++

		multiplier := 1.0
		if n.Reason == ReasonRangeUnsupported {
			multiplier = 0.2
		}

		// 实施指数退避机制 (以 InitialBackoff 为基准)
		// 公式: InitialBackoff * (Base ^ (Fails-1)) * Multiplier
		backoffSec := int64(s.policy.InitialBackoff.Seconds() * 
			math.Pow(s.policy.BackoffBase, float64(n.ConsecutiveFails-1)) * multiplier)

		if backoffSec > int64(s.policy.MaxBackoff.Seconds()) { 
			backoffSec = int64(s.policy.MaxBackoff.Seconds()) 
		} 

		n.BackoffUntil = time.Now().Add(time.Duration(backoffSec) * time.Second)
		// 阈值惩罚
		if !n.SupportsRange && n.MaxFullFileSize > s.policy.DefaultMaxFullSize {
			n.MaxFullFileSize -= 1024 * 1024
		}
	}

	// 同步熔断器状态到 Prometheus 指标
	monitoring.SetCircuitBreakerStatus(url, s.breakerStatusOf(n))

	s.dirty = true
}

// MarkSuccess 记录一次轻量探测/HEAD 成功: 仅刷新最近成功时间用于选路排序,
// 不影响退避状态与速度统计 (避免 0 字节样本污染 AvgSpeed)
func (s *ReputationStore) MarkSuccess(url string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	n, ok := s.nodes[url]
	if !ok {
		n = &NodeReputation{
			URL:             url,
			FirstSeen:       time.Now(),
			LastSuccess:     time.Now().Add(-1 * time.Hour),
			SupportsRange:   true,
			MaxFullFileSize: s.policy.DefaultMaxFullSize,
		}
		s.nodes[url] = n
	}
	n.LastSuccess = time.Now()
	s.dirty = true
}

// OrderMirrors 按健康度排序镜像列表: 未冷却者优先并按最近成功时间倒序,
// 冷却中的节点置后兜底。用于元数据探测等不走调度器的选路场景。
func (s *ReputationStore) OrderMirrors(urls []string) []string {
	if len(urls) <= 1 {
		return urls
	}

	type item struct {
		url         string
		cooling     bool
		lastSuccess time.Time
	}

	s.mu.RLock()
	now := time.Now()
	items := make([]item, 0, len(urls))
	for _, u := range urls {
		if n, ok := s.nodes[u]; ok {
			items = append(items, item{u, !n.BackoffUntil.IsZero() && n.BackoffUntil.After(now), n.LastSuccess})
		} else {
			items = append(items, item{u, false, time.Time{}})
		}
	}
	s.mu.RUnlock()

	sort.SliceStable(items, func(i, j int) bool {
		if items[i].cooling != items[j].cooling {
			return !items[i].cooling
		}
		return items[i].lastSuccess.After(items[j].lastSuccess)
	})

	out := make([]string, len(items))
	for i, it := range items {
		out[i] = it.url
	}
	return out
}

// breakerStatusOf 根据节点画像推导熔断器状态值
func (s *ReputationStore) breakerStatusOf(n *NodeReputation) float64 {
	if !n.BackoffUntil.IsZero() && n.BackoffUntil.After(time.Now()) {
		return monitoring.BreakerOpen
	}
	if !n.SupportsRange {
		return monitoring.BreakerHalfOpen
	}
	return monitoring.BreakerClosed
}

// SampleNodes 遍历所有节点进行速率采样
func (s *ReputationStore) SampleNodes() {
	s.mu.RLock()
	nodes := make([]*NodeReputation, 0, len(s.nodes))
	for _, n := range s.nodes {
		nodes = append(nodes, n)
	}
	s.mu.RUnlock()

	for _, n := range nodes {
		delta := n.recentBytes.Swap(0)
		oldSpeed := n.realtimeSpeed.Load()
		newSpeed := int64(float64(oldSpeed)*0.3 + float64(delta)*0.7)
		n.realtimeSpeed.Store(newSpeed)
	}
}

// CanHandleTask 判断节点是否具备处理该任务的能力
func (s *ReputationStore) CanHandleTask(url string, totalSize int64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	n, ok := s.nodes[url]
	if !ok {
		return true
	}

	if totalSize <= 0 {
		return true
	}

	if n.SupportsRange {
		return true
	}

	if totalSize <= n.MaxFullFileSize {
		return true
	}

	return false
}

// IsCoolingDown 判断节点是否处于失败冷却期 (backoff), 冷却期内调度器不应分配任何任务
func (s *ReputationStore) IsCoolingDown(url string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	n, ok := s.nodes[url]
	if !ok {
		return false
	}
	return !n.BackoffUntil.IsZero() && n.BackoffUntil.After(time.Now())
}

// GetInitialAlphaBeta 获取调度先验值
func (s *ReputationStore) GetInitialAlphaBeta(url string) (float64, float64) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	n, ok := s.nodes[url]
	if !ok {
		return 1.0, 1.0
	}

	alpha := 1.0 + float64(n.TotalSuccess)*0.1
	beta := 1.0 + float64(n.TotalFail)*0.5

	if time.Now().Before(n.BackoffUntil) {
		remaining := time.Until(n.BackoffUntil).Seconds()
		beta += remaining * 5.0
	}

	if alpha > 100 {
		alpha = 100
	}
	if beta > 500 {
		beta = 500
	}

	return alpha, beta
}

func (s *ReputationStore) autoSaveLoop() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			s.saveIfDirty()
		case <-s.closeChan:
			s.saveIfDirty()
			return
		}
	}
}

func (s *ReputationStore) saveIfDirty() {
	s.mu.Lock()
	if !s.dirty {
		s.mu.Unlock()
		return
	}

	data, err := json.MarshalIndent(s.nodes, "", "  ")
	s.dirty = false
	s.mu.Unlock()

	if err == nil {
		os.WriteFile(s.path, data, 0644)
	}
}

func (s *ReputationStore) Close() error {
	close(s.closeChan)
	return nil
}

// GetDetailedStats 获取按模块分组的详细统计信息
func (s *ReputationStore) GetDetailedStats() map[string][]map[string]interface{} {
	s.mu.RLock()
	defer s.mu.RUnlock()

	result := make(map[string][]map[string]interface{})
	now := time.Now()

	for _, n := range s.nodes {
		module := n.Module
		if module == "" {
			module = "unknown"
		}
// 核心状态判定逻辑
status := "available"

if n.ConsecutiveFails > 0 {
	// 只要有失败记录，就不再是 Available
	if n.ConsecutiveFails >= s.policy.ConsecutiveFailLimit {
		status = "error"
	} else {
		status = "limited"
	}
}

// 能力受限判定
if status == "available" && !n.SupportsRange {
	status = "limited"
}

// 强制冷却判定 (优先级最高)
if now.Before(n.BackoffUntil) {
	if status != "error" {
		status = "limited"
	}
}
		availability := 1.0
		total := n.TotalSuccess + n.TotalFail
		if total > 0 {
			availability = float64(n.TotalSuccess) / float64(total)
		}

		alpha, beta := s.GetInitialAlphaBeta(n.URL)

		nodeStats := map[string]interface{}{
			"url":                n.URL,
			"status":             status,
			"current_speed":      float64(n.realtimeSpeed.Load()),
			"total_bytes":        n.TotalBytes,
			"availability":       availability,
			"weight":             alpha / (alpha + beta),
			"success_count":      n.TotalSuccess,
			"fail_count":         n.TotalFail,
			"supports_range":     n.SupportsRange,
			"reason":             n.Reason,
			"max_full_file_size": n.MaxFullFileSize,
		}

		result[module] = append(result[module], nodeStats)
	}

	return result
}
