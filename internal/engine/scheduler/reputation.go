// reputation.go 实现了节点信誉画像的持久化存储，支持异步定时落盘。

package scheduler

import (
	"encoding/json"
	"math"
	"os"
	"sync"
	"sync/atomic"
	"time"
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
}

func NewReputationStore(path string) (*ReputationStore, error) {
	s := &ReputationStore{
		path:      path,
		nodes:     make(map[string]*NodeReputation),
		closeChan: make(chan struct{}),
	}

	// 加载现有数据
	if data, err := os.ReadFile(path); err == nil {
		if err := json.Unmarshal(data, &s.nodes); err != nil {
			// 如果 JSON 损坏，初始化空映射
			s.nodes = make(map[string]*NodeReputation)
		}
	}

	// 启动后台持久化协程
	go s.autoSaveLoop()

	return s, nil
}

// Report 报告节点表现 (增加错误分类与模块归属支持)
func (s *ReputationStore) Report(module string, url string, bytes int64, duration time.Duration, success bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	n, ok := s.nodes[url]
	if !ok {
		n = &NodeReputation{
			URL:         url,
			Module:      module,
			FirstSeen:   time.Now(),
			LastSuccess: time.Now().Add(-1 * time.Hour),
		}
		s.nodes[url] = n
	}

	// 记录实时下载量
	if success && bytes > 0 {
		n.recentBytes.Add(bytes)
	}

	// 如果模块信息为空且传入了有效模块，则补全
	if n.Module == "" && module != "" {
		n.Module = module
	}

	if success {
		n.LastSuccess = time.Now()
		n.TotalSuccess++
		n.TotalBytes += bytes
		n.ConsecutiveFails = 0
		n.BackoffUntil = time.Time{} // 成功后清除冷却
		
		if duration.Seconds() > 0 {
			speed := float64(bytes) / duration.Seconds()
			if n.AvgSpeed == 0 {
				n.AvgSpeed = speed
			} else {
				// 指数加权移动平均 (EWMA)
				n.AvgSpeed = n.AvgSpeed*0.7 + speed*0.3
			}
		}
	} else {
		n.TotalFail++
		n.ConsecutiveFails++
		
		// 实施指数退避机制 (针对高频失败或限流)
		// 基础 5s，随连续失败次数指数级增长 (2, 4, 8, 16...)
		backoffSec := int64(math.Pow(2, float64(n.ConsecutiveFails))) + 3
		if backoffSec > 300 { backoffSec = 300 } // 最大冷却 5 分钟
		
		n.BackoffUntil = time.Now().Add(time.Duration(backoffSec) * time.Second)
	}

	s.dirty = true
}

// SampleNodes 遍历所有节点进行速率采样 (由引擎主循环每秒调用)
func (s *ReputationStore) SampleNodes() {
	s.mu.RLock()
	nodes := make([]*NodeReputation, 0, len(s.nodes))
	for _, n := range s.nodes {
		nodes = append(nodes, n)
	}
	s.mu.RUnlock()

	for _, n := range nodes {
		// 获取本周期增量并清零
		delta := n.recentBytes.Swap(0)
		
		// 平滑计算实时速率 (EWMA)
		oldSpeed := n.realtimeSpeed.Load()
		newSpeed := int64(float64(oldSpeed)*0.3 + float64(delta)*0.7)
		n.realtimeSpeed.Store(newSpeed)
	}
}

// GetInitialAlphaBeta 获取调度先验值 (整合冷却时间惩罚)
func (s *ReputationStore) GetInitialAlphaBeta(url string) (float64, float64) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	n, ok := s.nodes[url]
	if !ok {
		return 1.0, 1.0
	}

	alpha := 1.0 + float64(n.TotalSuccess)*0.1
	beta := 1.0 + float64(n.TotalFail)*0.5
	
	// 如果处于冷却期内，给予极高的阻力系数 (beta++)
	if time.Now().Before(n.BackoffUntil) {
		remaining := time.Until(n.BackoffUntil).Seconds()
		// 冷却时间越久，阻力越大
		beta += remaining * 5.0
	}
	
	// 边界限制
	if alpha > 100 { alpha = 100 }
	if beta > 500 { beta = 500 }
	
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

		// 计算状态
		status := "available"
		if now.Before(n.BackoffUntil) {
			status = "limited"
		} else if n.ConsecutiveFails >= 3 {
			status = "error"
		}

		// 计算可用率 (简单版)
		availability := 1.0
		total := n.TotalSuccess + n.TotalFail
		if total > 0 {
			availability = float64(n.TotalSuccess) / float64(total)
		}

		// 计算当前权重先验 (alpha/beta)
		alpha, beta := s.GetInitialAlphaBeta(n.URL)

		nodeStats := map[string]interface{}{
			"url":           n.URL,
			"status":        status,
			"current_speed": float64(n.realtimeSpeed.Load()),
			"total_bytes":   n.TotalBytes,
			"availability":  availability,
			"weight":        alpha / (alpha + beta),
			"success_count": n.TotalSuccess,
			"fail_count":    n.TotalFail,
		}

		result[module] = append(result[module], nodeStats)
	}

	return result
}
