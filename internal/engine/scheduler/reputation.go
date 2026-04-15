// reputation.go 实现了节点信誉画像的持久化存储，支持异步定时落盘。

package scheduler

import (
	"encoding/json"
	"math"
	"os"
	"sync"
	"time"
)

// NodeReputation 节点长期信誉记录
type NodeReputation struct {
	URL              string    `json:"url"`
	FirstSeen        time.Time `json:"first_seen"`
	LastSuccess      time.Time `json:"last_success"`
	TotalBytes       int64     `json:"total_bytes"`
	TotalSuccess     int64     `json:"total_success"`
	TotalFail        int64     `json:"total_fail"`
	ConsecutiveFails int       `json:"consecutive_fails"` // 连续失败次数
	BackoffUntil     time.Time `json:"backoff_until"`     // 冷却期结束时间
	AvgSpeed         float64   `json:"avg_speed"`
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

// Report 报告节点表现 (增加错误分类支持)
func (s *ReputationStore) Report(url string, bytes int64, duration time.Duration, success bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	n, ok := s.nodes[url]
	if !ok {
		n = &NodeReputation{URL: url, FirstSeen: time.Now(), LastSuccess: time.Now().Add(-1 * time.Hour)}
		s.nodes[url] = n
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
