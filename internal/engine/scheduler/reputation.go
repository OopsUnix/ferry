// reputation.go 实现了节点信誉画像的持久化存储，支持异步定时落盘。

package scheduler

import (
	"encoding/json"
	"os"
	"sync"
	"time"
)

// NodeReputation 节点长期信誉记录
type NodeReputation struct {
	URL          string    `json:"url"`
	FirstSeen    time.Time `json:"first_seen"`
	LastSuccess  time.Time `json:"last_success"`
	TotalBytes   int64     `json:"total_bytes"`
	TotalSuccess int64     `json:"total_success"`
	TotalFail    int64     `json:"total_fail"`
	AvgSpeed     float64   `json:"avg_speed"`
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
		json.Unmarshal(data, &s.nodes)
	}

	// 启动后台持久化协程
	go s.autoSaveLoop()

	return s, nil
}

// Report 报告节点表现 (内存操作)
func (s *ReputationStore) Report(url string, bytes int64, duration time.Duration, success bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	n, ok := s.nodes[url]
	if !ok {
		n = &NodeReputation{URL: url, FirstSeen: time.Now()}
		s.nodes[url] = n
	}

	if success {
		n.LastSuccess = time.Now()
		n.TotalSuccess++
		n.TotalBytes += bytes
		
		speed := float64(bytes) / duration.Seconds()
		if n.AvgSpeed == 0 {
			n.AvgSpeed = speed
		} else {
			n.AvgSpeed = n.AvgSpeed*0.8 + speed*0.2
		}
	} else {
		n.TotalFail++
	}

	s.dirty = true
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

// GetInitialAlphaBeta 获取初始先验
func (s *ReputationStore) GetInitialAlphaBeta(url string) (float64, float64) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	n, ok := s.nodes[url]
	if !ok {
		return 1.0, 1.0
	}

	alpha := 1.0 + float64(n.TotalSuccess)*0.1
	beta := 1.0 + float64(n.TotalFail)*0.5
	
	if alpha > 50 { alpha = 50 }
	if beta > 50 { beta = 50 }
	
	return alpha, beta
}

func (s *ReputationStore) Close() error {
	close(s.closeChan)
	return nil
}
