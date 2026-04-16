// balancer.go 实现了基于 Thompson Sampling (汤普森采样) 的动态概率负载均衡器，并支持 P95 统计与长期信誉注入。

package scheduler

import (
	"math"
	"math/rand"
	"sort"
	"sync"
	"time"

	"docker-relay-service/internal/engine/model"
	ulog "docker-relay-service/internal/utils"
)

type betaParams struct {
	alpha float64
	beta  float64
}

// WeightBalancer 增强型画像负载均衡器
type WeightBalancer struct {
	mu          sync.RWMutex
	module      string
	performance map[string]*model.NodePerformance
	stats       map[string]*betaParams
	latencies   []time.Duration
	reputation  *ReputationStore
}

func NewWeightBalancer(module string, nodes []string, rep *ReputationStore) *WeightBalancer {
	perf := make(map[string]*model.NodePerformance)
	stats := make(map[string]*betaParams)
	
	for _, url := range nodes {
		perf[url] = &model.NodePerformance{URL: url, Weight: 1.0}
		
		// 注入长期信誉先验
		alpha, beta := 1.0, 1.0
		if rep != nil {
			alpha, beta = rep.GetInitialAlphaBeta(url)
		}
		stats[url] = &betaParams{alpha: alpha, beta: beta}
	}

	return &WeightBalancer{
		module:      module,
		performance: perf,
		stats:       stats,
		latencies:   make([]time.Duration, 0, 1000),
		reputation:  rep,
	}
}

func (wb *WeightBalancer) UpdateStats(url string, duration time.Duration, size int64, success bool) {
	wb.mu.Lock()
	defer wb.mu.Unlock()

	p, ok := wb.performance[url]
	s, ok2 := wb.stats[url]
	if !ok || !ok2 {
		return
	}

	// 报告给持久化信誉库
	if wb.reputation != nil {
		wb.reputation.Report(wb.module, url, size, duration, success)
	}

	p.TotalRequests++
	decay := 0.95

	if success {
		if duration > 0 {
			wb.latencies = append(wb.latencies, duration)
			if len(wb.latencies) > 1000 {
				wb.latencies = wb.latencies[1:]
			}
		}

		p.ConsecutiveFailures = 0
		p.DisabledUntil = time.Time{}

		currentBW := float64(size) / duration.Seconds()
		if p.AvgBandwidth == 0 {
			p.AvgBandwidth = currentBW
			p.AvgLatency = duration
		} else {
			p.AvgBandwidth = p.AvgBandwidth*0.6 + currentBW*0.4
			p.AvgLatency = time.Duration(float64(p.AvgLatency)*0.6 + float64(duration)*0.4)
		}

		bwContribution := math.Log1p(currentBW / (1024 * 1024))
		s.alpha = (s.alpha * decay) + bwContribution + 1.0
		s.beta = s.beta * decay
	} else {
		p.ConsecutiveFailures++
		s.beta = (s.beta * decay) + 5.0
		s.alpha = s.alpha * decay

		if p.ConsecutiveFailures >= 2 {
			p.DisabledUntil = time.Now().Add(10 * time.Minute)
		}
	}
}

func (wb *WeightBalancer) SelectBestNode() string {
	wb.mu.RLock()
	defer wb.mu.RUnlock()

	now := time.Now()
	var bestNode string
	maxSample := -1.0

	// 统一获取最新的信誉先验（含冷却状态）
	for url, p := range wb.performance {
		// 1. 内存级硬隔离 (10分钟禁用)
		if !p.DisabledUntil.IsZero() && now.Before(p.DisabledUntil) {
			continue
		}

		// 2. 检查持久化信誉库中的冷却状态
		if wb.reputation != nil {
			alpha, beta := wb.reputation.GetInitialAlphaBeta(url)
			// 如果 beta 远大于 alpha (由冷却机制引起)，则极大降低其选中概率
			// 甚至可以在冷却期内直接跳过，给其他节点机会
			if beta > alpha*2.0 && beta > 50 {
				continue 
			}
		}

		s := wb.stats[url]
		// Thompson 采样：从 Beta(alpha, beta) 分布中采样
		// 简化版实现：利用随机扰动模拟探索
		expectation := s.alpha / (s.alpha + s.beta)
		exploration := rand.Float64() * (1.0 / (s.alpha + 0.1))
		sample := expectation + exploration

		if sample > maxSample {
			maxSample = sample
			bestNode = url
		}
	}

	// 兜底策略：如果所有节点都在冷却或异常，随机选一个非完全禁用的
	if bestNode == "" {
		for url := range wb.performance {
			return url
		}
	}
	return bestNode
}

func (wb *WeightBalancer) GetP95Latency() time.Duration {
	wb.mu.RLock()
	defer wb.mu.RUnlock()

	n := len(wb.latencies)
	if n == 0 {
		return 3 * time.Second
	}

	tmp := make([]time.Duration, n)
	copy(tmp, wb.latencies)
	sort.Slice(tmp, func(i, j int) bool { return tmp[i] < tmp[j] })

	p95Idx := int(float64(n) * 0.95)
	if p95Idx >= n {
		p95Idx = n - 1
	}
	return tmp[p95Idx]
}

func (wb *WeightBalancer) GetNodePerf(url string) *model.NodePerformance {
	wb.mu.RLock()
	defer wb.mu.RUnlock()
	return wb.performance[url]
}

func (wb *WeightBalancer) GetStats() map[string]interface{} {
	wb.mu.RLock()
	defer wb.mu.RUnlock()

	stats := make(map[string]interface{})
	for url, p := range wb.performance {
		s := wb.stats[url]
		stats[url] = map[string]interface{}{
			"bandwidth": ulog.FormatBytes(int64(p.AvgBandwidth)) + "/s",
			"latency":   p.AvgLatency.Truncate(time.Millisecond).String(),
			"success":   p.SuccessRate,
			"alpha":     s.alpha,
			"beta":      s.beta,
			"p95":       wb.GetP95Latency().String(),
		}
	}
	return stats
}
