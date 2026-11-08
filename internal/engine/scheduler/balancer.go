// balancer.go 实现了基于 Thompson Sampling (汤普森采样) 的动态概率负载均衡器，并支持 P95 统计与长期信誉注入。

package scheduler

import (
	"math"
	"math/rand"
	"sort"
	"sync"
	"time"

	"github.com/oopsunix/ferry/internal/engine/model"
	ulog "github.com/oopsunix/ferry/internal/utils"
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

func (wb *WeightBalancer) UpdateStats(url string, duration time.Duration, size int64, success bool, reason string) {
	wb.mu.Lock()
	defer wb.mu.Unlock()

	p, ok := wb.performance[url]
	s, ok2 := wb.stats[url]
	if !ok || !ok2 {
		return
	}

	// 报告给持久化信誉库
	if wb.reputation != nil {
		wb.reputation.ReportWithReason(wb.module, url, size, duration, success, reason)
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

		// 硬性错误 (认证拒绝 / DNS 不存在 / 证书错误) 立即隔离——
		// 这类节点短时间内不可能恢复, 隔离期内不再浪费分片与重试
		if reason == ReasonAuthDenied || reason == ReasonUnavailable {
			p.DisabledUntil = time.Now().Add(15 * time.Minute)
		} else if p.ConsecutiveFailures >= 2 {
			p.DisabledUntil = time.Now().Add(10 * time.Minute)
		}
	}
}
func (wb *WeightBalancer) SelectBestNode() string {
	return wb.SelectNodeForTask(0) // 默认不限制能力
}

// SelectNodeForTask 根据任务大小选择最合适的节点，具备能力感知过滤
func (wb *WeightBalancer) SelectNodeForTask(totalSize int64) string {
	wb.mu.RLock()
	defer wb.mu.RUnlock()

	now := time.Now()
	var bestNode string
	maxSample := -1.0

	for url, p := range wb.performance {
		// 1. 基础状态过滤 (硬隔离)
		if !p.DisabledUntil.IsZero() && now.Before(p.DisabledUntil) {
			continue
		}

		// 2. 长期信誉与能力画像过滤
		if wb.reputation != nil {
			// 失败冷却期内的节点直接跳过 (探测/传输已确认不可用)
			if wb.reputation.IsCoolingDown(url) {
				continue
			}

			alpha, beta := wb.reputation.GetInitialAlphaBeta(url)

			// 获取节点增强画像 (通过 SelectBestNode 内部读取 reputation 缓存)
			// 注意：这里为了效率，我们假设 reputation 已经维护好了内存 map
			// 我们需要从 reputation 获取 supports_range 和 max_full_file_size

			// 我们直接调用 reputation 的辅助方法来判断
			if !wb.reputation.CanHandleTask(url, totalSize) {
				continue
			}

			// 冷却期重度惩罚
			if beta > alpha*2.0 && beta > 50 {
				continue 
			}
		}

		s := wb.stats[url]
		expectation := s.alpha / (s.alpha + s.beta)
		exploration := rand.Float64() * (1.0 / (s.alpha + 0.1))
		sample := expectation + exploration

		if sample > maxSample {
			maxSample = sample
			bestNode = url
		}
	}

	// 兜底策略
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
