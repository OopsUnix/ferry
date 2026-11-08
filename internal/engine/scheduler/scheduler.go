// scheduler.go 实现了自适应拉取式分片调度器。

package scheduler

import (
	"sync"

	"github.com/oopsunix/ferry/internal/config"
	"github.com/oopsunix/ferry/internal/engine/model"
)

// AdaptiveScheduler 自适应调度器
type AdaptiveScheduler struct {
	mu        sync.Mutex
	policy    config.SchedulingPolicy
	totalSize int64
	cursor    int64                     // 当前已分配到的字节偏移量
	failed    []*model.DownloadRange    // 失败分片回收队列 (优先重发)
}

func NewAdaptiveScheduler(totalSize int64, policy config.SchedulingPolicy) *AdaptiveScheduler {
	return &AdaptiveScheduler{
		totalSize: totalSize,
		policy:    policy,
	}
}

// RetryFailedRange 失败分片回收: 插回待发放队列头部, 由空闲 worker 优先重试
func (s *AdaptiveScheduler) RetryFailedRange(r *model.DownloadRange) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failed = append(s.failed, r)
}

// GetNextRange 根据节点画像获取下一个分片范围 (Pull-based)
func (s *AdaptiveScheduler) GetNextRange(perf *model.NodePerformance, sliceSize int64) (*model.DownloadRange, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// 0. 优先发放失败回收的分片 (换节点重试)
	if n := len(s.failed); n > 0 {
		r := s.failed[0]
		s.failed = s.failed[1:]
		return r, true
	}

	if s.cursor >= s.totalSize {
		return nil, false
	}

	// 1. 自适应分片基础大小
	// 结合带宽 (AvgBandwidth) 和 综合权重 (Weight)
	// 权重越高，代表该节点越稳，可以分配更大的任务
	bwMB := perf.AvgBandwidth / (1024 * 1024)
	if bwMB < 1.0 { bwMB = 1.0 } 
	
	// 动态计算本次申请的大小：权重 * (带宽/因子) * 基础大小
	// 引入权重作为分片放大器
	weightMultiplier := perf.Weight * 2.0 // 优秀节点权重通常在 0.5-0.9，放大 2 倍
	if weightMultiplier < 1.0 { weightMultiplier = 1.0 }

	chunkSize := int64(float64(s.policy.BaseChunkSize) * (bwMB / s.policy.AdaptivityFactor) * weightMultiplier)
	
	// 2. 物理对齐约束 (非常重要)
	// 确保逻辑分片是底层物理 sliceSize 的整数倍，避免 Merger 碎片化
	if sliceSize > 0 {
		chunkSize = ((chunkSize + sliceSize - 1) / sliceSize) * sliceSize
	}

	// 3. 边界约束
	if chunkSize < s.policy.MinSliceSize {
		chunkSize = s.policy.MinSliceSize
	}
	if chunkSize > s.policy.MaxSliceSize {
		chunkSize = s.policy.MaxSliceSize
	}

	start := s.cursor
	end := start + chunkSize - 1
	if end >= s.totalSize {
		end = s.totalSize - 1
	}

	s.cursor = end + 1
	return &model.DownloadRange{Start: start, End: end}, true
}


// SkipAlreadyCompleted 跳过已完成的字节（用于断点续传初始化）
func (s *AdaptiveScheduler) SkipAlreadyCompleted(offset int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if offset > s.cursor {
		s.cursor = offset
	}
}

// Progress 获取调度进度百分比
func (s *AdaptiveScheduler) Progress() float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.totalSize == 0 { return 100 }
	return float64(s.cursor) / float64(s.totalSize) * 100
}

func (s *AdaptiveScheduler) TotalSize() int64 {
	return s.totalSize
}
