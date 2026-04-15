// scheduler.go 实现了自适应拉取式分片调度器。

package scheduler

import (
	"sync"

	"docker-relay-service/internal/engine/model"
)

// AdaptiveScheduler 自适应调度器
type AdaptiveScheduler struct {
	mu           sync.Mutex
	totalSize    int64
	cursor       int64 // 当前已分配到的字节偏移量
	minChunkSize int64 // 最小分片 (1MB)
	maxChunkSize int64 // 最大分片 (32MB)
}

func NewAdaptiveScheduler(totalSize int64) *AdaptiveScheduler {
	return &AdaptiveScheduler{
		totalSize:    totalSize,
		minChunkSize: 1024 * 1024,
		maxChunkSize: 32 * 1024 * 1024,
	}
}

// GetNextRange 根据节点画像获取下一个分片范围 (Pull-based)
func (s *AdaptiveScheduler) GetNextRange(perf *model.NodePerformance) (*model.DownloadRange, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.cursor >= s.totalSize {
		return nil, false
	}

	// 自适应分片计算：基准大小为 4MB
	// 根据带宽画像调整：ChunkSize = Base * (BW_MB/s)^0.5
	baseSize := float64(4 * 1024 * 1024)
	bwMB := perf.AvgBandwidth / (1024 * 1024)
	
	if bwMB < 0.1 { bwMB = 0.1 } // 极速兜底
	
	// 动态计算本次申请的大小
	chunkSize := int64(baseSize * (bwMB / 2.0)) // 线性调节，带宽每增加 2MB/s，分片增加 4MB
	
	// 边界约束
	if chunkSize < s.minChunkSize {
		chunkSize = s.minChunkSize
	}
	if chunkSize > s.maxChunkSize {
		chunkSize = s.maxChunkSize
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
