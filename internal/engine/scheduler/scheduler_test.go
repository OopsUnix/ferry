package scheduler

import (
	"testing"
	"docker-relay-service/internal/engine/model"
)

func TestAdaptiveScheduler(t *testing.T) {
	totalSize := int64(10 * 1024 * 1024) // 10MB
	s := NewAdaptiveScheduler(totalSize)

	// 1. 模拟慢速节点 (100KB/s)
	slowNode := &model.NodePerformance{AvgBandwidth: 100 * 1024}
	r1, ok := s.GetNextRange(slowNode)
	if !ok {
		t.Fatalf("Should get range for slow node")
	}
	// 期望最小分片 (1MB)
	if (r1.End - r1.Start + 1) != 1024*1024 {
		t.Errorf("Slow node should get min chunk size, got %d", r1.End - r1.Start + 1)
	}

	// 2. 模拟快速节点 (10MB/s)
	fastNode := &model.NodePerformance{AvgBandwidth: 10 * 1024 * 1024}
	r2, ok := s.GetNextRange(fastNode)
	if !ok {
		t.Fatalf("Should get range for fast node")
	}
	// 期望大分片 (根据算法: 4MB * (10MB/2) = 20MB, 受限于 maxChunkSize 32MB，但此处 10MB/s 带宽对应的 chunk 应该是 4 * 5 = 20MB)
	// 由于我们的计算公式是 baseSize * (bwMB / 2.0)，10MB/s 对应 5倍基准大小 (20MB)
	// 但总大小只有 10MB，这里应该拿到剩余的所有字节
	if (r2.End - r2.Start + 1) != 9*1024*1024 {
		t.Errorf("Fast node should get remaining size, got %d", r2.End - r2.Start + 1)
	}

	// 3. 验证任务池耗尽
	_, ok = s.GetNextRange(fastNode)
	if ok {
		t.Errorf("Should not get range when exhausted")
	}
}
