package storage

import (
	"os"
	"testing"
)

func TestBitmap(t *testing.T) {
	tmpFile := "test.meta"
	defer os.Remove(tmpFile)

	// 1. 创建新位图 (10个分片)
	b, err := NewBitmap(tmpFile, 10)
	if err != nil {
		t.Fatalf("Failed to create bitmap: %v", err)
	}

	// 2. 标记完成并验证
	if err := b.MarkCompleted(3); err != nil {
		t.Errorf("MarkCompleted failed: %v", err)
	}
	if !b.IsCompleted(3) {
		t.Errorf("Expected chunk 3 to be completed")
	}
	if b.IsCompleted(4) {
		t.Errorf("Chunk 4 should not be completed")
	}

	// 3. 验证统计
	if b.TotalCompleted() != 1 {
		t.Errorf("Expected total completed 1, got %d", b.TotalCompleted())
	}

	// 4. 模拟重启加载
	b2, err := NewBitmap(tmpFile, 10)
	if err != nil {
		t.Fatalf("Failed to reload bitmap: %v", err)
	}
	if !b2.IsCompleted(3) {
		t.Errorf("Reloaded bitmap should have chunk 3 completed")
	}

	// 5. 验证未完成列表
	unfinished := b2.GetUnfinishedIndices()
	if len(unfinished) != 9 {
		t.Errorf("Expected 9 unfinished chunks, got %d", len(unfinished))
	}
}
