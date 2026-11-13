// bitmap.go 实现了基于磁盘文件的位图记录器，用于跟踪分片下载进度。

package storage

import (
	"fmt"
	"os"
	"sync"
)

// Bitmap 进度位图
type Bitmap struct {
	path     string
	data     []byte
	size     int // 总位数 (分片数)
	byteSize int // 字节数
	mu       sync.RWMutex
}

// NewBitmap 创建或加载一个进度位图文件
func NewBitmap(path string, numChunks int) (*Bitmap, error) {
	byteSize := (numChunks + 7) / 8
	data := make([]byte, byteSize)

	// 尝试加载现有文件
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open bitmap file: %w", err)
	}
	defer file.Close()

	fi, _ := file.Stat()
	if fi.Size() == int64(byteSize) {
		if _, err := file.Read(data); err != nil {
			return nil, fmt.Errorf("failed to read bitmap data: %w", err)
		}
	} else {
		// 初始化新文件
		if err := file.Truncate(int64(byteSize)); err != nil {
			return nil, fmt.Errorf("failed to truncate bitmap file: %w", err)
		}
	}

	return &Bitmap{
		path:     path,
		data:     data,
		size:     numChunks,
		byteSize: byteSize,
	}, nil
}

// NewInMemoryBitmap 创建不落盘的内存位图（Range 区间下载进度用，进程生命周期内有效）
func NewInMemoryBitmap(numChunks int) *Bitmap {
	byteSize := (numChunks + 7) / 8
	return &Bitmap{
		data:     make([]byte, byteSize),
		size:     numChunks,
		byteSize: byteSize,
	}
}

// MarkCompleted 标记分片为已完成
func (b *Bitmap) MarkCompleted(index int) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if index < 0 || index >= b.size {
		return fmt.Errorf("index out of range: %d", index)
	}

	byteIdx := index / 8
	bitIdx := uint(index % 8)
	b.data[byteIdx] |= (1 << bitIdx)

	// 同步到磁盘
	return b.sync()
}

// IsCompleted 检查分片是否已完成
func (b *Bitmap) IsCompleted(index int) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()

	if index < 0 || index >= b.size {
		return false
	}

	byteIdx := index / 8
	bitIdx := uint(index % 8)
	return (b.data[byteIdx] & (1 << bitIdx)) != 0
}

// GetUnfinishedIndices 获取所有未完成的分片索引
func (b *Bitmap) GetUnfinishedIndices() []int {
	b.mu.RLock()
	defer b.mu.RUnlock()

	var unfinished []int
	for i := 0; i < b.size; i++ {
		if !b.isCompletedNoLock(i) {
			unfinished = append(unfinished, i)
		}
	}
	return unfinished
}

func (b *Bitmap) isCompletedNoLock(index int) bool {
	byteIdx := index / 8
	bitIdx := uint(index % 8)
	return (b.data[byteIdx] & (1 << bitIdx)) != 0
}

// sync 将内存位图同步到磁盘 (内存位图无 path, 跳过落盘)
func (b *Bitmap) sync() error {
	if b.path == "" {
		return nil
	}
	// 注意：对于极高性能需求，此处可改为定时异步刷盘或使用 mmap
	// 目前采用同步写入以确保绝对的崩溃恢复可靠性
	return os.WriteFile(b.path, b.data, 0644)
}

// TotalCompleted 获取总完成数
func (b *Bitmap) TotalCompleted() int {
	b.mu.RLock()
	defer b.mu.RUnlock()

	count := 0
	for i := 0; i < b.size; i++ {
		if b.isCompletedNoLock(i) {
			count++
		}
	}
	return count
}
