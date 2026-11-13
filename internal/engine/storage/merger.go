// merger.go 实现了滑动窗口合并器，负责将乱序下载的文件块按顺序流式输出。

package storage

import (
	"context"
	"fmt"
	"hash"
	"io"
	"os"
	"sync"

	ulog "github.com/oopsunix/ferry/internal/utils"
)

// SlidingWindowMerger 滑动窗口合并器
type SlidingWindowMerger struct {
	file         *os.File
	bitmap       *Bitmap
	totalSize    int64
	sliceSize    int64
	cursor       int64
	mu           sync.Mutex
	cond         *sync.Cond
	hasher       hash.Hash
	checkHash    bool
	closed       bool
}

func NewSlidingWindowMerger(f *os.File, b *Bitmap, totalSize int64, sliceSize int64, h hash.Hash) *SlidingWindowMerger {
	return NewSlidingWindowMergerAt(f, b, totalSize, sliceSize, 0, h)
}

// NewSlidingWindowMergerAt 创建从指定字节偏移开始流式合并的合并器（Range 下载用）
func NewSlidingWindowMergerAt(f *os.File, b *Bitmap, totalSize int64, sliceSize int64, start int64, h hash.Hash) *SlidingWindowMerger {
	m := &SlidingWindowMerger{
		file:      f,
		bitmap:    b,
		totalSize: totalSize,
		sliceSize: sliceSize,
		cursor:    start,
		hasher:    h,
		checkHash: h != nil,
	}
	m.cond = sync.NewCond(&m.mu)
	return m
}

// ReadWithContext 增强版 Read，支持及时响应 Context 取消
func (m *SlidingWindowMerger) ReadWithContext(ctx context.Context, p []byte) (n int, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for m.cursor < m.totalSize {
		// 检查 Context 状态
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		default:
		}

		if m.closed {
			return 0, io.ErrClosedPipe
		}

		chunkIdx := int(m.cursor / m.sliceSize)
		if m.bitmap.IsCompleted(chunkIdx) {
			// 计算当前分片剩余可读字节数，确保不跨越未完成的分片
			remainingInChunk := m.sliceSize - (m.cursor % m.sliceSize)
			readLen := int64(len(p))
			if readLen > remainingInChunk {
				readLen = remainingInChunk
			}
			
			// 确保不读取超出文件总大小的数据
			if m.cursor + readLen > m.totalSize {
				readLen = m.totalSize - m.cursor
			}

			m.mu.Unlock()
			n, err = m.file.ReadAt(p[:readLen], m.cursor)
			m.mu.Lock()
			
			if n > 0 {
				if m.checkHash {
					m.hasher.Write(p[:n])
				}
				m.cursor += int64(n)
				return n, nil
			}
			if err != nil && err != io.EOF {
				return 0, err
			}
		}

		// 等待新分片或取消信号
		m.cond.Wait()
	}

	if m.cursor >= m.totalSize {
		return 0, io.EOF
	}
	return 0, nil
}

// NotifyChunkDone 通知合并器有新的分片完成
func (m *SlidingWindowMerger) NotifyChunkDone() {
	m.cond.Broadcast()
}

// Close 唤醒并关闭合并器
func (m *SlidingWindowMerger) Close() error {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
	m.cond.Broadcast()
	return nil
}

// StreamTo 将数据顺序流式推送给 Writer (引入 Buffer 复用)
func (m *SlidingWindowMerger) StreamTo(ctx context.Context, w io.Writer) error {
	// 从 Pool 获取缓冲区
	bufInterface := BufferPool64K.Get()
	buf := bufInterface.([]byte)
	defer BufferPool64K.Put(bufInterface)

	for {
		n, err := m.ReadWithContext(ctx, buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				return werr
			}
		}
		if err == io.EOF {
			ulog.Debugf("流式合并完成，总计输出: %s", ulog.FormatBytes(m.cursor))
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func (m *SlidingWindowMerger) GetHash() string {
	if !m.checkHash {
		return ""
	}
	return fmt.Sprintf("sha256:%x", m.hasher.Sum(nil))
}
