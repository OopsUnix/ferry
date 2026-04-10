package registry

import (
	"bufio"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	ulog "docker-relay-service/internal/utils"

	"github.com/sirupsen/logrus"
)

// StreamMerger 流式合并器，负责将下载的分片合并为完整的blob
type StreamMerger struct {
	cacheDir   string
	tempDir    string
	bufferSize int
	maxMemory  int64
	mu         sync.RWMutex
	activeJobs map[string]*MergeJob
	stats      *MergerStats
}

// MergeJob 合并任务
type MergeJob struct {
	LayerDigest  string
	TotalSize    int64
	Chunks       []*BlobChunk
	OutputPath   string
	TempPath     string
	Progress     int64
	Status       MergeStatus
	StartTime    time.Time
	EndTime      time.Time
	Error        error
	mu           sync.RWMutex
	chunkMap     map[int]*BlobChunk
	completedMap map[int]bool
	chunkData    map[int][]byte // 存储分片数据
}

// MergeStatus 合并状态
type MergeStatus int

const (
	MergeStatusPending MergeStatus = iota
	MergeStatusRunning
	MergeStatusCompleted
	MergeStatusFailed
)

// MergerStats 合并器统计信息
type MergerStats struct {
	TotalJobs     int64
	CompletedJobs int64
	FailedJobs    int64
	TotalBytes    int64
	MergedBytes   int64
	AverageSpeed  float64 // MB/s
	ActiveJobs    int
	mu            sync.RWMutex
}

// ChunkBuffer 分片缓冲区
type ChunkBuffer struct {
	Data   []byte
	Offset int64
	Size   int64
}

// NewStreamMerger 创建新的流式合并器
func NewStreamMerger(cacheDir string, bufferSize int, maxMemory int64) (*StreamMerger, error) {
	tempDir := filepath.Join(cacheDir, "temp")
	if err := os.MkdirAll(tempDir, 0755); err != nil {
		return nil, fmt.Errorf("创建临时目录失败: %v", err)
	}

	return &StreamMerger{
		cacheDir:   cacheDir,
		tempDir:    tempDir,
		bufferSize: bufferSize,
		maxMemory:  maxMemory,
		activeJobs: make(map[string]*MergeJob),
		stats: &MergerStats{
			TotalJobs:     0,
			CompletedJobs: 0,
			FailedJobs:    0,
			TotalBytes:    0,
			MergedBytes:   0,
			AverageSpeed:  0,
			ActiveJobs:    0,
		},
	}, nil
}

// StartMergeJob 开始合并任务
func (sm *StreamMerger) StartMergeJob(ctx context.Context, layerDigest string, totalSize int64, chunks []*BlobChunk) (*MergeJob, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	// 检查是否已存在该任务
	if job, exists := sm.activeJobs[layerDigest]; exists {
		return job, nil
	}

	// 创建输出路径
	outputPath := filepath.Join(sm.cacheDir, layerDigest)
	tempPath := filepath.Join(sm.tempDir, layerDigest+".tmp")

	// 创建合并任务
	job := &MergeJob{
		LayerDigest:  layerDigest,
		TotalSize:    totalSize,
		Chunks:       chunks,
		OutputPath:   outputPath,
		TempPath:     tempPath,
		Progress:     0,
		Status:       MergeStatusPending,
		StartTime:    time.Now(),
		chunkMap:     make(map[int]*BlobChunk),
		completedMap: make(map[int]bool),
	}

	// 构建分片映射
	for _, chunk := range chunks {
		job.chunkMap[chunk.ChunkID] = chunk
	}

	sm.activeJobs[layerDigest] = job
	sm.updateStats(func(stats *MergerStats) {
		stats.TotalJobs++
		stats.ActiveJobs++
		stats.TotalBytes += totalSize
	})

	// 启动合并协程
	go sm.mergeChunks(ctx, job)

	return job, nil
}

// MergeAndStreamToWriter 流式合并并写入输出流
// 功能：从通道接收chunk并实时写入输出流，支持乱序chunk处理
// 参数：
//   - ctx: 上下文控制
//   - layerDigest: 层文件digest
//   - totalSize: 总大小
//   - totalChunks: 总分片数
//   - chunkCh: 接收chunk的通道
//   - writer: 输出流（如http.ResponseWriter）
//   - cacheFile: 缓存文件（同时写入）
//
// 返回：错误信息
func (sm *StreamMerger) MergeAndStreamToWriter(
	ctx context.Context,
	layerDigest string,
	totalSize int64,
	totalChunks int,
	chunkCh <-chan ChunkResult,
	writer io.Writer,
	cacheFile *os.File,
) error {
	digestShort := layerDigest[:12]
	startTime := time.Now()

	ulog.Info("开始流式合并Blob分片", logrus.Fields{
		"layerDigest":   digestShort,
		"totalSize":     ulog.FormatBytes(totalSize),
		"totalChunks":   totalChunks,
		"streamingMode": true,
	})

	// 创建MultiWriter，同时写入响应和缓存
	multiWriter := io.MultiWriter(writer, cacheFile)

	// 使用map存储乱序到达的chunk
	chunkBuffer := make(map[int][]byte)
	nextChunkID := 0 // 下一个期望的chunkID
	var writtenBytes int64
	var mu sync.Mutex

	// 处理从通道接收到的chunk
	for result := range chunkCh {
		if result.Error != nil {
			ulog.Error("流式合并时发现chunk下载失败", logrus.Fields{
				"layerDigest": digestShort,
				"chunkID":     result.ChunkID,
				"error":       result.Error.Error(),
			})
			return fmt.Errorf("chunk %d 下载失败: %w", result.ChunkID, result.Error)
		}

		mu.Lock()

		// 存储chunk到buffer
		chunkBuffer[result.ChunkID] = result.Data

		// 尝试写入所有顺序chunk
		for {
			data, exists := chunkBuffer[nextChunkID]
			if !exists {
				break // 下一个chunk还没到
			}

			// 写入MultiWriter（同时写入响应和缓存）
			n, err := multiWriter.Write(data)
			if err != nil {
				mu.Unlock()
				return fmt.Errorf("写入chunk %d 失败: %w", nextChunkID, err)
			}

			writtenBytes += int64(n)

			// 刷新响应（如果支持）
			if flusher, ok := writer.(http.Flusher); ok {
				flusher.Flush()
			}

			// 从 buffer 中删除已写入的chunk，释放内存
			delete(chunkBuffer, nextChunkID)
			nextChunkID++

			ulog.Debug("流式写入chunk成功", logrus.Fields{
				"layerDigest":  digestShort,
				"chunkID":      nextChunkID - 1,
				"chunkSize":    ulog.FormatBytes(int64(n)),
				"writtenBytes": ulog.FormatBytes(writtenBytes),
				"progress":     fmt.Sprintf("%.1f%%", float64(writtenBytes)*100/float64(totalSize)),
			})
		}

		mu.Unlock()
	}

	// 验证是否所有chunk都已写入
	if nextChunkID != totalChunks {
		return fmt.Errorf("合并不完整: 期望 %d 个chunk, 实际写入 %d 个", totalChunks, nextChunkID)
	}

	if writtenBytes != totalSize {
		return fmt.Errorf("大小不匹配: 期望 %d 字节, 实际写入 %d 字节", totalSize, writtenBytes)
	}

	totalDuration := time.Since(startTime)
	avgSpeed := float64(writtenBytes) / totalDuration.Seconds() / (1024 * 1024)

	ulog.Info("流式合并完成", logrus.Fields{
		"layerDigest":   digestShort,
		"totalChunks":   totalChunks,
		"writtenBytes":  ulog.FormatBytes(writtenBytes),
		"totalDuration": totalDuration.Truncate(time.Millisecond).String(),
		"avgSpeed":      fmt.Sprintf("%.1f MB/s", avgSpeed),
	})

	return nil
}

// StartMergeJobWithData 启动合并任务并提供分片数据
func (sm *StreamMerger) StartMergeJobWithData(ctx context.Context, layerDigest string, totalSize int64, chunkResults []ChunkResult) (*MergeJob, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	// 检查是否已存在该任务
	if job, exists := sm.activeJobs[layerDigest]; exists {
		return job, nil
	}

	// 创建输出路径
	outputPath := filepath.Join(sm.cacheDir, layerDigest)
	tempPath := filepath.Join(sm.tempDir, layerDigest+".tmp")

	// 转换ChunkResult为BlobChunk
	chunks := make([]*BlobChunk, len(chunkResults))
	for i, result := range chunkResults {
		chunks[i] = &BlobChunk{
			ChunkID: result.ChunkID,
			Start:   0, // 这些字段在合并时不需要
			End:     0,
			Size:    int64(len(result.Data)),
		}
	}

	// 创建合并任务
	job := &MergeJob{
		LayerDigest:  layerDigest,
		TotalSize:    totalSize,
		Chunks:       chunks,
		OutputPath:   outputPath,
		TempPath:     tempPath,
		Progress:     0,
		Status:       MergeStatusPending,
		StartTime:    time.Now(),
		chunkMap:     make(map[int]*BlobChunk),
		completedMap: make(map[int]bool),
		chunkData:    make(map[int][]byte), // 新增：存储分片数据
	}

	// 构建chunk映射和数据映射
	for i, result := range chunkResults {
		job.chunkMap[result.ChunkID] = chunks[i]
		job.chunkData[result.ChunkID] = result.Data
		job.completedMap[result.ChunkID] = true // 标记为已完成
	}

	sm.activeJobs[layerDigest] = job
	sm.updateStats(func(stats *MergerStats) {
		stats.TotalJobs++
		stats.ActiveJobs++
		stats.TotalBytes += totalSize
	})

	// 启动合并协程
	go sm.mergeChunksWithData(ctx, job)

	return job, nil
}

// mergeChunks 合并分片的核心逻辑
func (sm *StreamMerger) mergeChunks(ctx context.Context, job *MergeJob) {
	job.mu.Lock()
	job.Status = MergeStatusRunning
	job.mu.Unlock()

	defer func() {
		sm.mu.Lock()
		delete(sm.activeJobs, job.LayerDigest)
		sm.mu.Unlock()

		sm.updateStats(func(stats *MergerStats) {
			stats.ActiveJobs--
			if job.Status == MergeStatusCompleted {
				stats.CompletedJobs++
				stats.MergedBytes += job.TotalSize
			} else {
				stats.FailedJobs++
			}
		})
	}()

	// 创建临时文件
	tempFile, err := os.Create(job.TempPath)
	if err != nil {
		sm.setJobError(job, fmt.Errorf("创建临时文件失败: %v", err))
		return
	}
	defer tempFile.Close()

	// 预分配文件大小
	if err := tempFile.Truncate(job.TotalSize); err != nil {
		sm.setJobError(job, fmt.Errorf("预分配文件大小失败: %v", err))
		return
	}

	// 创建缓冲写入器
	writer := bufio.NewWriterSize(tempFile, sm.bufferSize)
	defer writer.Flush()

	// 按顺序合并分片
	if err := sm.mergeChunksSequentially(ctx, job, writer); err != nil {
		sm.setJobError(job, err)
		return
	}

	// 刷新缓冲区
	if err := writer.Flush(); err != nil {
		sm.setJobError(job, fmt.Errorf("刷新缓冲区失败: %v", err))
		return
	}

	// 关闭临时文件
	tempFile.Close()

	// 验证文件完整性
	if err := sm.verifyFileIntegrity(job); err != nil {
		sm.setJobError(job, err)
		return
	}

	// 移动到最终位置
	if err := os.Rename(job.TempPath, job.OutputPath); err != nil {
		sm.setJobError(job, fmt.Errorf("移动文件失败: %v", err))
		return
	}

	// 标记完成
	job.mu.Lock()
	job.Status = MergeStatusCompleted
	job.EndTime = time.Now()
	job.mu.Unlock()
}

// mergeChunksSequentially 按顺序合并分片
func (sm *StreamMerger) mergeChunksSequentially(ctx context.Context, job *MergeJob, writer *bufio.Writer) error {
	// 排序分片
	sortedChunks := make([]*BlobChunk, len(job.Chunks))
	copy(sortedChunks, job.Chunks)
	sort.Slice(sortedChunks, func(i, j int) bool {
		return sortedChunks[i].Start < sortedChunks[j].Start
	})

	buffer := make([]byte, sm.bufferSize)

	for _, chunk := range sortedChunks {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		// 等待分片下载完成
		if err := sm.waitForChunk(ctx, chunk); err != nil {
			return fmt.Errorf("等待分片 %d 下载失败: %v", chunk.ChunkID, err)
		}

		// 读取并写入分片数据
		if err := sm.copyChunkData(chunk, writer, buffer); err != nil {
			return fmt.Errorf("复制分片 %d 数据失败: %v", chunk.ChunkID, err)
		}

		// 更新进度
		job.mu.Lock()
		job.Progress += chunk.Size
		job.mu.Unlock()

		// 分片处理完成
	}

	return nil
}

// waitForChunk 等待分片下载完成
func (sm *StreamMerger) waitForChunk(ctx context.Context, chunk *BlobChunk) error {
	// BlobChunk只是静态分片信息，实际下载状态由外部管理
	// 这里简化为直接返回，实际状态检查应该在调用方处理
	return nil
}

// copyChunkData 复制分片数据到输出流
func (sm *StreamMerger) copyChunkData(chunk *BlobChunk, writer *bufio.Writer, buffer []byte) error {
	// BlobChunk只是分片元信息，实际数据复制应该由外部处理
	// 这里简化为占位符实现
	return fmt.Errorf("分片数据复制功能需要重新实现")
}

// mergeChunksWithData 使用已下载的分片数据进行合并
func (sm *StreamMerger) mergeChunksWithData(ctx context.Context, job *MergeJob) {
	digestShort := job.LayerDigest[:12]
	startTime := time.Now()

	ulog.Info("开始合并Blob分片", logrus.Fields{
		"layerDigest": digestShort,
		"totalSize":   ulog.FormatBytes(job.TotalSize),
		"totalChunks": len(job.chunkData),
		"tempPath":    job.TempPath,
		"outputPath":  job.OutputPath,
		"bufferSize":  ulog.FormatBytes(int64(sm.bufferSize)),
		"startTime":   startTime.Format("15:04:05.000"),
	})

	job.mu.Lock()
	job.Status = MergeStatusRunning
	job.mu.Unlock()

	defer func() {
		duration := time.Since(startTime)

		sm.mu.Lock()
		delete(sm.activeJobs, job.LayerDigest)
		sm.mu.Unlock()

		sm.updateStats(func(stats *MergerStats) {
			stats.ActiveJobs--
			if job.Status == MergeStatusCompleted {
				stats.CompletedJobs++
				stats.MergedBytes += job.TotalSize

				// 更新平均速度
				if duration.Seconds() > 0 {
					speed := float64(job.TotalSize) / duration.Seconds() / (1024 * 1024) // MB/s
					stats.AverageSpeed = (stats.AverageSpeed*float64(stats.CompletedJobs-1) + speed) / float64(stats.CompletedJobs)
				}

				ulog.Info("Blob分片合并完成", logrus.Fields{
					"layerDigest":   digestShort,
					"totalSize":     ulog.FormatBytes(job.TotalSize),
					"duration":      duration.Truncate(time.Millisecond).String(),
					"mergeSpeed":    fmt.Sprintf("%.1f MB/s", float64(job.TotalSize)/duration.Seconds()/(1024*1024)),
					"outputPath":    job.OutputPath,
					"completedTime": time.Now().Format("15:04:05.000"),
				})
			} else {
				stats.FailedJobs++

				ulog.Error("Blob分片合并失败", logrus.Fields{
					"layerDigest": digestShort,
					"totalSize":   ulog.FormatBytes(job.TotalSize),
					"duration":    duration.Truncate(time.Millisecond).String(),
					"error":       job.Error.Error(),
					"tempPath":    job.TempPath,
					"failureTime": time.Now().Format("15:04:05.000"),
				})
			}
		})
	}()

	// 创建临时文件
	ulog.Debug("创建临时合并文件", logrus.Fields{
		"layerDigest": digestShort,
		"tempPath":    job.TempPath,
	})

	tempFile, err := os.Create(job.TempPath)
	if err != nil {
		sm.setJobError(job, fmt.Errorf("创建临时文件失败: %v", err))
		return
	}
	defer tempFile.Close()

	// 预分配文件空间
	if err := tempFile.Truncate(job.TotalSize); err != nil {
		ulog.Warn("预分配文件空间失败", logrus.Fields{
			"layerDigest": digestShort,
			"totalSize":   ulog.FormatBytes(job.TotalSize),
			"error":       err.Error(),
		})
	} else {
		ulog.Debug("预分配文件空间成功", logrus.Fields{
			"layerDigest": digestShort,
			"totalSize":   ulog.FormatBytes(job.TotalSize),
		})
	}

	// 创建缓冲写入器
	writer := bufio.NewWriterSize(tempFile, sm.bufferSize)
	defer writer.Flush()

	ulog.Debug("开始顺序合并分片数据", logrus.Fields{
		"layerDigest": digestShort,
		"bufferSize":  ulog.FormatBytes(int64(sm.bufferSize)),
	})

	// 按ChunkID顺序合并分片
	if err := sm.mergeChunksDataSequentially(ctx, job, writer); err != nil {
		sm.setJobError(job, err)
		return
	}

	// 刷新缓冲区
	ulog.Debug("刷新写入缓冲区", logrus.Fields{
		"layerDigest": digestShort,
	})

	if err := writer.Flush(); err != nil {
		sm.setJobError(job, fmt.Errorf("刷新缓冲区失败: %v", err))
		return
	}

	// 关闭临时文件
	tempFile.Close()

	// 验证文件完整性
	ulog.Debug("验证合并文件完整性", logrus.Fields{
		"layerDigest": digestShort,
		"tempPath":    job.TempPath,
	})

	if err := sm.verifyFileIntegrity(job); err != nil {
		sm.setJobError(job, err)
		return
	}

	// 移动到最终位置
	ulog.Debug("移动文件到最终位置", logrus.Fields{
		"layerDigest": digestShort,
		"tempPath":    job.TempPath,
		"outputPath":  job.OutputPath,
	})

	if err := os.Rename(job.TempPath, job.OutputPath); err != nil {
		sm.setJobError(job, fmt.Errorf("移动文件失败: %v", err))
		return
	}

	// 标记完成
	job.mu.Lock()
	job.Status = MergeStatusCompleted
	job.EndTime = time.Now()
	job.mu.Unlock()
}

// mergeChunksDataSequentially 按顺序合并已下载的分片数据
func (sm *StreamMerger) mergeChunksDataSequentially(ctx context.Context, job *MergeJob, writer *bufio.Writer) error {
	digestShort := job.LayerDigest[:12]

	// 获取所有ChunkID并排序
	chunkIDs := make([]int, 0, len(job.chunkData))
	for chunkID := range job.chunkData {
		chunkIDs = append(chunkIDs, chunkID)
	}
	sort.Ints(chunkIDs)

	ulog.Info("开始顺序合并分片数据", logrus.Fields{
		"layerDigest": digestShort,
		"totalChunks": len(chunkIDs),
		"totalSize":   ulog.FormatBytes(job.TotalSize),
		"chunkOrder":  fmt.Sprintf("%v", chunkIDs),
		"startTime":   time.Now().Format("15:04:05.000"),
	})

	var mergedBytes int64
	startTime := time.Now()

	for i, chunkID := range chunkIDs {
		select {
		case <-ctx.Done():
			ulog.Warn("分片合并被取消", logrus.Fields{
				"layerDigest":     digestShort,
				"chunkID":         chunkID,
				"processedChunks": i,
				"totalChunks":     len(chunkIDs),
				"mergedBytes":     ulog.FormatBytes(mergedBytes),
				"reason":          "context cancelled",
			})
			return ctx.Err()
		default:
		}

		// 获取分片数据
		data, exists := job.chunkData[chunkID]
		if !exists {
			ulog.Error("分片数据不存在", logrus.Fields{
				"layerDigest": digestShort,
				"chunkID":     chunkID,
				"chunkIndex":  i,
				"totalChunks": len(chunkIDs),
				"error":       "chunk data missing",
			})
			return fmt.Errorf("分片 %d 数据不存在", chunkID)
		}

		chunkStartTime := time.Now()

		// 写入分片数据
		if _, err := writer.Write(data); err != nil {
			ulog.Error("写入分片数据失败", logrus.Fields{
				"layerDigest": digestShort,
				"chunkID":     chunkID,
				"chunkIndex":  i,
				"chunkSize":   ulog.FormatBytes(int64(len(data))),
				"error":       err.Error(),
				"duration":    time.Since(chunkStartTime).String(),
			})
			return fmt.Errorf("写入分片 %d 数据失败: %v", chunkID, err)
		}

		mergedBytes += int64(len(data))
		chunkDuration := time.Since(chunkStartTime)

		// 更新进度
		job.mu.Lock()
		job.Progress += int64(len(data))
		currentProgress := job.Progress
		job.mu.Unlock()

		// 记录分片合并成功
		ulog.Debug("分片合并成功", logrus.Fields{
			"layerDigest":   digestShort,
			"chunkID":       chunkID,
			"chunkIndex":    i + 1,
			"totalChunks":   len(chunkIDs),
			"chunkSize":     ulog.FormatBytes(int64(len(data))),
			"mergedBytes":   ulog.FormatBytes(mergedBytes),
			"totalSize":     ulog.FormatBytes(job.TotalSize),
			"progress":      fmt.Sprintf("%.1f%%", float64(currentProgress)*100/float64(job.TotalSize)),
			"chunkDuration": chunkDuration.String(),
			"writeSpeed":    fmt.Sprintf("%.2f MB/s", float64(len(data))/1024/1024/chunkDuration.Seconds()),
		})

		// 每10个分片或每秒记录一次进度
		if (i+1)%10 == 0 || time.Since(startTime) > time.Second {
			elapsed := time.Since(startTime)
			avgSpeed := float64(mergedBytes) / 1024 / 1024 / elapsed.Seconds()

			ulog.Info("分片合并进度", logrus.Fields{
				"layerDigest":     digestShort,
				"processedChunks": i + 1,
				"totalChunks":     len(chunkIDs),
				"mergedBytes":     ulog.FormatBytes(mergedBytes),
				"totalSize":       ulog.FormatBytes(job.TotalSize),
				"progress":        fmt.Sprintf("%.1f%%", float64(currentProgress)*100/float64(job.TotalSize)),
				"elapsed":         elapsed.String(),
				"avgSpeed":        fmt.Sprintf("%.2f MB/s", avgSpeed),
				"eta":             fmt.Sprintf("%.1fs", float64(job.TotalSize-currentProgress)/1024/1024/avgSpeed),
			})
			startTime = time.Now() // 重置计时器
		}
	}

	totalDuration := time.Since(startTime)
	finalSpeed := float64(mergedBytes) / 1024 / 1024 / totalDuration.Seconds()

	ulog.Info("分片数据合并完成", logrus.Fields{
		"layerDigest":   digestShort,
		"totalChunks":   len(chunkIDs),
		"mergedBytes":   ulog.FormatBytes(mergedBytes),
		"totalSize":     ulog.FormatBytes(job.TotalSize),
		"duration":      totalDuration.String(),
		"avgSpeed":      fmt.Sprintf("%.2f MB/s", finalSpeed),
		"completedTime": time.Now().Format("15:04:05.000"),
	})

	return nil
}

// verifyFileIntegrity 验证文件完整性
func (sm *StreamMerger) verifyFileIntegrity(job *MergeJob) error {
	file, err := os.Open(job.TempPath)
	if err != nil {
		return fmt.Errorf("打开文件失败: %v", err)
	}
	defer file.Close()

	// 检查文件大小
	stat, err := file.Stat()
	if err != nil {
		return fmt.Errorf("获取文件信息失败: %v", err)
	}

	if stat.Size() != job.TotalSize {
		return fmt.Errorf("文件大小不匹配: 期望 %d, 实际 %d", job.TotalSize, stat.Size())
	}

	// 计算SHA256校验和（如果需要）
	if job.LayerDigest != "" {
		hash := sha256.New()
		if _, err := io.Copy(hash, file); err != nil {
			return fmt.Errorf("计算校验和失败: %v", err)
		}

		expectedDigest := job.LayerDigest
		if len(expectedDigest) > 7 && expectedDigest[:7] == "sha256:" {
			expectedDigest = expectedDigest[7:]
		}

		actualDigest := fmt.Sprintf("%x", hash.Sum(nil))
		if actualDigest != expectedDigest {
			return fmt.Errorf("校验和不匹配: 期望 %s, 实际 %s", expectedDigest, actualDigest)
		}
	}

	return nil
}

// setJobError 设置任务错误
func (sm *StreamMerger) setJobError(job *MergeJob, err error) {
	job.mu.Lock()
	job.Status = MergeStatusFailed
	job.Error = err
	job.EndTime = time.Now()
	job.mu.Unlock()

	// 清理临时文件
	os.Remove(job.TempPath)
}

// GetJobStatus 获取任务状态
func (sm *StreamMerger) GetJobStatus(layerDigest string) (*MergeJob, bool) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	job, exists := sm.activeJobs[layerDigest]
	return job, exists
}

// WaitForJob 等待任务完成
func (sm *StreamMerger) WaitForJob(ctx context.Context, layerDigest string) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			job, exists := sm.GetJobStatus(layerDigest)
			if !exists {
				// 检查文件是否已存在
				outputPath := filepath.Join(sm.cacheDir, layerDigest)
				if _, err := os.Stat(outputPath); err == nil {
					return nil
				}
				return fmt.Errorf("任务不存在")
			}

			job.mu.RLock()
			status := job.Status
			err := job.Error
			job.mu.RUnlock()

			switch status {
			case MergeStatusCompleted:
				return nil
			case MergeStatusFailed:
				return fmt.Errorf("合并失败: %v", err)
			}
		}
	}
}

// GetStats 获取统计信息
func (sm *StreamMerger) GetStats() *MergerStats {
	sm.stats.mu.RLock()
	defer sm.stats.mu.RUnlock()

	// 计算平均速度
	if sm.stats.CompletedJobs > 0 {
		totalTime := time.Since(time.Now().Add(-time.Hour)) // 简化计算
		sm.stats.AverageSpeed = float64(sm.stats.MergedBytes) / (1024 * 1024) / totalTime.Seconds()
	}

	return &MergerStats{
		TotalJobs:     sm.stats.TotalJobs,
		CompletedJobs: sm.stats.CompletedJobs,
		FailedJobs:    sm.stats.FailedJobs,
		TotalBytes:    sm.stats.TotalBytes,
		MergedBytes:   sm.stats.MergedBytes,
		AverageSpeed:  sm.stats.AverageSpeed,
		ActiveJobs:    sm.stats.ActiveJobs,
	}
}

// updateStats 更新统计信息
func (sm *StreamMerger) updateStats(updateFunc func(*MergerStats)) {
	sm.stats.mu.Lock()
	defer sm.stats.mu.Unlock()
	updateFunc(sm.stats)
}

// CleanupTempFiles 清理临时文件
func (sm *StreamMerger) CleanupTempFiles() error {
	return os.RemoveAll(sm.tempDir)
}

// Close 关闭合并器
func (sm *StreamMerger) Close() error {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	// 等待所有活跃任务完成
	for len(sm.activeJobs) > 0 {
		time.Sleep(100 * time.Millisecond)
	}

	// 清理临时文件
	return sm.CleanupTempFiles()
}
