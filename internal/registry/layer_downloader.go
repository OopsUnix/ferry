package registry

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"sort"
	"sync"
	"time"

	"docker-relay-service/internal/config"
	ulog "docker-relay-service/internal/utils"

	"github.com/sirupsen/logrus"
)

const (
	// DefaultChunkSize 默认分片大小 4MB
	DefaultChunkSize = 4 * 1024 * 1024
	// MaxRetries 最大重试次数
	MaxRetries = 3
	// RetryDelay 重试延迟
	RetryDelay = time.Second
)

// BlobChunk Blob分片信息
type BlobChunk struct {
	ChunkID     int    `json:"chunkId"`     // 分片ID
	Start       int64  `json:"start"`       // 起始字节位置
	End         int64  `json:"end"`         // 结束字节位置
	Size        int64  `json:"size"`        // 分片大小
	MirrorURL   string `json:"mirrorUrl"`   // 分配的镜源URL
	RangeHeader string `json:"rangeHeader"` // Range请求头
}

// ChunkDownloadTask 分片下载任务
type ChunkDownloadTask struct {
	BlobDigest  string `json:"blobDigest"`  // Blob digest
	BlobIndex   int    `json:"blobIndex"`   // Blob序号（两位编号）
	TaskID      string `json:"taskId"`      // 任务ID（worker-blob-chunk）
	ChunkID     int    `json:"chunkId"`     // 分片ID
	Start       int64  `json:"start"`       // 起始位置
	End         int64  `json:"end"`         // 结束位置
	MirrorURL   string `json:"mirrorUrl"`   // 镜源URL
	Repository  string `json:"repository"`  // 仓库名
	RangeHeader string `json:"rangeHeader"` // Range请求头
	Retry       int    `json:"retry"`       // 重试次数
	WorkerID    int    `json:"workerId"`    // 工作线程ID
}

// ChunkResult 分片下载结果
type ChunkResult struct {
	ChunkID   int           `json:"chunkId"`   // 分片ID
	Data      []byte        `json:"data"`      // 分片数据
	Error     error         `json:"error"`     // 错误信息
	Duration  time.Duration `json:"duration"`  // 下载耗时
	MirrorURL string        `json:"mirrorUrl"` // 使用的镜源
	Size      int64         `json:"size"`      // 实际下载大小
}

// BlobChunkStrategy Blob分片策略
type BlobChunkStrategy struct {
	BlobDigest string      `json:"blobDigest"` // Blob的digest
	BlobSize   int64       `json:"blobSize"`   // Blob总大小
	ChunkSize  int64       `json:"chunkSize"`  // 固定chunk大小
	ChunkCount int         `json:"chunkCount"` // 分片数量
	Chunks     []BlobChunk `json:"chunks"`     // 分片列表
}

// MirrorBalancer 镜源负载均衡器
type MirrorBalancer struct {
	mirrors     []string                      // 镜源列表
	performance map[string]*MirrorPerformance // 镜源性能统计
	mu          sync.RWMutex                  // 保护并发访问
}

// MirrorPerformance 镜源性能统计
type MirrorPerformance struct {
	URL                 string        `json:"url"`                 // 镜源URL
	TotalRequests       int64         `json:"totalRequests"`       // 总请求数
	SuccessCount        int64         `json:"successCount"`        // 成功次数
	FailureCount        int64         `json:"failureCount"`        // 失败次数
	ConsecutiveFailures int           `json:"consecutiveFailures"` // 连续失败次数
	DisabledUntil       time.Time     `json:"disabledUntil"`       // 禁用截止时间
	AvgDuration         time.Duration `json:"avgDuration"`         // 平均响应时间
	LastUsed            time.Time     `json:"lastUsed"`            // 最后使用时间
	Weight              float64       `json:"weight"`              // 权重分数
}

// BlobChunkDownloader Blob分片下载器
type BlobChunkDownloader struct {
	mirrors        []string              // 镜源列表
	connectionPool *MirrorConnectionPool // 镜源连接池管理器
	balancer       *MirrorBalancer       // 负载均衡器
	maxConcurrency int                   // 最大并发数
	chunkSize      int64                 // 分片大小
}

// NewMirrorBalancer 创建镜源负载均衡器
func NewMirrorBalancer(mirrors []string) *MirrorBalancer {
	performance := make(map[string]*MirrorPerformance)

	for _, mirror := range mirrors {
		performance[mirror] = &MirrorPerformance{
			URL:                 mirror,
			TotalRequests:       0,
			SuccessCount:        0,
			FailureCount:        0,
			ConsecutiveFailures: 0,
			DisabledUntil:       time.Time{},
			AvgDuration:         0,
			LastUsed:            time.Time{},
			Weight:              1.0, // 初始权重
		}
	}

	return &MirrorBalancer{
		mirrors:     mirrors,
		performance: performance,
	}
}

// UpdateMirrorStats 更新镜源性能统计
func (mb *MirrorBalancer) UpdateMirrorStats(mirrorURL string, duration time.Duration, success bool) {
	mb.mu.Lock()
	defer mb.mu.Unlock()

	perf, exists := mb.performance[mirrorURL]
	if !exists {
		return
	}

	perf.TotalRequests++
	perf.LastUsed = time.Now()

	if success {
		perf.SuccessCount++
		// 成功时重置连续失败计数和禁用状态
		if perf.ConsecutiveFailures > 0 {
			ulog.Info("镜源恢复成功", logrus.Fields{
				"mirrorURL":           mirrorURL,
				"consecutiveFailures": perf.ConsecutiveFailures,
			})
		}
		perf.ConsecutiveFailures = 0
		perf.DisabledUntil = time.Time{}
	} else {
		perf.FailureCount++
		perf.ConsecutiveFailures++

		// 连续失败 5 次触发熔断
		if perf.ConsecutiveFailures >= 5 {
			perf.DisabledUntil = time.Now().Add(24 * time.Hour)
			ulog.Warn("镜源由于连续失败被熔断禁用", logrus.Fields{
				"mirrorURL":           mirrorURL,
				"consecutiveFailures": perf.ConsecutiveFailures,
				"disabledUntil":       perf.DisabledUntil.Format(time.RFC3339),
			})
		}
	}

	// 更新平均响应时间 (指数移动平均)
	if perf.AvgDuration == 0 {
		perf.AvgDuration = duration
	} else {
		perf.AvgDuration = time.Duration(float64(perf.AvgDuration)*0.8 + float64(duration)*0.2)
	}

	// 计算权重分数 (成功率 * 速度因子)
	successRate := float64(perf.SuccessCount) / float64(perf.TotalRequests)
	speedFactor := 1.0 / (float64(perf.AvgDuration.Milliseconds()) + 1)
	perf.Weight = successRate * speedFactor * 1000 // 放大权重便于比较
}

// SelectBestMirror 选择最佳镜源
func (mb *MirrorBalancer) SelectBestMirror() string {
	mb.mu.RLock()
	defer mb.mu.RUnlock()

	if len(mb.mirrors) == 0 {
		return ""
	}

	now := time.Now()

	// 按权重排序选择最佳镜源
	type mirrorWeight struct {
		url    string
		weight float64
	}

	weights := make([]mirrorWeight, 0, len(mb.mirrors))
	disabledCount := 0

	for _, mirror := range mb.mirrors {
		if perf, exists := mb.performance[mirror]; exists {
			// 检查是否在禁用期
			if !perf.DisabledUntil.IsZero() && now.Before(perf.DisabledUntil) {
				disabledCount++
				continue
			}
			weights = append(weights, mirrorWeight{
				url:    mirror,
				weight: perf.Weight,
			})
		}
	}

	// 如果所有源都被熔断了，作为兜底，尝试权重最高的一个源
	if len(weights) == 0 && disabledCount > 0 {
		ulog.Warn("所有可用镜源均已熔断，尝试使用历史权重最高的源作为兜底", logrus.Fields{
			"disabledCount": disabledCount,
		})
		for _, mirror := range mb.mirrors {
			if perf, exists := mb.performance[mirror]; exists {
				weights = append(weights, mirrorWeight{
					url:    mirror,
					weight: perf.Weight,
				})
			}
		}
	}

	if len(weights) == 0 {
		return mb.mirrors[0]
	}

	// 按权重降序排序
	sort.Slice(weights, func(i, j int) bool {
		return weights[i].weight > weights[j].weight
	})

	return weights[0].url
}

// NewBlobChunkDownloader 创建Blob分片下载器
// NewBlobChunkDownloader 创建Blob分片下载器（创建新的连接池）
func NewBlobChunkDownloader(mirrors []string, maxConnections int) *BlobChunkDownloader {
	maxConcurrency := len(mirrors) * maxConnections

	// 使用配置的chunk大小，如果配置未初始化则使用默认值
	chunkSize := int64(DefaultChunkSize)
	if config.IsInitialized() {
		chunkSize = config.GetChunkSizeInBytes()
	}

	ulog.Info("创建Blob分片下载器", logrus.Fields{
		"chunkSize":      chunkSize,
		"maxConcurrency": maxConcurrency,
		"mirrors":        len(mirrors),
	})

	// 创建连接池管理器
	connectionPool := NewMirrorConnectionPool(mirrors, maxConnections)

	return &BlobChunkDownloader{
		mirrors:        mirrors,
		connectionPool: connectionPool,
		balancer:       NewMirrorBalancer(mirrors),
		maxConcurrency: len(mirrors) * maxConnections, // 总并发数
		chunkSize:      chunkSize,
	}
}

// NewBlobChunkDownloaderWithPool 创建Blob分片下载器（复用现有连接池）
func NewBlobChunkDownloaderWithPool(mirrors []string, connectionPool *MirrorConnectionPool) *BlobChunkDownloader {
	maxConcurrency := len(mirrors) * 4 // 假设每个镜源4个连接

	// 使用配置的chunk大小，如果配置未初始化则使用默认值
	chunkSize := int64(DefaultChunkSize)
	if config.IsInitialized() {
		chunkSize = config.GetChunkSizeInBytes()
	}

	ulog.Info("创建Blob分片下载器（复用连接池）", logrus.Fields{
		"chunkSize":      chunkSize,
		"maxConcurrency": maxConcurrency,
		"mirrors":        len(mirrors),
	})

	return &BlobChunkDownloader{
		mirrors:        mirrors,
		connectionPool: connectionPool,
		balancer:       NewMirrorBalancer(mirrors),
		maxConcurrency: maxConcurrency,
		chunkSize:      chunkSize,
	}
}

// calculateDynamicChunkSize 根据Blob大小动态计算分片大小
func (bcd *BlobChunkDownloader) calculateDynamicChunkSize(blobSize int64) int64 {
	// 如果文件小于 8MB，不进行分片（返回文件总大小）
	if blobSize < 8*1024*1024 {
		return blobSize
	}

	// 目标并发度：镜源数量 * 2 (每个镜源承担2个并发请求)
	targetConcurrency := int64(len(bcd.mirrors) * 2)
	if targetConcurrency == 0 {
		targetConcurrency = 1
	}

	// 计算建议的分片大小
	suggestedSize := blobSize / targetConcurrency

	// 限制分片大小在 2MB 到 32MB 之间
	minSize := int64(2 * 1024 * 1024)
	maxSize := int64(32 * 1024 * 1024)

	if suggestedSize < minSize {
		return minSize
	}
	if suggestedSize > maxSize {
		return maxSize
	}

	return suggestedSize
}

// CalculateBlobChunks 计算Blob分片策略
func (bcd *BlobChunkDownloader) CalculateBlobChunks(blobSize int64) BlobChunkStrategy {
	// 动态计算本次下载的分片大小
	chunkSize := bcd.calculateDynamicChunkSize(blobSize)

	chunkCount := int((blobSize + chunkSize - 1) / chunkSize) // 向上取整
	chunks := make([]BlobChunk, chunkCount)

	// 判断是否需要分片
	needChunking := chunkCount > 1

	for i := 0; i < chunkCount; i++ {
		start := int64(i) * chunkSize
		end := start + chunkSize - 1
		if end >= blobSize {
			end = blobSize - 1
		}

		// 轮询分配镜源
		mirrorIndex := i % len(bcd.mirrors)
		mirrorURL := bcd.mirrors[mirrorIndex]

		chunks[i] = BlobChunk{
			ChunkID:     i,
			Start:       start,
			End:         end,
			Size:        end - start + 1,
			MirrorURL:   mirrorURL,
			RangeHeader: fmt.Sprintf("bytes=%d-%d", start, end),
		}

		// 记录分片分配详情
		if needChunking {
			ulog.Debug("分片分配", logrus.Fields{
				"chunkID":    i,
				"chunkRange": fmt.Sprintf("%d-%d", start, end),
				"chunkSize":  ulog.FormatBytes(end - start + 1),
				"mirrorURL":  mirrorURL,
			})
		}
	}

	return BlobChunkStrategy{
		BlobSize:   blobSize,
		ChunkSize:  chunkSize,
		ChunkCount: chunkCount,
		Chunks:     chunks,
	}
}

// DownloadBlobChunks 下载Blob分片（批处理模式，返回所有结果）
func (bcd *BlobChunkDownloader) DownloadBlobChunks(
	ctx context.Context,
	repo string,
	blobInfo BlobInfo,
	chunks []BlobChunk,
) ([]ChunkResult, error) {
	startTime := time.Now()
	digestShort := blobInfo.Digest[:12]

	// 计算总大小和分块统计
	var totalSize int64
	mirrorAllocation := make(map[string][]int) // 镜源 -> 分配的chunk ID列表
	for _, chunk := range chunks {
		totalSize += chunk.Size
		mirrorAllocation[chunk.MirrorURL] = append(mirrorAllocation[chunk.MirrorURL], chunk.ChunkID)
	}

	// 输出下载开始信息
	ulog.Info("开始下载Blob分片", logrus.Fields{
		"repository":    repo,
		"digest":        blobInfo.Digest[:12],
		"blobSize":      ulog.FormatBytes(blobInfo.Size),
		"totalChunks":   len(chunks),
		"mirrorCount":   len(bcd.mirrors),
		"estimatedTime": ulog.EstimateDownloadTime(totalSize, len(chunks)),
		"startTime":     startTime.Format("15:04:05.000"),
	})

	// 输出镜源任务分配详情（Debug级别）
	for mirrorURL, chunkIDs := range mirrorAllocation {
		var chunkRanges []string
		var allocatedSize int64
		for _, chunkID := range chunkIDs {
			chunk := chunks[chunkID]
			chunkRanges = append(chunkRanges, fmt.Sprintf("%d-%d", chunk.Start, chunk.End))
			allocatedSize += chunk.Size
		}

		ulog.Debug("镜源任务分配", logrus.Fields{
			"mirrorURL":     mirrorURL,
			"blobNum":       fmt.Sprintf("%02d", blobInfo.Index),
			"taskCount":     len(chunkIDs),
			"allocatedSize": ulog.FormatBytes(allocatedSize),
			"chunkRanges":   chunkRanges,
		})
	}

	// 创建任务和结果通道
	taskCh := make(chan ChunkDownloadTask, len(chunks))
	resultCh := make(chan ChunkResult, len(chunks))

	// 启动工作协程
	workerCount := min(bcd.maxConcurrency, len(chunks))
	var wg sync.WaitGroup

	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			ulog.Debug("启动下载工作协程", logrus.Fields{
				"workerID":   fmt.Sprintf("%02d", workerID),
				"blobNum":    fmt.Sprintf("%02d", blobInfo.Index),
				"blobDigest": digestShort,
			})
			bcd.chunkDownloadWorker(ctx, workerID, taskCh, resultCh)
		}(i + 1) // 工作线程ID从1开始
	}

	// 分发下载任务
	go func() {
		defer close(taskCh)
		for _, chunk := range chunks {
			task := ChunkDownloadTask{
				BlobDigest:  blobInfo.Digest,
				BlobIndex:   blobInfo.Index,
				ChunkID:     chunk.ChunkID,
				Start:       chunk.Start,
				End:         chunk.End,
				MirrorURL:   chunk.MirrorURL,
				Repository:  repo,
				RangeHeader: chunk.RangeHeader,
				Retry:       0,
			}

			ulog.Debug("分发下载任务", logrus.Fields{
				"blobNum":    fmt.Sprintf("%02d", blobInfo.Index),
				"blobDigest": digestShort,
				"chunkID":    chunk.ChunkID,
				"chunkRange": fmt.Sprintf("%d-%d", chunk.Start, chunk.End),
				"chunkSize":  ulog.FormatBytes(chunk.Size),
				"mirrorURL":  chunk.MirrorURL,
				"taskTime":   time.Now().Format("15:04:05.000"),
			})

			select {
			case taskCh <- task:
			case <-ctx.Done():
				ulog.Warn("任务分发被取消", logrus.Fields{
					"blobNum":    fmt.Sprintf("%02d", blobInfo.Index),
					"blobDigest": digestShort,
					"chunkID":    chunk.ChunkID,
					"reason":     "context cancelled",
				})
				return
			}
		}
	}()

	// 等待所有工作协程完成
	go func() {
		wg.Wait()
		close(resultCh)
	}()

	// 收集结果并实时追踪进度
	results := make([]ChunkResult, len(chunks))
	var successCount, failureCount int
	var downloadedBytes int64

	// 镜源统计信息
	mirrorStats := make(map[string]*struct {
		successCount    int
		failureCount    int
		downloadedBytes int64
		totalDuration   time.Duration
	})

	progressTicker := time.NewTicker(2 * time.Second) // 每2秒报告一次进度
	defer progressTicker.Stop()

	// 启动进度监控协程
	progressDone := make(chan bool)
	go func() {
		for {
			select {
			case <-progressTicker.C:
				if downloadedBytes > 0 {
					progress := float64(downloadedBytes) / float64(totalSize) * 100
					elapsed := time.Since(startTime)
					speed := float64(downloadedBytes) / elapsed.Seconds() / (1024 * 1024) // MB/s

					ulog.Info("下载进度更新", logrus.Fields{
						"blobDigest":      digestShort,
						"progress":        fmt.Sprintf("%.1f%%", progress),
						"downloadedBytes": ulog.FormatBytes(downloadedBytes),
						"totalBytes":      ulog.FormatBytes(totalSize),
						"currentSpeed":    fmt.Sprintf("%.1f MB/s", speed),
						"elapsed":         elapsed.Truncate(time.Millisecond).String(),
						"successChunks":   successCount,
						"failedChunks":    failureCount,
					})
				}
			case <-progressDone:
				return
			}
		}
	}()

	for result := range resultCh {
		results[result.ChunkID] = result

		// 获取对应的任务信息
		chunk := chunks[result.ChunkID]

		// 初始化镜源统计
		if mirrorStats[result.MirrorURL] == nil {
			mirrorStats[result.MirrorURL] = &struct {
				successCount    int
				failureCount    int
				downloadedBytes int64
				totalDuration   time.Duration
			}{}
		}

		// 更新镜源统计
		mirrorStats[result.MirrorURL].totalDuration += result.Duration

		if result.Error != nil {
			failureCount++
			mirrorStats[result.MirrorURL].failureCount++

			ulog.Error("分片下载失败", logrus.Fields{
				"blobDigest":  digestShort,
				"chunkID":     result.ChunkID,
				"chunkRange":  fmt.Sprintf("%d-%d", chunk.Start, chunk.End),
				"mirrorURL":   result.MirrorURL,
				"error":       result.Error.Error(),
				"duration":    result.Duration.Truncate(time.Millisecond).String(),
				"retryCount":  0, // TODO: 从task中获取实际重试次数
				"failureTime": time.Now().Format("15:04:05.000"),
				"failureType": classifyError(result.Error),
			})
		} else {
			successCount++
			downloadedBytes += result.Size
			mirrorStats[result.MirrorURL].successCount++
			mirrorStats[result.MirrorURL].downloadedBytes += result.Size

			speed := float64(result.Size) / result.Duration.Seconds() / (1024 * 1024) // MB/s

			ulog.Debug("分片下载成功", logrus.Fields{
				"blobDigest":    digestShort,
				"chunkID":       result.ChunkID,
				"chunkRange":    fmt.Sprintf("%d-%d", chunk.Start, chunk.End),
				"chunkSize":     ulog.FormatBytes(result.Size),
				"mirrorURL":     result.MirrorURL,
				"duration":      result.Duration.Truncate(time.Millisecond).String(),
				"speed":         fmt.Sprintf("%.1f MB/s", speed),
				"completedTime": time.Now().Format("15:04:05.000"),
			})
		}
	}

	// 停止进度监控
	close(progressDone)

	totalDuration := time.Since(startTime)
	avgSpeed := float64(downloadedBytes) / totalDuration.Seconds() / (1024 * 1024) // MB/s

	// 记录基本完成信息
	ulog.Info("Blob分片下载完成", logrus.Fields{
		"blobDigest":     digestShort,
		"successChunks":  successCount,
		"failedChunks":   failureCount,
		"totalChunks":    len(chunks),
		"downloadedSize": ulog.FormatBytes(downloadedBytes),
		"totalSize":      ulog.FormatBytes(totalSize),
		"totalDuration":  totalDuration.Truncate(time.Millisecond).String(),
		"avgSpeed":       fmt.Sprintf("%.1f MB/s", avgSpeed),
		"successRate":    fmt.Sprintf("%.1f%%", float64(successCount)/float64(len(chunks))*100),
		"completedTime":  time.Now().Format("15:04:05.000"),
	})

	// 记录详细的镜源统计
	ulog.Debug("镜源性能统计", logrus.Fields{
		"blobDigest":   digestShort,
		"totalMirrors": len(mirrorStats),
	})

	for mirrorURL, stats := range mirrorStats {
		totalRequests := stats.successCount + stats.failureCount
		successRate := float64(0)
		avgSpeed := float64(0)
		avgDuration := time.Duration(0)

		if totalRequests > 0 {
			successRate = float64(stats.successCount) / float64(totalRequests) * 100
			avgDuration = stats.totalDuration / time.Duration(totalRequests)
		}

		if stats.totalDuration.Seconds() > 0 {
			avgSpeed = float64(stats.downloadedBytes) / stats.totalDuration.Seconds() / (1024 * 1024)
		}

		ulog.Debug("镜源详细统计", logrus.Fields{
			"blobDigest":      digestShort,
			"mirrorURL":       mirrorURL,
			"successCount":    stats.successCount,
			"failureCount":    stats.failureCount,
			"totalRequests":   totalRequests,
			"successRate":     fmt.Sprintf("%.1f%%", successRate),
			"downloadedBytes": ulog.FormatBytes(stats.downloadedBytes),
			"avgDuration":     avgDuration.Truncate(time.Millisecond).String(),
			"avgSpeed":        fmt.Sprintf("%.1f MB/s", avgSpeed),
		})
	}

	if failureCount > 0 {
		return results, fmt.Errorf("有 %d 个分片下载失败", failureCount)
	}

	return results, nil
}

// DownloadBlobChunksStreaming 流式下载Blob分片（通过channel实时传递chunk）
// 功能：边下载边通过channel传递已完成的chunk，支持流式处理
// 参数：
//   - ctx: 上下文控制
//   - repo: 仓库名
//   - blobInfo: Blob信息
//   - chunks: 分片列表
//   - chunkCh: 用于传递已下载chunk的channel（调用方需要close）
//
// 返回：错误信息（如果有）
func (bcd *BlobChunkDownloader) DownloadBlobChunksStreaming(
	ctx context.Context,
	repo string,
	blobInfo BlobInfo,
	chunks []BlobChunk,
	chunkCh chan<- ChunkResult,
) error {
	startTime := time.Now()
	digestShort := blobInfo.Digest[:12]

	// 计算总大小和分块统计
	var totalSize int64
	mirrorAllocation := make(map[string][]int)
	for _, chunk := range chunks {
		totalSize += chunk.Size
		mirrorAllocation[chunk.MirrorURL] = append(mirrorAllocation[chunk.MirrorURL], chunk.ChunkID)
	}

	ulog.Info("开始流式下载Blob分片", logrus.Fields{
		"repository":    repo,
		"digest":        blobInfo.Digest[:12],
		"blobSize":      ulog.FormatBytes(blobInfo.Size),
		"totalChunks":   len(chunks),
		"mirrorCount":   len(bcd.mirrors),
		"streamingMode": true,
	})

	// 创建任务通道
	taskCh := make(chan ChunkDownloadTask, len(chunks))

	// 启动工作协程
	workerCount := min(bcd.maxConcurrency, len(chunks))
	var wg sync.WaitGroup

	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			bcd.chunkDownloadWorkerStreaming(ctx, workerID, taskCh, chunkCh)
		}(i + 1)
	}

	// 分发下载任务
	go func() {
		defer close(taskCh)
		for _, chunk := range chunks {
			task := ChunkDownloadTask{
				BlobDigest:  blobInfo.Digest,
				BlobIndex:   blobInfo.Index,
				ChunkID:     chunk.ChunkID,
				Start:       chunk.Start,
				End:         chunk.End,
				MirrorURL:   chunk.MirrorURL,
				Repository:  repo,
				RangeHeader: chunk.RangeHeader,
				Retry:       0,
			}

			select {
			case taskCh <- task:
			case <-ctx.Done():
				return
			}
		}
	}()

	// 等待所有工作协程完成
	wg.Wait()

	totalDuration := time.Since(startTime)
	ulog.Info("Blob分片流式下载完成", logrus.Fields{
		"blobDigest":    digestShort,
		"totalChunks":   len(chunks),
		"totalDuration": totalDuration.Truncate(time.Millisecond).String(),
	})

	return nil
}

// chunkDownloadWorkerStreaming 流式下载工作协程
func (bcd *BlobChunkDownloader) chunkDownloadWorkerStreaming(
	ctx context.Context,
	workerID int,
	taskCh <-chan ChunkDownloadTask,
	chunkCh chan<- ChunkResult,
) {
	for task := range taskCh {
		task.WorkerID = workerID
		task.TaskID = fmt.Sprintf("%02d-%02d-%03d", workerID, task.BlobIndex, task.ChunkID)

		result := bcd.downloadChunkWithRetry(ctx, task)

		// 立即通过channel发送结果
		select {
		case chunkCh <- result:
		case <-ctx.Done():
			return
		}
	}
}

// chunkDownloadWorker 分片下载工作协程
//
// 功能：
// - 从任务通道接收 ChunkDownloadTask，设置工作线程ID与任务ID
// - 调用重试下载逻辑处理分片下载
// - 输出线程任务开始与结束的详细日志（含 taskID、layerNum、chunkID 等）
// - 将下载结果写入结果通道，支持取消（ctx.Done）
//
// 参数：
// - ctx: 上下文，用于取消与超时控制
// - workerID: 工作协程编号（从 1 开始）
// - taskCh: 分片下载任务通道
// - resultCh: 下载结果通道
//
// 返回：无（通过通道返回结果）
func (bcd *BlobChunkDownloader) chunkDownloadWorker(
	ctx context.Context,
	workerID int,
	taskCh <-chan ChunkDownloadTask,
	resultCh chan<- ChunkResult,
) {
	for task := range taskCh {
		// 设置工作线程ID
		task.WorkerID = workerID
		// 生成任务ID（workerID-blobIndex-chunkID）
		task.TaskID = fmt.Sprintf("%02d-%02d-%03d", workerID, task.BlobIndex, task.ChunkID)

		// 记录任务开始
		digestShort := task.BlobDigest[:12]
		ulog.Debug("线程任务开始", logrus.Fields{
			"workerID":   fmt.Sprintf("%02d", workerID),
			"taskID":     task.TaskID,
			"blobNum":    fmt.Sprintf("%02d", task.BlobIndex),
			"blobDigest": digestShort,
			"chunkID":    task.ChunkID,
			"chunkRange": fmt.Sprintf("%d-%d", task.Start, task.End),
			"chunkSize":  ulog.FormatBytes(task.End - task.Start + 1),
			"mirrorURL":  task.MirrorURL,
			"startTime":  time.Now().Format("15:04:05.000"),
		})

		result := bcd.downloadChunkWithRetry(ctx, task)

		// 记录任务结束
		downloadStatus := "success"
		if result.Error != nil {
			downloadStatus = "failed"
		}

		downloadSpeed := float64(0)
		if result.Duration.Seconds() > 0 {
			downloadSpeed = float64(result.Size) / 1024 / 1024 / result.Duration.Seconds()
		}

		ulog.Debug("线程任务结束", logrus.Fields{
			"workerID":        fmt.Sprintf("%02d", workerID),
			"taskID":          task.TaskID,
			"blobNum":         fmt.Sprintf("%02d", task.BlobIndex),
			"blobDigest":      digestShort,
			"chunkID":         task.ChunkID,
			"mirrorURL":       result.MirrorURL,
			"downloadStatus":  downloadStatus,
			"downloadedBytes": ulog.FormatBytes(result.Size),
			"downloadTime":    result.Duration.String(),
			"downloadSpeed":   fmt.Sprintf("%.2f MB/s", downloadSpeed),
			"endTime":         time.Now().Format("15:04:05.000"),
		})

		select {
		case resultCh <- result:
		case <-ctx.Done():
			return
		}
	}
}

// downloadChunkWithRetry 带重试的分片下载
//
// 功能：
// - 对单个分片进行下载尝试，失败时进行最多 MaxRetries 次重试
// - 每次重试可更新镜源、记录错误类型与耗时，并输出详细日志
// - 成功后更新镜源性能统计并返回结果；全部失败时返回聚合错误信息
//
// 参数：
// - ctx: 上下文，用于取消与超时控制
// - task: 分片下载任务，包含 layerDigest、chunkRange、mirrorURL 等信息
//
// 返回：
// - ChunkResult: 包含数据、耗时、镜源、错误等下载结果信息
func (bcd *BlobChunkDownloader) downloadChunkWithRetry(
	ctx context.Context,
	task ChunkDownloadTask,
) ChunkResult {
	var lastErr error
	var allErrors []string
	digestShort := task.BlobDigest[:12]
	originalMirror := task.MirrorURL

	// 使用配置的重试次数，如果配置未初始化则使用默认值
	maxRetries := MaxRetries
	retryDelaySeconds := 1
	if config.IsInitialized() {
		maxRetries = config.GetRetryCount()
		retryDelaySeconds = config.GetRetryDelay()
	}

	ulog.Debug("开始分片下载重试机制", logrus.Fields{
		"taskID":         task.TaskID,
		"blobNum":        fmt.Sprintf("%02d", task.BlobIndex),
		"blobDigest":     digestShort,
		"chunkID":        task.ChunkID,
		"chunkRange":     fmt.Sprintf("%d-%d", task.Start, task.End),
		"chunkSize":      ulog.FormatBytes(task.End - task.Start + 1),
		"originalMirror": originalMirror,
		"maxRetries":     maxRetries,
		"startTime":      time.Now().Format("15:04:05.000"),
	})

	for attempt := 0; attempt <= maxRetries; attempt++ {
		attemptStart := time.Now()

		if attempt > 0 {
			// 重试时选择新的镜源
			oldMirror := task.MirrorURL
			task.MirrorURL = bcd.balancer.SelectBestMirror()
			retryDelay := time.Duration(retryDelaySeconds) * time.Second * time.Duration(attempt)

			ulog.Warn("分片下载重试", logrus.Fields{
				"taskID":     task.TaskID,
				"blobNum":    fmt.Sprintf("%02d", task.BlobIndex),
				"blobDigest": digestShort,
				"chunkID":    task.ChunkID,
				"chunkRange": fmt.Sprintf("%d-%d", task.Start, task.End),
				"attempt":    attempt + 1,
				"maxRetries": maxRetries + 1,
				"oldMirror":  oldMirror,
				"newMirror":  task.MirrorURL,
				"retryDelay": retryDelay.String(),
				"lastError":  lastErr.Error(),
				"errorType":  classifyError(lastErr),
				"retryTime":  time.Now().Format("15:04:05.000"),
			})

			time.Sleep(retryDelay)
		}

		// 记录网络状态（简化版本，实际可以添加ping测试等）
		networkLatency := bcd.estimateNetworkLatency(task.MirrorURL)

		ulog.Debug("尝试下载分片", logrus.Fields{
			"taskID":           task.TaskID,
			"blobNum":          fmt.Sprintf("%02d", task.BlobIndex),
			"blobDigest":       digestShort,
			"chunkID":          task.ChunkID,
			"attempt":          attempt + 1,
			"mirrorURL":        task.MirrorURL,
			"networkLatency":   networkLatency,
			"attemptStartTime": attemptStart.Format("15:04:05.000"),
		})

		result := bcd.downloadChunk(ctx, task)
		attemptDuration := time.Since(attemptStart)

		if result.Error == nil {
			// 成功时记录详细信息
			speed := float64(result.Size) / result.Duration.Seconds() / (1024 * 1024) // MB/s

			ulog.Info("分片下载成功", logrus.Fields{
				"taskID":         task.TaskID,
				"blobNum":        fmt.Sprintf("%02d", task.BlobIndex),
				"blobDigest":     digestShort,
				"chunkID":        task.ChunkID,
				"chunkRange":     fmt.Sprintf("%d-%d", task.Start, task.End),
				"mirrorURL":      result.MirrorURL,
				"attempt":        attempt + 1,
				"downloadSize":   ulog.FormatBytes(result.Size),
				"duration":       result.Duration.Truncate(time.Millisecond).String(),
				"speed":          fmt.Sprintf("%.1f MB/s", speed),
				"networkLatency": networkLatency,
				"totalAttempts":  attempt + 1,
				"successTime":    time.Now().Format("15:04:05.000"),
			})

			// 更新镜源性能统计
			bcd.balancer.UpdateMirrorStats(result.MirrorURL, result.Duration, true)
			return result
		}

		// 失败时记录详细错误信息
		lastErr = result.Error
		allErrors = append(allErrors, fmt.Sprintf("Attempt %d: %s", attempt+1, result.Error.Error()))
		errorType := classifyError(result.Error)

		ulog.Error("分片下载失败", logrus.Fields{
			"taskID":           task.TaskID,
			"blobNum":          fmt.Sprintf("%02d", task.BlobIndex),
			"blobDigest":       digestShort,
			"chunkID":          task.ChunkID,
			"chunkRange":       fmt.Sprintf("%d-%d", task.Start, task.End),
			"mirrorURL":        task.MirrorURL,
			"attempt":          attempt + 1,
			"maxRetries":       MaxRetries + 1,
			"error":            result.Error.Error(),
			"errorType":        errorType,
			"attemptDuration":  attemptDuration.Truncate(time.Millisecond).String(),
			"networkLatency":   networkLatency,
			"failureTime":      time.Now().Format("15:04:05.000"),
			"remainingRetries": MaxRetries - attempt,
		})

		// 更新镜源性能统计
		bcd.balancer.UpdateMirrorStats(task.MirrorURL, attemptDuration, false)
	}

	// 所有重试都失败了
	finalError := fmt.Errorf("重试 %d 次后仍失败: %v", MaxRetries, lastErr)

	ulog.Error("分片下载彻底失败", logrus.Fields{
		"taskID":         task.TaskID,
		"blobNum":        fmt.Sprintf("%02d", task.BlobIndex),
		"blobDigest":     digestShort,
		"chunkID":        task.ChunkID,
		"chunkRange":     fmt.Sprintf("%d-%d", task.Start, task.End),
		"originalMirror": originalMirror,
		"finalMirror":    task.MirrorURL,
		"totalAttempts":  MaxRetries + 1,
		"allErrors":      allErrors,
		"finalError":     finalError.Error(),
		"finalErrorType": classifyError(lastErr),
		"totalDuration":  time.Since(time.Now().Add(-time.Duration(MaxRetries+1) * RetryDelay)).String(),
		"failureTime":    time.Now().Format("15:04:05.000"),
	})

	return ChunkResult{
		ChunkID:   task.ChunkID,
		Error:     finalError,
		MirrorURL: task.MirrorURL,
		Duration:  time.Duration(MaxRetries+1) * RetryDelay, // 估算总耗时
	}
}

// downloadChunk 下载单个分片
//
// 功能：
// - 通过连接池获取对应镜源的客户端，执行 Range 请求下载指定区间数据
// - 校验返回状态码与读取响应数据，更新镜源性能统计
// - 返回包含数据与耗时的结果；异常时返回错误信息
//
// 参数：
// - ctx: 上下文，用于取消与超时控制
// - task: 分片下载任务，包含仓库、digest、范围与镜源信息
//
// 返回：
// - ChunkResult: 下载结果（数据、耗时、镜源、错误）
func (bcd *BlobChunkDownloader) downloadChunk(
	ctx context.Context,
	task ChunkDownloadTask,
) ChunkResult {
	start := time.Now()

	// 从连接池获取客户端
	client, err := bcd.connectionPool.GetClient(task.MirrorURL)
	if err != nil {
		return ChunkResult{
			ChunkID:   task.ChunkID,
			Error:     fmt.Errorf("获取连接失败: %v", err),
			Duration:  time.Since(start),
			MirrorURL: task.MirrorURL,
		}
	}

	// 确保归还连接
	defer bcd.connectionPool.ReturnClient(task.MirrorURL, client)

	// 使用registry.Client的GetBlobRange方法，支持Bearer认证
	resp, err := client.GetBlobRange(ctx, task.MirrorURL, task.Repository, task.BlobDigest, task.Start, task.End)
	if err != nil {
		bcd.balancer.UpdateMirrorStats(task.MirrorURL, time.Since(start), false)
		return ChunkResult{
			ChunkID:   task.ChunkID,
			Error:     fmt.Errorf("Range请求失败: %v", err),
			Duration:  time.Since(start),
			MirrorURL: task.MirrorURL,
		}
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusPartialContent {
		bcd.balancer.UpdateMirrorStats(task.MirrorURL, time.Since(start), false)
		return ChunkResult{
			ChunkID:   task.ChunkID,
			Error:     fmt.Errorf("期望状态码206，实际: %d", resp.StatusCode),
			Duration:  time.Since(start),
			MirrorURL: task.MirrorURL,
		}
	}

	// 读取数据
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		bcd.balancer.UpdateMirrorStats(task.MirrorURL, time.Since(start), false)
		return ChunkResult{
			ChunkID:   task.ChunkID,
			Error:     fmt.Errorf("读取数据失败: %v", err),
			Duration:  time.Since(start),
			MirrorURL: task.MirrorURL,
		}
	}

	duration := time.Since(start)
	bcd.balancer.UpdateMirrorStats(task.MirrorURL, duration, true)

	return ChunkResult{
		ChunkID:   task.ChunkID,
		Data:      data,
		Duration:  duration,
		MirrorURL: task.MirrorURL,
		Size:      int64(len(data)),
	}
}

// UpdateMirrorStats 公开负载均衡器的统计更新方法
func (bcd *BlobChunkDownloader) UpdateMirrorStats(mirrorURL string, duration time.Duration, success bool) {
	bcd.balancer.UpdateMirrorStats(mirrorURL, duration, success)
}

// GetBalancerStats 获取负载均衡器统计信息
func (bcd *BlobChunkDownloader) GetBalancerStats() map[string]*MirrorPerformance {
	bcd.balancer.mu.RLock()
	defer bcd.balancer.mu.RUnlock()

	stats := make(map[string]*MirrorPerformance)
	for k, v := range bcd.balancer.performance {
		// 创建副本避免并发修改
		stats[k] = &MirrorPerformance{
			URL:           v.URL,
			TotalRequests: v.TotalRequests,
			SuccessCount:  v.SuccessCount,
			FailureCount:  v.FailureCount,
			AvgDuration:   v.AvgDuration,
			LastUsed:      v.LastUsed,
			Weight:        v.Weight,
		}
	}

	return stats
}

// Close 关闭下载器
func (bcd *BlobChunkDownloader) Close() error {
	return bcd.connectionPool.Close()
}

// min 辅助函数：返回两个整数中的较小值
func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// classifyError 分类错误类型
func classifyError(err error) string {
	if err == nil {
		return "none"
	}

	errStr := err.Error()
	switch {
	case contains(errStr, "timeout"):
		return "network_timeout"
	case contains(errStr, "connection refused"):
		return "connection_refused"
	case contains(errStr, "no such host"):
		return "dns_resolution"
	case contains(errStr, "certificate"):
		return "tls_certificate"
	case contains(errStr, "unauthorized"):
		return "authentication"
	case contains(errStr, "forbidden"):
		return "authorization"
	case contains(errStr, "not found"):
		return "resource_not_found"
	case contains(errStr, "range"):
		return "range_request"
	case contains(errStr, "checksum"):
		return "checksum_verification"
	default:
		return "unknown"
	}
}

// contains 检查字符串是否包含子字符串（忽略大小写）
func contains(s, substr string) bool {
	return len(s) >= len(substr) &&
		(s == substr ||
			(len(s) > len(substr) &&
				containsIgnoreCase(s, substr)))
}

func containsIgnoreCase(s, substr string) bool {
	s = toLower(s)
	substr = toLower(substr)
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

func toLower(s string) string {
	result := make([]byte, len(s))
	for i := 0; i < len(s); i++ {
		if s[i] >= 'A' && s[i] <= 'Z' {
			result[i] = s[i] + 32
		} else {
			result[i] = s[i]
		}
	}
	return string(result)
}

// estimateNetworkLatency 估算网络延迟（简化版本）
func (bcd *BlobChunkDownloader) estimateNetworkLatency(mirrorURL string) string {
	// 从镜源性能统计中获取平均响应时间
	if stats := bcd.GetBalancerStats(); stats != nil {
		if perf, exists := stats[mirrorURL]; exists && perf.AvgDuration > 0 {
			latency := perf.AvgDuration
			if latency < 50*time.Millisecond {
				return fmt.Sprintf("%.0fms (excellent)", float64(latency.Nanoseconds())/1e6)
			} else if latency < 100*time.Millisecond {
				return fmt.Sprintf("%.0fms (good)", float64(latency.Nanoseconds())/1e6)
			} else if latency < 200*time.Millisecond {
				return fmt.Sprintf("%.0fms (fair)", float64(latency.Nanoseconds())/1e6)
			} else {
				return fmt.Sprintf("%.0fms (poor)", float64(latency.Nanoseconds())/1e6)
			}
		}
	}

	// 如果没有历史数据，根据镜源URL估算
	if contains(mirrorURL, "localhost") || contains(mirrorURL, "127.0.0.1") {
		return "~1ms (local)"
	} else if contains(mirrorURL, ".cn") {
		return "~50ms (domestic)"
	} else {
		return "~150ms (international)"
	}
}
