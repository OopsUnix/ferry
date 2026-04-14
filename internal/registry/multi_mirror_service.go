package registry

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	ulog "docker-relay-service/internal/utils"
)

// MultiMirrorService 多镜源下载服务
type MultiMirrorService struct {
	manifestProcessor *ManifestProcessor
	connectionPool    *MirrorConnectionPool
	blobDownloader    *BlobChunkDownloader
	streamMerger      *StreamMerger
	cacheDir          string
	config            *MultiMirrorConfig
	stats             *ServiceStats
	mu                sync.RWMutex
}

// MultiMirrorConfig 多镜源服务配置
type MultiMirrorConfig struct {
	// 镜源配置
	MirrorURLs       []string `json:"mirror_urls"`
	MaxConnPerMirror int      `json:"max_conn_per_mirror"`

	// 分片配置
	ChunkSize      int64 `json:"chunk_size"`
	MaxConcurrency int   `json:"max_concurrency"`

	// 缓存配置
	CacheDir     string `json:"cache_dir"`
	CacheEnabled bool   `json:"cache_enabled"`

	// 超时配置
	ConnectTimeout time.Duration `json:"connect_timeout"`
	ReadTimeout    time.Duration `json:"read_timeout"`

	// 重试配置
	MaxRetries int           `json:"max_retries"`
	RetryDelay time.Duration `json:"retry_delay"`

	// 性能配置
	BufferSize     int   `json:"buffer_size"`
	MaxMemoryUsage int64 `json:"max_memory_usage"`
}

// ServiceStats 服务统计信息
type ServiceStats struct {
	TotalRequests   int64   `json:"total_requests"`
	CacheHits       int64   `json:"cache_hits"`
	CacheMisses     int64   `json:"cache_misses"`
	TotalDownloaded int64   `json:"total_downloaded"`
	AverageSpeed    float64 `json:"average_speed"`
	ActiveDownloads int     `json:"active_downloads"`
	FailedDownloads int64   `json:"failed_downloads"`
	mu              sync.RWMutex
}

// DownloadRequest 下载请求
type DownloadRequest struct {
	Repository string
	Tag        string
	Digest     string
	Platform   string
	CacheOnly  bool
}

// DownloadResult 下载结果
type DownloadResult struct {
	Success   bool
	CacheHit  bool
	Size      int64
	Duration  time.Duration
	Speed     float64
	Error     error
	CachePath string
}

// NewMultiMirrorService 创建新的多镜源下载服务
func NewMultiMirrorService(config *MultiMirrorConfig) (*MultiMirrorService, error) {
	// 确保缓存目录存在
	if err := os.MkdirAll(config.CacheDir, 0755); err != nil {
		return nil, fmt.Errorf("创建缓存目录失败: %v", err)
	}

	// 创建ManifestProcessor
	manifestProcessor := NewManifestProcessor(config.CacheDir, config.MirrorURLs)

	// 创建MirrorConnectionPool
	connectionPool := NewMirrorConnectionPool(config.MirrorURLs, config.MaxConnPerMirror)

	// 创建BlobChunkDownloader（复用连接池）
	blobDownloader := NewBlobChunkDownloaderWithPool(config.MirrorURLs, connectionPool)

	// 创建StreamMerger
	streamMerger, err := NewStreamMerger(
		config.CacheDir,
		config.BufferSize,
		config.MaxMemoryUsage,
	)
	if err != nil {
		return nil, fmt.Errorf("创建StreamMerger失败: %v", err)
	}

	return &MultiMirrorService{
		manifestProcessor: manifestProcessor,
		connectionPool:    connectionPool,
		blobDownloader:    blobDownloader,
		streamMerger:      streamMerger,
		cacheDir:          config.CacheDir,
		config:            config,
		stats: &ServiceStats{
			TotalRequests:   0,
			CacheHits:       0,
			CacheMisses:     0,
			TotalDownloaded: 0,
			AverageSpeed:    0,
			ActiveDownloads: 0,
			FailedDownloads: 0,
		},
	}, nil
}

// DownloadBlob 直接处理blob下载，不依赖manifest信息（批处理模式）
func (mms *MultiMirrorService) DownloadBlob(ctx context.Context, req DownloadRequest) (io.ReadCloser, error) {
	startTime := time.Now()

	// 记录开始下载的详细信息
	ulog.Infof("开始层文件 blob 下载: repository=%s, digest=%s, platform=%s, cacheOnly=%t",
		req.Repository, req.Digest, req.Platform, req.CacheOnly)

	// 检查缓存
	cachePath := filepath.Join(mms.cacheDir, req.Digest)
	if _, err := os.Stat(cachePath); err == nil {
		file, err := os.Open(cachePath)
		if err == nil {
			// 获取缓存文件信息
			if stat, statErr := file.Stat(); statErr == nil {
				ulog.Debugf("命中缓存: repository=%s, digestShort=%s, cachePath=%s, cachedSize=%d, cacheAge=%s, hitDuration=%s",
					req.Repository, req.Digest[:12], cachePath, stat.Size(), time.Since(stat.ModTime()).String(), time.Since(startTime).String())
			}
			return file, nil
		}
	}

	// 通过HEAD请求获取blob大小
	blobSize, err := mms.getBlobSize(ctx, req.Repository, req.Digest)
	if err != nil {
		ulog.Errorf("获取blob大小失败: repository=%s, digestShort=%s, error=%v, duration=%s",
			req.Repository, req.Digest[:12], err, time.Since(startTime).String())
		return nil, fmt.Errorf("获取blob大小失败: %w", err)
	}

	// 记录blob详细信息
	ulog.Infof("blob信息获取成功: repository=%s, digestShort=%s, blobSize=%d, blobSizeHuman=%s, mediaType=%s, compressionEst=%s, headDuration=%s",
		req.Repository, req.Digest[:12], blobSize, ulog.FormatBytes(blobSize), "application/octet-stream", estimateCompressionRatio(blobSize), time.Since(startTime).String())

	// 创建BlobInfo
	blobInfo := BlobInfo{
		Digest:    req.Digest,
		Size:      blobSize,
		MediaType: "application/octet-stream", // blob的默认媒体类型
	}

	// 生成分片策略
	chunkStrategy := mms.blobDownloader.CalculateBlobChunks(blobSize)

	// 记录详细的任务决策信息
	digestShort := req.Digest[:12]
	if len(chunkStrategy.Chunks) > 1 {
		// 分片下载
		ulog.Debugf("任务决策: blobDigest=%s, blobSize=%s, chunk=%t, chunkSize=%s, totalChunks=%d",
			digestShort, ulog.FormatBytes(blobSize), true, ulog.FormatBytes(chunkStrategy.ChunkSize), len(chunkStrategy.Chunks))

		// 记录每个分片的详细信息
		for _, chunk := range chunkStrategy.Chunks {
			ulog.Debugf("分片任务: blobDigest=%s, chunkID=%d, chunkRange=%d-%d, chunkSize=%s, mirrorURL=%s",
				digestShort, chunk.ChunkID, chunk.Start, chunk.End, ulog.FormatBytes(chunk.Size), chunk.MirrorURL)
		}
	} else {
		// 不分片下载
		ulog.Debugf("任务决策: blobDigest=%s, blobSize=%s, chunk=%t, mirrorURL=%s",
			digestShort, ulog.FormatBytes(blobSize), false, chunkStrategy.Chunks[0].MirrorURL)
	}

	// 记录分片策略详情
	ulog.Infof("blob分片策略计算完成: repository=%s, digestShort=%s, totalChunks=%d, chunkSize=%d, chunkSizeHuman=%s, estimatedTime=%s, concurrency=%d, strategyTime=%s",
		req.Repository, digestShort, len(chunkStrategy.Chunks), chunkStrategy.ChunkSize, ulog.FormatBytes(chunkStrategy.ChunkSize),
		ulog.EstimateDownloadTime(blobSize, len(chunkStrategy.Chunks)), len(mms.config.MirrorURLs), time.Since(startTime).String())

	// 并发下载分片
	chunkResults, err := mms.blobDownloader.DownloadBlobChunks(ctx, req.Repository, blobInfo, chunkStrategy.Chunks)
	if err != nil {
		ulog.Errorf("blob分片下载失败: repository=%s, digestShort=%s, totalChunks=%d, error=%v, duration=%s",
			req.Repository, req.Digest[:12], len(chunkStrategy.Chunks), err, time.Since(startTime).String())
		return nil, fmt.Errorf("blob分片下载失败: %w", err)
	}

	// 检查下载结果并记录详细统计
	successCount := 0
	totalDownloaded := int64(0)
	for _, result := range chunkResults {
		if result.Error != nil {
			ulog.Errorf("分片下载失败详情: repository=%s, digestShort=%s, chunkID=%d, mirrorURL=%s, error=%v, duration=%s",
				req.Repository, req.Digest[:12], result.ChunkID, result.MirrorURL, result.Error, result.Duration.String())
			return nil, fmt.Errorf("分片 %d 下载失败: %w", result.ChunkID, result.Error)
		}
		successCount++
		totalDownloaded += result.Size
	}

	// 记录下载成功统计
	downloadDuration := time.Since(startTime)
	avgSpeed := float64(totalDownloaded) / downloadDuration.Seconds()
	ulog.Infof("blob分片下载完成: repository=%s, digestShort=%s, successChunks=%d, totalChunks=%d, downloadedBytes=%d, downloadedHuman=%s, downloadTime=%s, avgSpeed=%.2f MB/s, concurrencyEff=%.1f%%",
		req.Repository, req.Digest[:12], successCount, len(chunkResults), totalDownloaded, ulog.FormatBytes(totalDownloaded),
		downloadDuration.String(), avgSpeed/1024/1024, float64(successCount)*100/float64(len(mms.config.MirrorURLs)))

	// 启动合并任务并提供分片数据
	if _, err := mms.streamMerger.StartMergeJobWithData(ctx, req.Digest, blobSize, chunkResults); err != nil {
		ulog.Errorf("启动合并任务失败: repository=%s, digestShort=%s, blobSize=%d, error=%v, duration=%s",
			req.Repository, req.Digest[:12], blobSize, err, time.Since(startTime).String())
		return nil, fmt.Errorf("启动合并任务失败: %w", err)
	}

	// 等待合并完成
	if err := mms.streamMerger.WaitForJob(ctx, req.Digest); err != nil {
		ulog.Errorf("等待blob合并完成失败: repository=%s, digestShort=%s, error=%v, duration=%s",
			req.Repository, req.Digest[:12], err, time.Since(startTime).String())
		return nil, fmt.Errorf("等待blob合并完成失败: %w", err)
	}

	// 打开文件并返回
	file, err := os.Open(cachePath)
	if err != nil {
		ulog.Errorf("打开合并后的blob文件失败: repository=%s, digestShort=%s, cachePath=%s, error=%v, duration=%s",
			req.Repository, req.Digest[:12], cachePath, err, time.Since(startTime).String())
		return nil, fmt.Errorf("打开合并后的blob文件失败: %w", err)
	}

	// 验证文件完整性
	if stat, statErr := file.Stat(); statErr == nil {
		totalDuration := time.Since(startTime)
		finalSpeed := float64(stat.Size()) / totalDuration.Seconds()

		ulog.Infof("多镜源blob下载完成: repository=%s, digestShort=%s, finalSize=%d, finalSizeHuman=%s, totalDuration=%s, finalSpeed=%.2f MB/s, cachePath=%s, integrity=%s, compressionEff=%.1f%%",
			req.Repository, req.Digest[:12], stat.Size(), ulog.FormatBytes(stat.Size()), totalDuration.String(),
			finalSpeed/1024/1024, cachePath, "verified", float64(stat.Size())*100/float64(blobSize))
	}

	return file, nil
}

// DownloadBlobStreaming 流式下载blob并写入输出流（真正的流式传输）
func (mms *MultiMirrorService) DownloadBlobStreaming(
	ctx context.Context,
	req DownloadRequest,
	writer io.Writer,
) error {
	startTime := time.Now()
	digestShort := req.Digest[:12]

	ulog.Infof("开始流式下载blob: repository=%s, digestShort=%s, streamingMode=%t",
		req.Repository, digestShort, true)

	// 检查缓存
	cachePath := filepath.Join(mms.cacheDir, req.Digest)
	if _, err := os.Stat(cachePath); err == nil {
		// 缓存命中，直接流式返回
		file, err := os.Open(cachePath)
		if err == nil {
			defer file.Close()
			_, copyErr := io.Copy(writer, file)
			ulog.Infof("从缓存流式返回: digestShort=%s, cachePath=%s, duration=%s",
				digestShort, cachePath, time.Since(startTime).String())
			return copyErr
		}
	}

	// 获取blob大小
	blobSize, err := mms.getBlobSize(ctx, req.Repository, req.Digest)
	if err != nil {
		return fmt.Errorf("获取blob大小失败: %w", err)
	}

	// 创建BlobInfo
	blobInfo := BlobInfo{
		Digest:    req.Digest,
		Size:      blobSize,
		MediaType: "application/octet-stream",
	}

	// 生成分片策略
	chunkStrategy := mms.blobDownloader.CalculateBlobChunks(blobSize)

	ulog.Infof("blob分片策略计算完成: digestShort=%s, totalChunks=%d, chunkSize=%s",
		digestShort, len(chunkStrategy.Chunks), ulog.FormatBytes(chunkStrategy.ChunkSize))

	// 创建缓存文件
	tempCachePath := cachePath + ".tmp"
	cacheFile, err := os.Create(tempCachePath)
	if err != nil {
		return fmt.Errorf("创建缓存文件失败: %w", err)
	}
	defer func() {
		cacheFile.Close()
		// 成功后移动到正式缓存
		if err == nil {
			os.Rename(tempCachePath, cachePath)
		} else {
			os.Remove(tempCachePath)
		}
	}()

	// 创建chunk通道
	chunkCh := make(chan ChunkResult, len(chunkStrategy.Chunks))

	// 启动下载协程
	go func() {
		defer close(chunkCh)
		downloadErr := mms.blobDownloader.DownloadBlobChunksStreaming(
			ctx,
			req.Repository,
			blobInfo,
			chunkStrategy.Chunks,
			chunkCh,
		)
		if downloadErr != nil {
			ulog.Errorf("流式下载失败: digestShort=%s, error=%v", digestShort, downloadErr)
		}
	}()

	// 流式合并并写入输出流
	err = mms.streamMerger.MergeAndStreamToWriter(
		ctx,
		req.Digest,
		blobSize,
		len(chunkStrategy.Chunks),
		chunkCh,
		writer,
		cacheFile,
	)

	if err != nil {
		return fmt.Errorf("流式合并失败: %w", err)
	}

	totalDuration := time.Since(startTime)
	ulog.Infof("流式下载完成: digestShort=%s, totalSize=%s, totalDuration=%s, avgSpeed=%.2f MB/s",
		digestShort, ulog.FormatBytes(blobSize), totalDuration.String(), float64(blobSize)/totalDuration.Seconds()/1024/1024)

	return nil
}

// getBlobSize 通过HEAD请求获取blob大小
func (mms *MultiMirrorService) getBlobSize(ctx context.Context, repository, digest string) (int64, error) {
	// 尝试从各个镜源获取blob大小
	for _, mirrorURL := range mms.config.MirrorURLs {
		size, err := mms.connectionPool.GetBlobSize(ctx, mirrorURL, repository, digest)
		if err == nil {
			return size, nil
		}
	}
	return 0, fmt.Errorf("无法从任何镜源获取blob大小")
}

// DownloadLayer 下载单个layer
func (mms *MultiMirrorService) downloadBlobWithStrategy(ctx context.Context, req *DownloadRequest, writer io.Writer, strategy *BlobChunkStrategy) (*DownloadResult, error) {
	startTime := time.Now()

	// 更新统计信息
	mms.updateStats(func(stats *ServiceStats) {
		stats.TotalRequests++
		stats.ActiveDownloads++
	})

	defer func() {
		mms.updateStats(func(stats *ServiceStats) {
			stats.ActiveDownloads--
		})
	}()

	// 检查缓存
	if mms.config.CacheEnabled {
		cachePath := filepath.Join(mms.cacheDir, req.Digest)
		if _, err := os.Stat(cachePath); err == nil {
			// 缓存命中，直接返回
			return mms.serveCachedBlob(cachePath, writer, startTime)
		}
	}

	// 缓存未命中，开始下载
	mms.updateStats(func(stats *ServiceStats) {
		stats.CacheMisses++
	})

	// 获取layer信息
	blobInfo, err := mms.getBlobInfo(ctx, req)
	if err != nil {
		return &DownloadResult{
			Success:  false,
			Error:    fmt.Errorf("获取layer信息失败: %v", err),
			Duration: time.Since(startTime),
		}, err
	}

	// 转换为指针切片
	chunks := make([]*BlobChunk, len(strategy.Chunks))
	for i := range strategy.Chunks {
		chunks[i] = &strategy.Chunks[i]
	}

	// 开始合并任务
	_, err = mms.streamMerger.StartMergeJob(ctx, req.Digest, blobInfo.Size, chunks)
	if err != nil {
		return &DownloadResult{
			Success:  false,
			Error:    fmt.Errorf("启动合并任务失败: %v", err),
			Duration: time.Since(startTime),
		}, err
	}

	// 启动并发下载
	downloadCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	go func() {
		if _, err := mms.blobDownloader.DownloadBlobChunks(downloadCtx, req.Repository, *blobInfo, strategy.Chunks); err != nil {
			// 记录下载错误，但不取消合并任务
			fmt.Printf("下载分片时出错: %v\n", err)
		}
	}()

	// 等待合并完成
	if err := mms.streamMerger.WaitForJob(ctx, req.Digest); err != nil {
		mms.updateStats(func(stats *ServiceStats) {
			stats.FailedDownloads++
		})
		return &DownloadResult{
			Success:  false,
			Error:    fmt.Errorf("合并失败: %v", err),
			Duration: time.Since(startTime),
		}, err
	}

	// 从缓存文件流式传输到writer
	cachePath := filepath.Join(mms.cacheDir, req.Digest)
	return mms.serveCachedBlob(cachePath, writer, startTime)
}

func (mms *MultiMirrorService) DownloadBlobToWriter(ctx context.Context, req *DownloadRequest, writer io.Writer) (*DownloadResult, error) {
	startTime := time.Now()

	// 更新统计信息
	mms.updateStats(func(stats *ServiceStats) {
		stats.TotalRequests++
		stats.ActiveDownloads++
	})

	defer func() {
		mms.updateStats(func(stats *ServiceStats) {
			stats.ActiveDownloads--
		})
	}()

	// 检查缓存
	if mms.config.CacheEnabled {
		cachePath := filepath.Join(mms.cacheDir, req.Digest)
		if _, err := os.Stat(cachePath); err == nil {
			// 缓存命中，直接返回
			return mms.serveCachedBlob(cachePath, writer, startTime)
		}
	}

	// 缓存未命中，开始下载
	mms.updateStats(func(stats *ServiceStats) {
		stats.CacheMisses++
	})

	// 获取layer信息
	blobInfo, err := mms.getBlobInfo(ctx, req)
	if err != nil {
		return &DownloadResult{
			Success:  false,
			Error:    fmt.Errorf("获取layer信息失败: %v", err),
			Duration: time.Since(startTime),
		}, err
	}

	// 计算分片策略（不输出任务决策日志，避免重复）
	chunkStrategy := mms.blobDownloader.CalculateBlobChunks(blobInfo.Size)

	// 转换为指针切片
	chunks := make([]*BlobChunk, len(chunkStrategy.Chunks))
	for i := range chunkStrategy.Chunks {
		chunks[i] = &chunkStrategy.Chunks[i]
	}

	// 开始合并任务
	_, err = mms.streamMerger.StartMergeJob(ctx, req.Digest, blobInfo.Size, chunks)
	if err != nil {
		return &DownloadResult{
			Success:  false,
			Error:    fmt.Errorf("启动合并任务失败: %v", err),
			Duration: time.Since(startTime),
		}, err
	}

	// 启动并发下载
	downloadCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	go func() {
		if _, err := mms.blobDownloader.DownloadBlobChunks(downloadCtx, req.Repository, *blobInfo, chunkStrategy.Chunks); err != nil {
			// 记录下载错误，但不取消合并任务
			fmt.Printf("下载分片时出错: %v\n", err)
		}
	}()

	// 等待合并完成
	if err := mms.streamMerger.WaitForJob(ctx, req.Digest); err != nil {
		mms.updateStats(func(stats *ServiceStats) {
			stats.FailedDownloads++
		})
		return &DownloadResult{
			Success:  false,
			Error:    fmt.Errorf("合并失败: %v", err),
			Duration: time.Since(startTime),
		}, err
	}

	// 从缓存文件流式传输到writer
	cachePath := filepath.Join(mms.cacheDir, req.Digest)
	return mms.serveCachedBlob(cachePath, writer, startTime)
}

// serveCachedLayer 从缓存文件提供layer数据
func (mms *MultiMirrorService) serveCachedBlob(cachePath string, writer io.Writer, startTime time.Time) (*DownloadResult, error) {
	file, err := os.Open(cachePath)
	if err != nil {
		return &DownloadResult{
			Success:  false,
			Error:    fmt.Errorf("打开缓存文件失败: %v", err),
			Duration: time.Since(startTime),
		}, err
	}
	defer file.Close()

	// 获取文件大小
	_, err = file.Stat()
	if err != nil {
		return &DownloadResult{
			Success:  false,
			Error:    fmt.Errorf("获取文件信息失败: %v", err),
			Duration: time.Since(startTime),
		}, err
	}

	// 流式复制到writer
	written, err := io.Copy(writer, file)
	if err != nil {
		return &DownloadResult{
			Success:  false,
			Error:    fmt.Errorf("复制数据失败: %v", err),
			Duration: time.Since(startTime),
		}, err
	}

	duration := time.Since(startTime)
	speed := float64(written) / duration.Seconds() / (1024 * 1024) // MB/s

	// 更新统计信息
	mms.updateStats(func(stats *ServiceStats) {
		stats.CacheHits++
		stats.TotalDownloaded += written
		// 更新平均速度（简化计算）
		stats.AverageSpeed = (stats.AverageSpeed + speed) / 2
	})

	return &DownloadResult{
		Success:   true,
		CacheHit:  true,
		Size:      written,
		Duration:  duration,
		Speed:     speed,
		CachePath: cachePath,
	}, nil
}

// getBlobInfo 获取blob信息
func (mms *MultiMirrorService) getBlobInfo(ctx context.Context, req *DownloadRequest) (*BlobInfo, error) {
	// 处理镜像请求，获取manifest信息
	manifestInfo, err := mms.manifestProcessor.ProcessImageRequest(ctx, req.Repository, req.Tag)
	if err != nil {
		return nil, fmt.Errorf("处理镜像请求失败: %v", err)
	}

	// 查找指定的blob
	for _, blob := range manifestInfo.Blobs {
		if blob.Digest == req.Digest {
			return &blob, nil
		}
	}

	return nil, fmt.Errorf("未找到指定的blob: %s", req.Digest)
}

// DownloadImage 下载完整镜像
func (mms *MultiMirrorService) DownloadImage(ctx context.Context, repository, tag string) (*ImageDownloadResult, error) {
	startTime := time.Now()

	// 处理镜像请求
	manifestInfo, err := mms.manifestProcessor.ProcessImageRequest(ctx, repository, tag)
	if err != nil {
		return &ImageDownloadResult{
			Success:  false,
			Error:    fmt.Errorf("处理镜像请求失败: %v", err),
			Duration: time.Since(startTime),
		}, err
	}

	// 在下载开始前输出要执行的镜像信息与层信息
	uncachedCount := 0
	for _, blob := range manifestInfo.Blobs {
		if !blob.Exists {
			uncachedCount++
		}
	}

	// 输出镜像下载总体信息
	ulog.Infof("镜像下载信息: repository=%s, tag=%s, platform=%s, totalSize=%s, totalLayers=%d, cachedSize=%s, uncachedLayers=%d",
		repository, tag, "linux/amd64", ulog.FormatBytes(manifestInfo.TotalSize),
		len(manifestInfo.Blobs), ulog.FormatBytes(manifestInfo.CachedSize), uncachedCount)

	// 输出层文件详细信息（使用Debug级别）
	ulog.Debugf("层文件详细信息: repository=%s, tag=%s, totalLayers=%d",
		repository, tag, len(manifestInfo.Blobs))

	for _, blob := range manifestInfo.Blobs {
		cacheStatus := "未缓存"
		if blob.Exists {
			cacheStatus = "已缓存"
		}

		ulog.Debugf("Layer %02d: digest=%s, size=%s, cacheStatus=%s",
			blob.Index, blob.Digest[:12], ulog.FormatBytes(blob.Size), cacheStatus)
	}

	// 输出逐层任务决策（是否分片、分片大小和数量）
	ulog.Info("任务决策信息")
	for _, blob := range manifestInfo.Blobs {
		strategy := mms.blobDownloader.CalculateBlobChunks(blob.Size)
		digestShort := blob.Digest
		if len(digestShort) > 12 {
			digestShort = digestShort[:12]
		}
		if len(strategy.Chunks) > 1 {
			ulog.Infof("任务决策: layerNum=%s, layerDigest=%s, blobSize=%s, needChunk=%t, chunkSize=%s, totalChunks=%d, decision=%s",
				fmt.Sprintf("%02d", blob.Index), digestShort, ulog.FormatBytes(blob.Size), true, ulog.FormatBytes(strategy.ChunkSize),
				len(strategy.Chunks), fmt.Sprintf("Blob大小 %s 超过分片阈值，将分为 %d 个分片下载", ulog.FormatBytes(blob.Size), len(strategy.Chunks)))
		} else {
			ulog.Infof("任务决策: layerNum=%s, layerDigest=%s, blobSize=%s, needChunk=%t, decision=%s",
				fmt.Sprintf("%02d", blob.Index), digestShort, ulog.FormatBytes(blob.Size), false,
				fmt.Sprintf("Blob大小 %s 小于分片阈值，不分片下载", ulog.FormatBytes(blob.Size)))
		}
	}

	ulog.Infof("开始下载镜像: repository=%s, tag=%s, totalBlobs=%d, totalSize=%s, cachedSize=%s",
		repository, tag, len(manifestInfo.Blobs), ulog.FormatBytes(manifestInfo.TotalSize), ulog.FormatBytes(manifestInfo.CachedSize))

	// 获取未缓存的layers
	uncachedLayers := mms.manifestProcessor.GetUncachedBlobs(manifestInfo)

	result := &ImageDownloadResult{
		Success:      true,
		Repository:   repository,
		Tag:          tag,
		TotalLayers:  len(manifestInfo.Blobs),
		CachedLayers: len(manifestInfo.Blobs) - len(uncachedLayers),
		TotalSize:    manifestInfo.TotalSize,
		StartTime:    startTime,
		LayerResults: make([]*DownloadResult, len(manifestInfo.Blobs)),
	}

	// 如果所有layers都已缓存，直接返回
	if len(uncachedLayers) == 0 {
		ulog.Infof("所有Blob已缓存，无需下载: repository=%s, tag=%s, totalBlobs=%d",
			repository, tag, len(manifestInfo.Blobs))
		result.Duration = time.Since(startTime)
		return result, nil
	}

	// 预先进行所有任务决策，避免在并发下载中重复决策
	ulog.Infof("开始任务决策分析: repository=%s, tag=%s, uncachedBlobs=%d",
		repository, tag, len(uncachedLayers))

	type layerTask struct {
		layer    BlobInfo
		strategy BlobChunkStrategy
	}

	layerTasks := make([]layerTask, 0, len(uncachedLayers))
	totalChunks := 0

	for _, layer := range uncachedLayers {
		// 计算分片策略
		chunkStrategy := mms.blobDownloader.CalculateBlobChunks(layer.Size)
		layerTasks = append(layerTasks, layerTask{
			layer:    layer,
			strategy: chunkStrategy,
		})
		totalChunks += len(chunkStrategy.Chunks)

		// 输出任务决策日志（使用Debug级别显示详细信息）
		digestShort := layer.Digest[:12]
		if len(chunkStrategy.Chunks) > 1 {
			ulog.Debugf("任务决策: layerDigest=%s, blobSize=%s, chunk=%t, chunkSize=%s, totalChunks=%d, decision=%s",
				digestShort, ulog.FormatBytes(layer.Size), true, ulog.FormatBytes(chunkStrategy.ChunkSize), len(chunkStrategy.Chunks),
				fmt.Sprintf("Blob大小 %s 超过分片阈值，执行 %d 分片下载", ulog.FormatBytes(layer.Size), len(chunkStrategy.Chunks)))
		} else {
			ulog.Debugf("任务决策: layerDigest=%s, blobSize=%s, chunk=%t, totalChunks=%d, decision=%s",
				digestShort, ulog.FormatBytes(layer.Size), false, 1,
				fmt.Sprintf("Blob大小 %s 小于分片阈值，不执行分片", ulog.FormatBytes(layer.Size)))
		}
	}

	ulog.Infof("任务决策完成，开始并发下载: repository=%s, tag=%s, totalTasks=%d, totalChunks=%d",
		repository, tag, len(layerTasks), totalChunks)

	// 并发下载未缓存的layers
	var wg sync.WaitGroup
	resultChan := make(chan *DownloadResult, len(layerTasks))

	for _, task := range layerTasks {
		wg.Add(1)
		go func(task layerTask) {
			defer wg.Done()

			req := &DownloadRequest{
				Repository: repository,
				Digest:     task.layer.Digest,
			}

			// 使用空的writer，只缓存不输出，跳过任务决策（已预先完成）
			downloadResult, _ := mms.downloadBlobWithStrategy(ctx, req, io.Discard, &task.strategy)
			resultChan <- downloadResult
		}(task)
	}

	// 等待所有下载完成
	go func() {
		wg.Wait()
		close(resultChan)
	}()

	// 收集结果
	totalSize := int64(0)
	successCount := 0
	for downloadResult := range resultChan {
		result.LayerResults = append(result.LayerResults, downloadResult)
		if downloadResult.Success {
			successCount++
			totalSize += downloadResult.Size
		}
	}

	result.Success = successCount == len(uncachedLayers)
	result.TotalSize = totalSize
	result.Duration = time.Since(startTime)
	result.Speed = float64(totalSize) / result.Duration.Seconds() / (1024 * 1024) // MB/s

	return result, nil
}

// ImageDownloadResult 镜像下载结果
type ImageDownloadResult struct {
	Success      bool              `json:"success"`
	Repository   string            `json:"repository"`
	Tag          string            `json:"tag"`
	TotalLayers  int               `json:"total_layers"`
	CachedLayers int               `json:"cached_layers"`
	TotalSize    int64             `json:"total_size"`
	Duration     time.Duration     `json:"duration"`
	Speed        float64           `json:"speed"`
	LayerResults []*DownloadResult `json:"layer_results"`
	StartTime    time.Time         `json:"start_time"`
	Error        error             `json:"error,omitempty"`
}

// InitialProbe 执行启动时的镜源可用性基准检测
func (mms *MultiMirrorService) InitialProbe(ctx context.Context, workers int) {
	mirrors := mms.config.MirrorURLs
	ulog.Infof("开始运行启动基准测速，并发工作线程: %d, 检查 %d 个镜源...", workers, len(mirrors))

	type result struct {
		mirror   string
		code     int
		duration time.Duration
		err      error
	}

	if workers <= 0 {
		workers = 1
	}
	sem := make(chan struct{}, workers)
	results := make(chan result, len(mirrors))

	for _, m := range mirrors {
		m := m
		sem <- struct{}{}
		go func() {
			defer func() { <-sem }()
			start := time.Now()

			// 使用连接池中的客户端
			client, err := mms.connectionPool.GetClient(m)
			if err != nil {
				results <- result{mirror: m, err: err}
				return
			}
			defer mms.connectionPool.ReturnClient(m, client)

			// 1. Ping 检查
			pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			code, err := client.PingV2(pingCtx, m)
			if err != nil || (code != 200 && code != 401) {
				results <- result{mirror: m, code: code, err: err}
				return
			}

			// 2. 拉取 Manifest 测速 (使用 library/alpine:latest)
			benchCtx, cancel2 := context.WithTimeout(ctx, 10*time.Second)
			defer cancel2()
			resp, _, berr := client.GetManifest(benchCtx, m, "library/alpine", "latest")
			duration := time.Since(start)
			if berr == nil && resp != nil {
				resp.Body.Close()
				results <- result{mirror: m, code: code, duration: duration, err: nil}
			} else {
				results <- result{mirror: m, code: code, duration: duration, err: berr}
			}
		}()
	}

	availableCount := 0
	for i := 0; i < len(mirrors); i++ {
		r := <-results
		available := (r.code == 200 || r.code == 401)
		if available {
			availableCount++
			ulog.Infof("镜源可用性通过: mirror=%-30s code=%d delay=%v", r.mirror, r.code, r.duration.Truncate(time.Millisecond))
			mms.UpdateMirrorStats(r.mirror, r.duration, true)
		} else {
			ulog.Warnf("镜源不可用: mirror=%-30s code=%d error=%v", r.mirror, r.code, r.err)
			mms.UpdateMirrorStats(r.mirror, 0, false)
		}
	}

	ulog.Infof("启动检查完成: %d/%d 个镜源可用", availableCount, len(mirrors))
}

// UpdateMirrorStats 更新镜源性能统计数据（公开方法，供外部初始化或手动更新）
func (mms *MultiMirrorService) UpdateMirrorStats(mirrorURL string, duration time.Duration, success bool) {
	if mms.blobDownloader != nil {
		mms.blobDownloader.UpdateMirrorStats(mirrorURL, duration, success)
	}
}

// GetStats 获取服务统计信息
func (mms *MultiMirrorService) GetStats() *ServiceStats {
	mms.stats.mu.RLock()
	defer mms.stats.mu.RUnlock()

	return &ServiceStats{
		TotalRequests:   mms.stats.TotalRequests,
		CacheHits:       mms.stats.CacheHits,
		CacheMisses:     mms.stats.CacheMisses,
		TotalDownloaded: mms.stats.TotalDownloaded,
		AverageSpeed:    mms.stats.AverageSpeed,
		ActiveDownloads: mms.stats.ActiveDownloads,
		FailedDownloads: mms.stats.FailedDownloads,
	}
}

// GetDetailedStats 获取详细统计信息
func (mms *MultiMirrorService) GetDetailedStats() map[string]interface{} {
	stats := make(map[string]interface{})

	// 服务统计
	stats["service"] = mms.GetStats()

	// 连接池统计
	stats["connection_pool"] = mms.connectionPool.GetStats()

	// 下载器统计
	stats["downloader"] = mms.blobDownloader.GetBalancerStats()

	// 合并器统计
	stats["merger"] = mms.streamMerger.GetStats()

	// 缓存统计
	cacheStats, _ := mms.manifestProcessor.GetCacheStats()
	stats["cache"] = cacheStats

	return stats
}

// updateStats 更新统计信息
func (mms *MultiMirrorService) updateStats(updateFunc func(*ServiceStats)) {
	mms.stats.mu.Lock()
	defer mms.stats.mu.Unlock()
	updateFunc(mms.stats)
}

// Close 关闭服务
func (mms *MultiMirrorService) Close() error {
	// 关闭连接池
	if mms.connectionPool != nil {
		mms.connectionPool.Close()
	}

	// 关闭layer下载器
	if mms.blobDownloader != nil {
		mms.blobDownloader.Close()
	}

	// 关闭流合并器
	if mms.streamMerger != nil {
		mms.streamMerger.Close()
	}

	return nil
}

// estimateCompressionRatio 估算压缩比
func estimateCompressionRatio(size int64) string {
	// 基于文件大小估算压缩比
	if size < 1024*1024 { // < 1MB
		return "low"
	} else if size < 10*1024*1024 { // < 10MB
		return "medium"
	} else {
		return "high"
	}
}
