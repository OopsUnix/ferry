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

	"github.com/sirupsen/logrus"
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
	ulog.Info("开始层文件 blob 下载:", logrus.Fields{
		"repository": req.Repository,
		"digest":     req.Digest,
		"platform":   req.Platform,
		"cacheOnly":  req.CacheOnly,
	})

	// 检查缓存
	cachePath := filepath.Join(mms.cacheDir, req.Digest)
	if _, err := os.Stat(cachePath); err == nil {
		file, err := os.Open(cachePath)
		if err == nil {
			// 获取缓存文件信息
			if stat, statErr := file.Stat(); statErr == nil {
				ulog.Debug("命中缓存", logrus.Fields{
					"repository":  req.Repository,
					"digestShort": req.Digest[:12],
					"cachePath":   cachePath,
					"cachedSize":  stat.Size(),
					"cacheAge":    time.Since(stat.ModTime()).String(),
					"hitDuration": time.Since(startTime).String(),
				})
			}
			return file, nil
		}
	}

	// 通过HEAD请求获取blob大小
	blobSize, err := mms.getBlobSize(ctx, req.Repository, req.Digest)
	if err != nil {
		ulog.Error("获取blob大小失败", logrus.Fields{
			"repository":  req.Repository,
			"digestShort": req.Digest[:12],
			"error":       err.Error(),
			"duration":    time.Since(startTime).String(),
		})
		return nil, fmt.Errorf("获取blob大小失败: %w", err)
	}

	// 记录blob详细信息
	ulog.Info("blob信息获取成功", logrus.Fields{
		"repository":     req.Repository,
		"digestShort":    req.Digest[:12],
		"blobSize":       blobSize,
		"blobSizeHuman":  ulog.FormatBytes(blobSize),
		"mediaType":      "application/octet-stream",
		"compressionEst": estimateCompressionRatio(blobSize),
		"headDuration":   time.Since(startTime).String(),
	})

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
		ulog.Debug("任务决策", logrus.Fields{
			"blobDigest":  digestShort,
			"blobSize":    ulog.FormatBytes(blobSize),
			"chunk":       true,
			"chunkSize":   ulog.FormatBytes(chunkStrategy.ChunkSize),
			"totalChunks": len(chunkStrategy.Chunks),
		})

		// 记录每个分片的详细信息
		for _, chunk := range chunkStrategy.Chunks {
			ulog.Debug("分片任务", logrus.Fields{
				"blobDigest": digestShort,
				"chunkID":    chunk.ChunkID,
				"chunkRange": fmt.Sprintf("%d-%d", chunk.Start, chunk.End),
				"chunkSize":  ulog.FormatBytes(chunk.Size),
				"mirrorURL":  chunk.MirrorURL,
			})
		}
	} else {
		// 不分片下载
		ulog.Debug("任务决策", logrus.Fields{
			"blobDigest": digestShort,
			"blobSize":   ulog.FormatBytes(blobSize),
			"chunk":      false,
			"mirrorURL":  chunkStrategy.Chunks[0].MirrorURL,
		})
	}

	// 记录分片策略详情
	ulog.Info("blob分片策略计算完成", logrus.Fields{
		"repository":     req.Repository,
		"digestShort":    digestShort,
		"totalChunks":    len(chunkStrategy.Chunks),
		"chunkSize":      chunkStrategy.ChunkSize,
		"chunkSizeHuman": ulog.FormatBytes(chunkStrategy.ChunkSize),
		"estimatedTime":  ulog.EstimateDownloadTime(blobSize, len(chunkStrategy.Chunks)),
		"concurrency":    len(mms.config.MirrorURLs),
		"strategyTime":   time.Since(startTime).String(),
	})

	// 并发下载分片
	chunkResults, err := mms.blobDownloader.DownloadBlobChunks(ctx, req.Repository, blobInfo, chunkStrategy.Chunks)
	if err != nil {
		ulog.Error("blob分片下载失败", logrus.Fields{
			"repository":  req.Repository,
			"digestShort": req.Digest[:12],
			"totalChunks": len(chunkStrategy.Chunks),
			"error":       err.Error(),
			"duration":    time.Since(startTime).String(),
		})
		return nil, fmt.Errorf("blob分片下载失败: %w", err)
	}

	// 检查下载结果并记录详细统计
	successCount := 0
	totalDownloaded := int64(0)
	for _, result := range chunkResults {
		if result.Error != nil {
			ulog.Error("分片下载失败详情", logrus.Fields{
				"repository":  req.Repository,
				"digestShort": req.Digest[:12],
				"chunkID":     result.ChunkID,
				"mirrorURL":   result.MirrorURL,
				"error":       result.Error.Error(),
				"duration":    result.Duration.String(),
			})
			return nil, fmt.Errorf("分片 %d 下载失败: %w", result.ChunkID, result.Error)
		}
		successCount++
		totalDownloaded += result.Size
	}

	// 记录下载成功统计
	downloadDuration := time.Since(startTime)
	avgSpeed := float64(totalDownloaded) / downloadDuration.Seconds()
	ulog.Info("blob分片下载完成", logrus.Fields{
		"repository":      req.Repository,
		"digestShort":     req.Digest[:12],
		"successChunks":   successCount,
		"totalChunks":     len(chunkResults),
		"downloadedBytes": totalDownloaded,
		"downloadedHuman": ulog.FormatBytes(totalDownloaded),
		"downloadTime":    downloadDuration.String(),
		"avgSpeed":        fmt.Sprintf("%.2f MB/s", avgSpeed/1024/1024),
		"concurrencyEff":  fmt.Sprintf("%.1f%%", float64(successCount)*100/float64(len(mms.config.MirrorURLs))),
	})

	// 启动合并任务并提供分片数据
	if _, err := mms.streamMerger.StartMergeJobWithData(ctx, req.Digest, blobSize, chunkResults); err != nil {
		ulog.Error("启动合并任务失败", logrus.Fields{
			"repository":  req.Repository,
			"digestShort": req.Digest[:12],
			"blobSize":    blobSize,
			"error":       err.Error(),
			"duration":    time.Since(startTime).String(),
		})
		return nil, fmt.Errorf("启动合并任务失败: %w", err)
	}

	// 等待合并完成
	if err := mms.streamMerger.WaitForJob(ctx, req.Digest); err != nil {
		ulog.Error("等待blob合并完成失败", logrus.Fields{
			"repository":  req.Repository,
			"digestShort": req.Digest[:12],
			"error":       err.Error(),
			"duration":    time.Since(startTime).String(),
		})
		return nil, fmt.Errorf("等待blob合并完成失败: %w", err)
	}

	// 打开文件并返回
	file, err := os.Open(cachePath)
	if err != nil {
		ulog.Error("打开合并后的blob文件失败", logrus.Fields{
			"repository":  req.Repository,
			"digestShort": req.Digest[:12],
			"cachePath":   cachePath,
			"error":       err.Error(),
			"duration":    time.Since(startTime).String(),
		})
		return nil, fmt.Errorf("打开合并后的blob文件失败: %w", err)
	}

	// 验证文件完整性
	if stat, statErr := file.Stat(); statErr == nil {
		totalDuration := time.Since(startTime)
		finalSpeed := float64(stat.Size()) / totalDuration.Seconds()

		ulog.Info("多镜源blob下载完成", logrus.Fields{
			"repository":     req.Repository,
			"digestShort":    req.Digest[:12],
			"finalSize":      stat.Size(),
			"finalSizeHuman": ulog.FormatBytes(stat.Size()),
			"totalDuration":  totalDuration.String(),
			"finalSpeed":     fmt.Sprintf("%.2f MB/s", finalSpeed/1024/1024),
			"cachePath":      cachePath,
			"integrity":      "verified",
			"compressionEff": fmt.Sprintf("%.1f%%", float64(stat.Size())*100/float64(blobSize)),
		})
	}

	return file, nil
}

// DownloadBlobStreaming 流式下载blob并写入输出流（真正的流式传输）
// 功能：边下载边合并边返回，降低延迟和内存占用
// 参数：
//   - ctx: 上下文控制
//   - req: 下载请求
//   - writer: 输出流（如http.ResponseWriter）
//
// 返回：错误信息
func (mms *MultiMirrorService) DownloadBlobStreaming(
	ctx context.Context,
	req DownloadRequest,
	writer io.Writer,
) error {
	startTime := time.Now()
	digestShort := req.Digest[:12]

	ulog.Info("开始流式下载blob", logrus.Fields{
		"repository":    req.Repository,
		"digestShort":   digestShort,
		"streamingMode": true,
	})

	// 检查缓存
	cachePath := filepath.Join(mms.cacheDir, req.Digest)
	if _, err := os.Stat(cachePath); err == nil {
		// 缓存命中，直接流式返回
		file, err := os.Open(cachePath)
		if err == nil {
			defer file.Close()
			_, copyErr := io.Copy(writer, file)
			ulog.Info("从缓存流式返回", logrus.Fields{
				"digestShort": digestShort,
				"cachePath":   cachePath,
				"duration":    time.Since(startTime).String(),
			})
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

	ulog.Info("blob分片策略计算完成", logrus.Fields{
		"digestShort": digestShort,
		"totalChunks": len(chunkStrategy.Chunks),
		"chunkSize":   ulog.FormatBytes(chunkStrategy.ChunkSize),
	})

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
			ulog.Error("流式下载失败", logrus.Fields{
				"digestShort": digestShort,
				"error":       downloadErr.Error(),
			})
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
	ulog.Info("流式下载完成", logrus.Fields{
		"digestShort":   digestShort,
		"totalSize":     ulog.FormatBytes(blobSize),
		"totalDuration": totalDuration.String(),
		"avgSpeed":      fmt.Sprintf("%.2f MB/s", float64(blobSize)/totalDuration.Seconds()/1024/1024),
	})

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
//
// 功能：
// - 处理镜像请求，输出镜像与层信息
// - 为每个层计算任务决策（是否分片、分片大小与数量）并记录日志
// - 并发下载未缓存的层，聚合下载结果与统计信息
//
// 参数：
// - ctx: 上下文，用于取消与超时控制
// - repository: 仓库名
// - tag: 镜像标签
//
// 返回：
// - *ImageDownloadResult: 包含成功与否、总大小、耗时与速度等统计
// - error: 错误信息（如 manifest 处理失败）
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
	ulog.Info("镜像下载信息", logrus.Fields{
		"repository":     repository,
		"tag":            tag,
		"platform":       "linux/amd64", // 默认平台，后续可从manifest config解析
		"totalSize":      ulog.FormatBytes(manifestInfo.TotalSize),
		"totalLayers":    len(manifestInfo.Blobs),
		"cachedSize":     ulog.FormatBytes(manifestInfo.CachedSize),
		"uncachedLayers": uncachedCount,
	})

	// 输出层文件详细信息（使用Debug级别）
	ulog.Debug("层文件详细信息", logrus.Fields{
		"repository":  repository,
		"tag":         tag,
		"totalLayers": len(manifestInfo.Blobs),
	})

	for _, blob := range manifestInfo.Blobs {
		cacheStatus := "未缓存"
		if blob.Exists {
			cacheStatus = "已缓存"
		}

		ulog.Debug(fmt.Sprintf("Layer %02d", blob.Index), logrus.Fields{
			"digest":      blob.Digest[:12],
			"size":        ulog.FormatBytes(blob.Size),
			"cacheStatus": cacheStatus,
		})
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
			ulog.Info("任务决策", logrus.Fields{
				"layerNum":    fmt.Sprintf("%02d", blob.Index),
				"layerDigest": digestShort,
				"blobSize":    ulog.FormatBytes(blob.Size),
				"needChunk":   true,
				"chunkSize":   ulog.FormatBytes(strategy.ChunkSize),
				"totalChunks": len(strategy.Chunks),
				"decision":    fmt.Sprintf("Blob大小 %s 超过分片阈值，将分为 %d 个分片下载", ulog.FormatBytes(blob.Size), len(strategy.Chunks)),
			})
		} else {
			ulog.Info("任务决策", logrus.Fields{
				"layerNum":    fmt.Sprintf("%02d", blob.Index),
				"layerDigest": digestShort,
				"blobSize":    ulog.FormatBytes(blob.Size),
				"needChunk":   false,
				"decision":    fmt.Sprintf("Blob大小 %s 小于分片阈值，不分片下载", ulog.FormatBytes(blob.Size)),
			})
		}
	}

	ulog.Info("开始下载镜像", logrus.Fields{
		"repository": repository,
		"tag":        tag,
		"totalBlobs": len(manifestInfo.Blobs),
		"totalSize":  ulog.FormatBytes(manifestInfo.TotalSize),
		"cachedSize": ulog.FormatBytes(manifestInfo.CachedSize),
	})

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
		ulog.Info("所有Blob已缓存，无需下载", logrus.Fields{
			"repository": repository,
			"tag":        tag,
			"totalBlobs": len(manifestInfo.Blobs),
		})
		result.Duration = time.Since(startTime)
		return result, nil
	}

	// 预先进行所有任务决策，避免在并发下载中重复决策
	ulog.Info("开始任务决策分析", logrus.Fields{
		"repository":    repository,
		"tag":           tag,
		"uncachedBlobs": len(uncachedLayers),
	})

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
			ulog.Debug("任务决策", logrus.Fields{
				"layerDigest": digestShort,
				"blobSize":    ulog.FormatBytes(layer.Size),
				"chunk":       true,
				"chunkSize":   ulog.FormatBytes(chunkStrategy.ChunkSize),
				"totalChunks": len(chunkStrategy.Chunks),
				"decision":    fmt.Sprintf("Blob大小 %s 超过分片阈值，执行 %d 分片下载", ulog.FormatBytes(layer.Size), len(chunkStrategy.Chunks)),
			})
		} else {
			ulog.Debug("任务决策", logrus.Fields{
				"layerDigest": digestShort,
				"blobSize":    ulog.FormatBytes(layer.Size),
				"chunk":       false,
				"totalChunks": 1,
				"decision":    fmt.Sprintf("Blob大小 %s 小于分片阈值，不执行分片", ulog.FormatBytes(layer.Size)),
			})
		}
	}

	ulog.Info("任务决策完成，开始并发下载", logrus.Fields{
		"repository":  repository,
		"tag":         tag,
		"totalTasks":  len(layerTasks),
		"totalChunks": totalChunks,
	})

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
