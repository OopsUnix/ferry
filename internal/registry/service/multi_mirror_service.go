// multi_mirror_service.go 是 service 包的主入口，协调连接池、下载器和合并器，提供完整的镜像加速下载服务。

package service

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"docker-relay-service/internal/registry/client"
	"docker-relay-service/internal/registry/model"
	ulog "docker-relay-service/internal/utils"
)

// MultiMirrorService 多镜源下载服务
type MultiMirrorService struct {
	manifestProcessor *client.ManifestProcessor
	connectionPool    *MirrorConnectionPool
	blobDownloader    *BlobChunkDownloader
	streamMerger      *StreamMerger
	cacheDir          string
	config            *MultiMirrorConfig
	stats             *ServiceStats
	mu                sync.RWMutex
}

type MultiMirrorConfig struct {
	MirrorURLs       []string      `json:"mirror_urls"`
	MaxConnPerMirror int           `json:"max_conn_per_mirror"`
	ChunkSize        int64         `json:"chunk_size"`
	MaxConcurrency   int           `json:"max_concurrency"`
	CacheDir         string        `json:"cache_dir"`
	CacheEnabled     bool          `json:"cache_enabled"`
	ConnectTimeout   time.Duration `json:"connect_timeout"`
	ReadTimeout      time.Duration `json:"read_timeout"`
	MaxRetries       int           `json:"max_retries"`
	RetryDelay       time.Duration `json:"retry_delay"`
	BufferSize       int           `json:"buffer_size"`
	MaxMemoryUsage   int64         `json:"max_memory_usage"`
}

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

func NewMultiMirrorService(config *MultiMirrorConfig) (*MultiMirrorService, error) {
	if err := os.MkdirAll(config.CacheDir, 0755); err != nil {
		return nil, err
	}
	mp := client.NewManifestProcessor(config.CacheDir, config.MirrorURLs)
	cp := NewMirrorConnectionPool(config.MirrorURLs, config.MaxConnPerMirror)
	bd := NewBlobChunkDownloaderWithPool(config.MirrorURLs, cp)
	sm, err := NewStreamMerger(config.CacheDir, config.BufferSize, config.MaxMemoryUsage)
	if err != nil {
		return nil, err
	}
	return &MultiMirrorService{
		manifestProcessor: mp,
		connectionPool:    cp,
		blobDownloader:    bd,
		streamMerger:      sm,
		cacheDir:          config.CacheDir,
		config:            config,
		stats:             &ServiceStats{},
	}, nil
}

// AnalyzeImageInventory 仅用于触发第一阶段的清单发现日志输出
func (mms *MultiMirrorService) AnalyzeImageInventory(ctx context.Context, repository, tag string) {
	if mms.manifestProcessor != nil {
		mms.manifestProcessor.ProcessImageRequest(ctx, repository, tag)
	}
}

func (mms *MultiMirrorService) DownloadBlobStreaming(ctx context.Context, req model.DownloadRequest, writer io.Writer) error {
	cachePath := ulog.GetSafeCachePath(mms.cacheDir, req.Digest)

	// 1. 检查是否存在已完成的缓存
	if _, err := os.Stat(cachePath); err == nil {
		f, err := os.Open(cachePath)
		if err == nil {
			defer f.Close()
			ulog.Infof("命中本地缓存，直接流式输出: %s", req.Digest[:12])
			_, err = io.Copy(writer, f)
			return err
		}
	}

	// 2. 获取 Blob 大小以进行分片决策
	blobSize, err := mms.getBlobSize(ctx, req.Repository, req.Digest)
	if err != nil {
		return err
	}

	// 在开始流式传输前，设置 Content-Length 响应头，帮助客户端校验
	if rw, ok := writer.(http.ResponseWriter); ok {
		rw.Header().Set("Content-Length", fmt.Sprintf("%d", blobSize))
		rw.Header().Set("Content-Type", "application/octet-stream")
		rw.WriteHeader(http.StatusOK)
	}

	// 3. 准备临时文件
	// 确保父目录存在（例如 sha256 子目录）
	if err := os.MkdirAll(filepath.Dir(cachePath), 0755); err != nil {
		return fmt.Errorf("创建缓存子目录失败: %w", err)
	}

	tempCachePath := cachePath + ".tmp"
	cacheFile, err := os.OpenFile(tempCachePath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return fmt.Errorf("创建临时缓存文件失败: %w", err)
	}

	// 确保文件被关闭，且在失败时被清理
	var downloadSuccess bool
	defer func() {
		cacheFile.Close()
		if !downloadSuccess {
			os.Remove(tempCachePath)
		}
	}()

	// 4. 初始化分片决策
	blobInfo := model.BlobInfo{Digest: req.Digest, Size: blobSize}
	chunkStrategy := mms.blobDownloader.CalculateBlobChunks(req.Digest, blobSize)

	chunkCh := make(chan ChunkResult, len(chunkStrategy.Chunks))
	go func() {
		defer close(chunkCh)
		mms.blobDownloader.DownloadBlobChunksStreaming(ctx, req.Repository, blobInfo, chunkStrategy.Chunks, chunkCh)
	}()

	// 5. 合并并同时写入客户端和缓存文件
	err = mms.streamMerger.MergeAndStreamToWriter(ctx, req.Digest, blobSize, len(chunkStrategy.Chunks), chunkCh, writer, cacheFile)
	if err != nil {
		return fmt.Errorf("合并下载并缓存失败: %w", err)
	}

	// 6. 持久化成功处理
	if err := cacheFile.Sync(); err != nil {
		return fmt.Errorf("磁盘同步失败: %w", err)
	}
	cacheFile.Close()

	// 7. 严格校验：在存入缓存前验证 SHA256
	ulog.Debugf("正在校验 Blob 完整性: %s", req.Digest[:12])
	if err := ulog.VerifyFileSHA256(tempCachePath, req.Digest); err != nil {
		return fmt.Errorf("Blob 校验失败: %w", err)
	}

	if err := os.Rename(tempCachePath, cachePath); err != nil {
		return fmt.Errorf("重命名缓存文件失败: %w", err)
	}

	downloadSuccess = true
	ulog.Infof("Blob 校验通过并缓存成功: %s (%s)", req.Digest[:12], ulog.FormatBytes(blobSize))
	return nil
}

func (mms *MultiMirrorService) getBlobSize(ctx context.Context, repository, digest string) (int64, error) {
	for _, m := range mms.config.MirrorURLs {
		size, err := mms.connectionPool.GetBlobSize(ctx, m, repository, digest)
		if err == nil {
			return size, nil
		}
	}
	return 0, fmt.Errorf("无法获取大小")
}

func (mms *MultiMirrorService) InitialProbe(ctx context.Context, workers int) {
	mirrors := mms.config.MirrorURLs
	if workers <= 0 {
		workers = 1
	}
	sem := make(chan struct{}, workers)
	results := make(chan bool, len(mirrors))
	for _, m := range mirrors {
		m := m
		sem <- struct{}{}
		go func() {
			defer func() { <-sem }()
			c, err := mms.connectionPool.GetClient(m)
			if err != nil {
				results <- false
				return
			}
			defer mms.connectionPool.ReturnClient(m, c)
			code, _ := c.PingV2(ctx, m)
			results <- (code == 200 || code == 401)
		}()
	}
	for i := 0; i < len(mirrors); i++ {
		<-results
	}
}

func (mms *MultiMirrorService) UpdateMirrorStats(m string, d time.Duration, s bool) {
	if mms.blobDownloader != nil {
		mms.blobDownloader.UpdateMirrorStats(m, d, s)
	}
}

func (mms *MultiMirrorService) GetDetailedStats() map[string]interface{} {
	stats := make(map[string]interface{})
	stats["connection_pool"] = mms.connectionPool.GetStats()
	stats["downloader"] = mms.blobDownloader.GetBalancerStats()
	stats["merger"] = mms.streamMerger.GetStats()
	return stats
}

func (mms *MultiMirrorService) Close() error {
	mms.connectionPool.Close()
	mms.blobDownloader.Close()
	mms.streamMerger.Close()
	return nil
}
