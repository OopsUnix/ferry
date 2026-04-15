// multi_mirror_service.go 是 service 包的主入口，协调连接池、下载器和合并器，提供完整的镜像加速下载服务。

package service

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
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
	MirrorURLs                   []string      `json:"mirror_urls"`
	MaxConnPerMirror             int           `json:"max_conn_per_mirror"`
	ChunkSize                    int64         `json:"chunk_size"`
	MaxConcurrency               int           `json:"max_concurrency"`
	CacheDir                     string        `json:"cache_dir"`
	CacheEnabled                 bool          `json:"cache_enabled"`
	ConnectTimeout               time.Duration `json:"connect_timeout"`
	ReadTimeout                  time.Duration `json:"read_timeout"`
	MaxRetries                   int           `json:"max_retries"`
	RetryDelay                   time.Duration `json:"retry_delay"`
	BufferSize                   int           `json:"buffer_size"`
	MaxMemoryUsage               int64         `json:"max_memory_usage"`
	SentinelImage                string        `json:"sentinel_image"`
	InitialProbeDisabledDuration int           `json:"initial_probe_disabled_duration"`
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

func (mms *MultiMirrorService) InitialProbe(ctx context.Context) {
	sentinel := mms.config.SentinelImage
	if sentinel == "" {
		sentinel = "library/alpine:latest"
	}
	ulog.Infof("🚀 正在启动镜源实战化探测 (哨兵镜像: %s)...", sentinel)

	// 解析仓库和标签
	sentinelParts := strings.Split(sentinel, ":")
	repo := sentinelParts[0]
	tag := "latest"
	if len(sentinelParts) > 1 {
		tag = sentinelParts[1]
	}
	
	// 如果 repo 不包含 /，则补全 library/ 前缀 (Docker Hub 规范)
	if !strings.Contains(repo, "/") {
		repo = "library/" + repo
	}

	// 1. 获取清单以寻找探测用的 Blob
	manifestInfo, err := mms.manifestProcessor.ProcessImageRequest(ctx, repo, tag)
	if err != nil || len(manifestInfo.Blobs) == 0 {
		ulog.Warnf("探测预处理失败: 无法获取清单 (%v)", err)
		return
	}

	// 2. 选择一个大于 1MB 的层
	var probeBlob *model.BlobInfo
	for _, b := range manifestInfo.Blobs {
		if b.Size > 1024*1024 {
			probeBlob = &b
			break
		}
	}
	if probeBlob == nil {
		probeBlob = &manifestInfo.Blobs[0]
	}

	ulog.Infof("选中探测目标: %s (大小: %s)", probeBlob.Digest[:12], ulog.FormatBytes(probeBlob.Size))

	// 3. 并发探测所有镜源
	mirrors := mms.config.MirrorURLs
	disabledDuration := time.Duration(mms.config.InitialProbeDisabledDuration) * time.Hour
	if disabledDuration == 0 {
		disabledDuration = 24 * time.Hour
	}

	var wg sync.WaitGroup
	var successCount, limitedCount, failCount int32
	totalCount := int32(len(mirrors))

	for _, m := range mirrors {
		wg.Add(1)
		go func(mirror string) {
			defer wg.Done()

			start := time.Now()
			c, err := mms.connectionPool.GetClient(mirror)
			if err != nil {
				ulog.Warnf("探测失败 [%s]: 无法获取客户端 - %v", mirror, err)
				mms.DisableMirror(mirror, disabledDuration)
				atomic.AddInt32(&failCount, 1)
				return
			}
			defer mms.connectionPool.ReturnClient(mirror, c)

			// 发起 1MB 的 Range 请求进行实战测速
			probeSize := int64(1024 * 1024)
			if probeSize > probeBlob.Size {
				probeSize = probeBlob.Size
			}

			resp, err := c.GetBlobRange(ctx, mirror, repo, probeBlob.Digest, 0, probeSize-1)
			if err != nil {
				ulog.Warnf("探测失败 [%s]: 请求异常 - %v", mirror, err)
				mms.DisableMirror(mirror, disabledDuration)
				atomic.AddInt32(&failCount, 1)
				return
			}
			defer resp.Body.Close()

			// 检查 403 鉴权
			if resp.StatusCode == http.StatusForbidden {
				ulog.Warnf("探测失败 [%s]: 403 Forbidden (鉴权拒绝)", mirror)
				mms.DisableMirror(mirror, disabledDuration)
				atomic.AddInt32(&failCount, 1)
				return
			}

			// 检查 Range 支持情况
			if resp.StatusCode == http.StatusOK {
				// 虽然返回了数据，但不支持 Range (返回了全量)
				ulog.Infof("探测完成 [%s]: 不支持 Range 请求，已下调权重", mirror)
				mms.blobDownloader.balancer.SetRangeSupport(mirror, false)
				mms.UpdateMirrorStats(mirror, time.Since(start), probeSize, true)
				atomic.AddInt32(&limitedCount, 1)
				return
			}

			if resp.StatusCode != http.StatusPartialContent {
				ulog.Warnf("探测失败 [%s]: 意外的状态码 %d", mirror, resp.StatusCode)
				mms.DisableMirror(mirror, disabledDuration)
				atomic.AddInt32(&failCount, 1)
				return
			}

			// 读取 1MB 数据以测试带宽
			_, err = io.CopyN(io.Discard, resp.Body, probeSize)
			duration := time.Since(start)

			if err != nil {
				ulog.Warnf("探测失败 [%s]: 读取数据中断 - %v", mirror, err)
				mms.DisableMirror(mirror, disabledDuration)
				atomic.AddInt32(&failCount, 1)
			} else {
				ulog.Infof("探测成功 [%s]: 1MB 耗时 %v", mirror, duration.Truncate(time.Millisecond))
				mms.UpdateMirrorStats(mirror, duration, probeSize, true)
				atomic.AddInt32(&successCount, 1)
			}
		}(m)
	}
	wg.Wait()
	ulog.Infof("✅ 镜源采样探测完成，已建立初始权重画像 (总数: %d, 可用: %d, 受限: %d, 失败: %d)", 
		totalCount, successCount, limitedCount, failCount)
}

func (mms *MultiMirrorService) UpdateMirrorStats(m string, d time.Duration, size int64, s bool) {
	if mms.blobDownloader != nil {
		mms.blobDownloader.UpdateMirrorStats(m, d, size, s)
	}
}

func (mms *MultiMirrorService) DisableMirror(m string, duration time.Duration) {
	if mms.blobDownloader != nil {
		mms.blobDownloader.balancer.DisableMirror(m, duration)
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
