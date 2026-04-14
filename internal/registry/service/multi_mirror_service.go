// multi_mirror_service.go 是 service 包的主入口，协调连接池、下载器和合并器，提供完整的镜像加速下载服务。

package service

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"docker-relay-service/internal/registry"
	"docker-relay-service/internal/registry/client"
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
	MirrorURLs       []string `json:"mirror_urls"`
	MaxConnPerMirror int      `json:"max_conn_per_mirror"`
	ChunkSize      int64 `json:"chunk_size"`
	MaxConcurrency int   `json:"max_concurrency"`
	CacheDir     string `json:"cache_dir"`
	CacheEnabled bool   `json:"cache_enabled"`
	ConnectTimeout time.Duration `json:"connect_timeout"`
	ReadTimeout    time.Duration `json:"read_timeout"`
	MaxRetries int           `json:"max_retries"`
	RetryDelay time.Duration `json:"retry_delay"`
	BufferSize     int   `json:"buffer_size"`
	MaxMemoryUsage int64 `json:"max_memory_usage"`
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
	if err := os.MkdirAll(config.CacheDir, 0755); err != nil { return nil, err }
	mp := client.NewManifestProcessor(config.CacheDir, config.MirrorURLs)
	cp := NewMirrorConnectionPool(config.MirrorURLs, config.MaxConnPerMirror)
	bd := NewBlobChunkDownloaderWithPool(config.MirrorURLs, cp)
	sm, err := NewStreamMerger(config.CacheDir, config.BufferSize, config.MaxMemoryUsage)
	if err != nil { return nil, err }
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

func (mms *MultiMirrorService) DownloadBlobStreaming(ctx context.Context, req registry.DownloadRequest, writer io.Writer) error {
	digestShort := req.Digest
	if len(digestShort) > 12 { digestShort = digestShort[:12] }
	cachePath := filepath.Join(mms.cacheDir, req.Digest)
	if _, err := os.Stat(cachePath); err == nil {
		f, err := os.Open(cachePath)
		if err == nil {
			defer f.Close()
			_, err = io.Copy(writer, f)
			return err
		}
	}
	blobSize, err := mms.getBlobSize(ctx, req.Repository, req.Digest)
	if err != nil { return err }
	blobInfo := registry.BlobInfo{Digest: req.Digest, Size: blobSize}
	chunkStrategy := mms.blobDownloader.CalculateBlobChunks(blobSize)
	tempCachePath := cachePath + ".tmp"
	cacheFile, err := os.Create(tempCachePath)
	if err != nil { return err }
	defer func() {
		cacheFile.Close()
		if err == nil { os.Rename(tempCachePath, cachePath) } else { os.Remove(tempCachePath) }
	}()
	chunkCh := make(chan ChunkResult, len(chunkStrategy.Chunks))
	go func() {
		defer close(chunkCh)
		mms.blobDownloader.DownloadBlobChunksStreaming(ctx, req.Repository, blobInfo, chunkStrategy.Chunks, chunkCh)
	}()
	err = mms.streamMerger.MergeAndStreamToWriter(ctx, req.Digest, blobSize, len(chunkStrategy.Chunks), chunkCh, writer, cacheFile)
	return err
}

func (mms *MultiMirrorService) getBlobSize(ctx context.Context, repository, digest string) (int64, error) {
	for _, m := range mms.config.MirrorURLs {
		size, err := mms.connectionPool.GetBlobSize(ctx, m, repository, digest)
		if err == nil { return size, nil }
	}
	return 0, fmt.Errorf("无法获取大小")
}

func (mms *MultiMirrorService) InitialProbe(ctx context.Context, workers int) {
	mirrors := mms.config.MirrorURLs
	if workers <= 0 { workers = 1 }
	sem := make(chan struct{}, workers)
	results := make(chan bool, len(mirrors))
	for _, m := range mirrors {
		m := m
		sem <- struct{}{}
		go func() {
			defer func() { <-sem }()
			c, err := mms.connectionPool.GetClient(m)
			if err != nil { results <- false; return }
			defer mms.connectionPool.ReturnClient(m, c)
			code, _ := c.PingV2(ctx, m)
			results <- (code == 200 || code == 401)
		}()
	}
	for i := 0; i < len(mirrors); i++ { <-results }
}

func (mms *MultiMirrorService) UpdateMirrorStats(m string, d time.Duration, s bool) {
	if mms.blobDownloader != nil { mms.blobDownloader.UpdateMirrorStats(m, d, s) }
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
