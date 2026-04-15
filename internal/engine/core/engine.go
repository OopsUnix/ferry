// engine.go 实现了 DownloadEngine 接口，是通用分片下载引擎的主控制逻辑。

package core

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"docker-relay-service/internal/config"
	"docker-relay-service/internal/engine/provider"
	"docker-relay-service/internal/engine/scheduler"
	"docker-relay-service/internal/engine/storage"
	"docker-relay-service/internal/engine/transport"
	ulog "docker-relay-service/internal/utils"
)

// DefaultEngine 默认下载引擎实现
type DefaultEngine struct {
	storageMgr *storage.StorageManager
	reputation *scheduler.ReputationStore
	config     config.EngineConfig
	httpClient *http.Client
	mu         sync.Mutex
}

// NewDownloadEngine 根据配置初始化下载引擎
func NewDownloadEngine(cacheDir string, cacheSizeMB int, cfg config.EngineConfig) (*DefaultEngine, error) {
	sm, err := storage.NewStorageManager(cacheDir, cacheSizeMB)
	if err != nil {
		return nil, err
	}

	// 初始化持久化信誉库
	rep, _ := scheduler.NewReputationStore(filepath.Join(cacheDir, "reputation.json"))

	// 初始化传输层客户端 (使用内置的高性能默认值)
	httpClient := &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:        200,
			MaxIdleConnsPerHost: 50,
			IdleConnTimeout:     90 * time.Second,
			DisableCompression:  true,
			ForceAttemptHTTP2:   true,
		},
		Timeout: 60 * time.Second,
	}

	return &DefaultEngine{
		storageMgr: sm,
		reputation: rep,
		config:     cfg,
		httpClient: httpClient,
	}, nil
}

func (e *DefaultEngine) Submit(ctx context.Context, rp provider.ResourceProvider, resourceID string) error {
	return e.DownloadAndStream(ctx, rp, resourceID, io.Discard)
}

func (e *DefaultEngine) DownloadAndStream(ctx context.Context, rp provider.ResourceProvider, resourceID string, writer io.Writer) error {
	// 1. 获取元数据
	meta, err := rp.GetMetadata(ctx, resourceID)
	if err != nil {
		return fmt.Errorf("failed to get metadata: %w", err)
	}

	// 2. 检查缓存 (CAS)
	if e.storageMgr.CheckExistence(resourceID, meta.Size) {
		ulog.Infof("命中全局 CAS 缓存: %s", resourceID[:12])
		f, err := os.Open(e.storageMgr.GetCachePath(resourceID))
		if err == nil {
			defer f.Close()
			_, err = io.Copy(writer, f)
			return err
		}
	}

	// 3. 准备下载环境
	cachePath := e.storageMgr.GetCachePath(resourceID)
	metaPath := cachePath + ".meta"
	
	if err := e.storageMgr.Preallocate(cachePath, meta.Size); err != nil {
		return err
	}

	// 动态计算位图精度 (根据配置的 SliceSizeKB)
	sliceSize := int64(e.config.SliceSizeKB) * 1024
	numChunks := int((meta.Size + sliceSize - 1) / sliceSize)

	ulog.Debugf("🧩 Blob Partitioning Strategy (%s): Total %s, SliceSize: %d KB, Total Slices: %d",
		resourceID[:12], ulog.FormatBytes(meta.Size), e.config.SliceSizeKB, numChunks)

	bitmap, err := storage.NewBitmap(metaPath, numChunks)
	if err != nil {
		return err
	}

	// 4. 初始化调度与负载均衡
	nodes, err := rp.GetNodes(ctx, resourceID)
	if err != nil || len(nodes) == 0 {
		return fmt.Errorf("no available download nodes")
	}

	balancer := scheduler.NewWeightBalancer(nodes, e.reputation)
	sch := scheduler.NewAdaptiveScheduler(meta.Size)
	
	// 断点续传初始化
	firstUnfinished := 0
	for i := 0; i < numChunks; i++ {
		if !bitmap.IsCompleted(i) {
			firstUnfinished = i
			break
		}
	}
	sch.SkipAlreadyCompleted(int64(firstUnfinished) * sliceSize)

	// 5. 创建流式合并器
	f, err := os.OpenFile(cachePath, os.O_RDWR, 0644)
	if err != nil {
		return err
	}
	defer f.Close()

	merger := storage.NewSlidingWindowMerger(f, bitmap, meta.Size, sliceSize, sha256.New())
	defer merger.Close()

	// 6. 启动 Worker 池
	pool := transport.NewWorkerPool(
		e.config.MaxConcurrency,
		e.httpClient,
		balancer,
		sch,
		rp,
		resourceID,
		f,
		func(offset int, size int64) {
			startIdx := offset / int(sliceSize)
			endIdx := int(int64(offset)+size-1) / int(sliceSize)
			for i := startIdx; i <= endIdx; i++ {
				bitmap.MarkCompleted(i)
			}
			merger.NotifyChunkDone()
		},
	)

	gCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var downloadErr error
	var streamErr error
	var wg sync.WaitGroup

	wg.Add(2)
	go func() {
		defer wg.Done()
		downloadErr = pool.Start(gCtx)
		if downloadErr != nil {
			cancel() 
		}
	}()

	go func() {
		defer wg.Done()
		streamErr = merger.StreamTo(gCtx, writer)
	}()

	wg.Wait()

	if downloadErr != nil {
		return fmt.Errorf("download error: %w", downloadErr)
	}
	if streamErr != nil {
		return fmt.Errorf("streaming error: %w", streamErr)
	}

	actualHash := merger.GetHash()
	if meta.Checksum != "" && actualHash != meta.Checksum {
		return fmt.Errorf("checksum mismatch: expected %s, got %s", meta.Checksum, actualHash)
	}

	os.Remove(metaPath) 
	e.storageMgr.RegisterEntry(resourceID, meta.Size)
	
	return rp.OnCompleted(ctx, resourceID, cachePath)
}

func (e *DefaultEngine) GetStats() map[string]interface{} {
	return map[string]interface{}{
		"status": "active",
		"config": e.config,
	}
}

func (e *DefaultEngine) GetReputationStore() *scheduler.ReputationStore {
	return e.reputation
}

func (e *DefaultEngine) Close() error {
	if e.reputation != nil {
		return e.reputation.Close()
	}
	return nil
}
