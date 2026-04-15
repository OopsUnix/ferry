// docker_service.go 是 service 包的主入口，协调连接池与通用下载引擎，提供针对 Docker Hub 镜像源的加速下载服务。

package service

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"docker-relay-service/internal/config"
	"docker-relay-service/internal/engine/core"
	"docker-relay-service/internal/registry/client"
	"docker-relay-service/internal/registry/model"
	ulog "docker-relay-service/internal/utils"
)

// DockerService 多镜源下载服务（针对 Docker Hub）
type DockerService struct {
	manifestProcessor *client.ManifestProcessor
	connectionPool    *MirrorConnectionPool
	engine            core.DownloadEngine
	cacheDir          string
	config            *DockerConfig
	mu                sync.RWMutex
}

type DockerConfig struct {
	MirrorURLs                   []string            `json:"mirror_urls"`
	MaxConnPerMirror             int                 `json:"max_conn_per_mirror"`
	ChunkSize                    int64               `json:"chunk_size"`
	CacheDir                     string              `json:"cache_dir"`
	CacheMaxSizeGB               int                 `json:"cache_max_size_gb"`
	CacheEnabled                 bool                `json:"cache_enabled"`
	BufferSize                   int                 `json:"buffer_size"`
	SentinelImage                string              `json:"sentinel_image"`
	InitialProbeDisabledDuration int                 `json:"initial_probe_disabled_duration"`
	Engine                       config.EngineConfig `json:"engine"`
}

func NewDockerService(cfg *DockerConfig) (*DockerService, error) {
	if cfg.CacheDir == "" {
		cfg.CacheDir = "./cache"
	}

	cp := NewMirrorConnectionPool(cfg.MirrorURLs, cfg.MaxConnPerMirror)
	mp := client.NewManifestProcessor(cfg.CacheDir, cfg.MirrorURLs)

	// 初始化通用引擎，使用 docker 子目录进行模块化隔离
	dockerCacheDir := filepath.Join(cfg.CacheDir, "docker")
	engine, err := core.NewDownloadEngine(dockerCacheDir, cfg.CacheMaxSizeGB*1024, cfg.Engine)
	if err != nil {
		return nil, fmt.Errorf("failed to init download engine: %w", err)
	}

	return &DockerService{
		manifestProcessor: mp,
		connectionPool:    cp,
		engine:            engine,
		cacheDir:          cfg.CacheDir,
		config:            cfg,
	}, nil
}

// DownloadBlobStreaming 提交下载请求至通用引擎
func (ds *DockerService) DownloadBlobStreaming(ctx context.Context, req model.DownloadRequest, writer io.Writer) error {
	dp := ds.GetResourceProvider(req.Repository)
	return ds.engine.DownloadAndStream(ctx, dp, req.Digest, writer)
}

// GetResourceProvider 获取资源提供者
func (ds *DockerService) GetResourceProvider(repository string) *DockerResourceProvider {
	return NewDockerResourceProvider(ds.manifestProcessor.GetClient(), ds.connectionPool, ds.config.MirrorURLs, repository)
}

func (ds *DockerService) getDownloadMode() string {
	if ds.config.ChunkSize > 0 {
		return fmt.Sprintf("固定分片 %s", ulog.FormatBytes(ds.config.ChunkSize))
	}
	return "自适应分片"
}

// AnalyzeImageInventory 触发清单分析
func (ds *DockerService) AnalyzeImageInventory(ctx context.Context, repository, tag string) {
	ds.manifestProcessor.ProcessImageRequest(ctx, repository, tag)
}

// InitialProbe 初始采样探测并为引擎注入长期信誉
func (ds *DockerService) InitialProbe(ctx context.Context) {
	sentinel := ds.config.SentinelImage
	if sentinel == "" {
		sentinel = "library/alpine:latest"
	}
	ulog.Infof("🚀 正在启动镜源采样探测 (哨兵镜像: %s)...", sentinel)

	// 1. 获取清单
	repo := sentinel
	tag := "latest"
	if parts := strings.Split(sentinel, ":"); len(parts) > 1 {
		repo, tag = parts[0], parts[1]
	}
	if !strings.Contains(repo, "/") {
		repo = "library/" + repo
	}

	manifestInfo, err := ds.manifestProcessor.ProcessImageRequest(ctx, repo, tag)
	if err != nil || len(manifestInfo.Blobs) == 0 {
		ulog.Warnf("探测预处理失败: 无法获取清单 (%v)", err)
		return
	}

	// 2. 选取探测目标 (512KB)
	var probeBlob *model.BlobInfo
	for _, b := range manifestInfo.Blobs {
		if b.Size > 512*1024 {
			probeBlob = &b
			break
		}
	}
	if probeBlob == nil {
		probeBlob = &manifestInfo.Blobs[0]
	}

	platformStr := "unknown"
	if manifestInfo.Platform != "" && manifestInfo.Architecture != "" {
		platformStr = fmt.Sprintf("%s/%s", manifestInfo.Platform, manifestInfo.Architecture)
	}
	ulog.Infof("采样镜像层: %s/%s (大小: %s)", platformStr, probeBlob.Digest, ulog.FormatBytes(probeBlob.Size))

	// 3. 并发探测并反馈信誉库
	mirrors := ds.config.MirrorURLs
	type probeResult struct {
		mirror   string
		status   string // "+", "-", "#"
		size     int64
		duration time.Duration
		err      error
	}

	var wg sync.WaitGroup
	results := make([]*probeResult, len(mirrors))
	var successCount, limitedCount, failCount int32
	totalCount := int32(len(mirrors))

	// 获取引擎底层的信誉库以注入探测结果
	engineImpl, ok := ds.engine.(*core.DefaultEngine)
	var reputationStore interface {
		Report(string, int64, time.Duration, bool)
	}
	if ok {
		// GetReputationStore() 返回 *scheduler.ReputationStore，它实现了该接口
		reputationStore = engineImpl.GetReputationStore()
	}

	for i, m := range mirrors {
		wg.Add(1)
		go func(idx int, mirror string) {
			defer wg.Done()
			res := &probeResult{mirror: mirror, status: "-"}
			results[idx] = res

			start := time.Now()
			c, err := ds.connectionPool.GetClient(mirror)
			if err != nil {
				res.err = err
				atomic.AddInt32(&failCount, 1)
				return
			}

			probeSize := int64(512 * 1024)
			if probeSize > probeBlob.Size {
				probeSize = probeBlob.Size
			}
			res.size = probeSize

			// 使用标准化客户端执行 Range 请求
			resp, err := c.GetBlobRange(ctx, mirror, repo, probeBlob.Digest, 0, probeSize-1)
			if err != nil {
				res.err = err
				atomic.AddInt32(&failCount, 1)
				return
			}
			defer resp.Body.Close()

			if resp.StatusCode != http.StatusPartialContent {
				if resp.StatusCode == http.StatusOK {
					res.status = "#"
					atomic.AddInt32(&limitedCount, 1)
				} else {
					res.err = fmt.Errorf("HTTP %d", resp.StatusCode)
					atomic.AddInt32(&failCount, 1)
				}
				return
			}

			n, err := io.CopyN(io.Discard, resp.Body, probeSize)
			res.duration = time.Since(start)

			if err == nil && n == probeSize {
				res.status = "+"
				atomic.AddInt32(&successCount, 1)

				// 将实战探测结果反馈给引擎画像
				if reputationStore != nil {
					reputationStore.Report(mirror, probeSize, res.duration, true)
				}
			} else {
				res.err = err
				atomic.AddInt32(&failCount, 1)
			}
		}(i, m)
	}
	wg.Wait()

	// 格式化树状日志输出
	var sb strings.Builder
	sb.WriteString("Docker 镜像源初始权重画像探测完成：\n")
	sb.WriteString(fmt.Sprintf("🗃️ docker.io (总数: %d, 可用: %d, 受限: %d, 失败: %d)\n",
		totalCount, successCount, limitedCount, failCount))

	for i, res := range results {
		connector := "├──"
		if i == len(results)-1 {
			connector = "└──"
		}

		statusMarker := fmt.Sprintf("[%s]", res.status)
		durationStr := res.duration.Truncate(time.Millisecond).String()
		if res.status == "-" {
			durationStr = "FAILED"
			if res.err != nil {
				durationStr = fmt.Sprintf("ERR: %v", res.err)
			}
		} else if res.status == "#" {
			durationStr = "LIMITED"
		}

		sb.WriteString(fmt.Sprintf("%s [%02d] %s %-40s | %6s | %s\n",
			connector, i+1, statusMarker, res.mirror,
			ulog.FormatBytes(res.size), durationStr))
	}
	ulog.Info(sb.String())
}

func (ds *DockerService) Close() error {
	if ds.engine != nil {
		return ds.engine.Close()
	}
	return nil
}
