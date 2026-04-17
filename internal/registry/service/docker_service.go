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
	"docker-relay-service/internal/engine/scheduler"
	"docker-relay-service/internal/registry/auth"
	"docker-relay-service/internal/registry/client"
	"docker-relay-service/internal/registry/model"
	ulog "docker-relay-service/internal/utils"
)

// DockerService 多镜源下载服务（针对 Docker Hub 等）
type DockerService struct {
	manifestProcessor *client.ManifestProcessor
	connectionPool    *MirrorConnectionPool
	engine            core.DownloadEngine
	cacheDir          string
	config            *DockerConfig
	mu                sync.RWMutex
}

type DockerConfig struct {
	Registry                     string              `json:"registry"`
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

	// 创建全局共享的认证管理器，使用独立的基础客户端
	authClient := &http.Client{Timeout: 30 * time.Second}
	am := auth.NewAuthManager(authClient)

	cp := NewMirrorConnectionPool(cfg.MirrorURLs, cfg.MaxConnPerMirror, am)
	mp := client.NewManifestProcessor(cfg.CacheDir, cfg.MirrorURLs, am)

	// 初始化通用引擎，使用子目录进行模块化隔离
	storageSubDir := strings.ReplaceAll(cfg.Registry, ".", "_")
	dockerCacheDir := filepath.Join(cfg.CacheDir, storageSubDir)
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
	return "智能自适应分片"
}

// GetEngineStats 获取底层下载引擎的统计信息
func (ds *DockerService) GetEngineStats() map[string]interface{} {
	if ds.engine != nil {
		return ds.engine.GetStats()
	}
	return nil
}

// AnalyzeImageInventory 触发清单分析
func (ds *DockerService) AnalyzeImageInventory(ctx context.Context, repository, tag string) {
	ds.manifestProcessor.ProcessImageRequest(ctx, repository, tag)
}

// InitialProbe 初始采样探测并为引擎注入长期信誉
func (ds *DockerService) InitialProbe(ctx context.Context) {
	sentinel := ds.config.SentinelImage
	ulog.Infof("🚀 正在启动镜源采样探测 (Registry: %s, 哨兵镜像: %s)...", ds.config.Registry, sentinel)

	// 0. Token 预热
	repo := sentinel
	tag := "latest"
	if parts := strings.Split(sentinel, ":"); len(parts) > 1 {
		repo, tag = parts[0], parts[1]
	}
	if !strings.Contains(repo, "/") {
		repo = "library/" + repo
	}

	scope := "repository:" + repo + ":pull"

	// 动态确定主 Registry 地址 (用于 Token 获取)
	mainRegistry := "https://" + ds.config.Registry
	if ds.config.Registry == "docker.io" {
		mainRegistry = "https://registry-1.docker.io"
	}

	ulog.Infof("正在预热 %s Token: %s", ds.config.Registry, scope)
	if _, err := ds.manifestProcessor.GetClient().EnsureToken(ctx, mainRegistry, repo, scope); err != nil {
		ulog.Warnf("Token 预热失败 (不影响后续流程): %v", err)
	} else {
		ulog.Infof("✅ Token 预热成功")
	}

	// 1. 获取清单
	manifestInfo, err := ds.manifestProcessor.ProcessImageRequest(ctx, repo, tag)
	if err != nil || len(manifestInfo.Blobs) == 0 {
		ulog.Warnf("%s 探测预处理失败: 无法获取清单 (%v)", ds.config.Registry, err)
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
	dp := ds.GetResourceProvider(repo)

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

			// 能力判定与归因
			if err == nil {
				defer resp.Body.Close()

				if resp.StatusCode == http.StatusPartialContent {
					// 1. 标准分片支持
					n, err := io.CopyN(io.Discard, resp.Body, probeSize)
					res.duration = time.Since(start)
					if err == nil && n == probeSize {
						res.status = "+"
						atomic.AddInt32(&successCount, 1)
						if ds.engine != nil {
							ds.engine.ReportWithReason(dp, mirror, probeSize, res.duration, true, scheduler.ReasonNone)
						}
					}
				} else if resp.StatusCode == http.StatusOK {
					// 2. 仅支持全量 (强制返回 200 OK)
					res.status = "#"
					atomic.AddInt32(&limitedCount, 1)
					if ds.engine != nil {
						ds.engine.ReportWithReason(dp, mirror, 0, time.Since(start), true, scheduler.ReasonRangeUnsupported)
					}
				} else if resp.StatusCode == http.StatusBadRequest {
					// 3. 不支持 Range 头 (返回 400)
					res.status = "#"
					res.err = fmt.Errorf("Range Unsupported")
					atomic.AddInt32(&limitedCount, 1)
					if ds.engine != nil {
						ds.engine.ReportWithReason(dp, mirror, 0, time.Since(start), true, scheduler.ReasonRangeUnsupported)
					}
				} else if resp.StatusCode == http.StatusTooManyRequests {
					// 4. 限流
					res.status = "-"
					res.err = fmt.Errorf("Rate Limited")
					atomic.AddInt32(&failCount, 1)
					if ds.engine != nil {
						ds.engine.ReportWithReason(dp, mirror, 0, time.Since(start), false, scheduler.ReasonRateLimit)
					}
				} else if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
					// 5. 认证/权限失败
					res.status = "-"
					res.err = fmt.Errorf("Auth Failed (%d)", resp.StatusCode)
					atomic.AddInt32(&failCount, 1)
					if ds.engine != nil {
						ds.engine.ReportWithReason(dp, mirror, 0, time.Since(start), false, scheduler.ReasonAuthDenied)
					}
				} else {
					// 其他 HTTP 错误
					res.err = fmt.Errorf("HTTP %d", resp.StatusCode)
					atomic.AddInt32(&failCount, 1)
					if ds.engine != nil {
						ds.engine.Report(dp, mirror, 0, time.Since(start), false)
					}
				}
			} else {
				// 网络级错误 (Timeout, DNS, EOF)
				res.err = err
				atomic.AddInt32(&failCount, 1)
				if ds.engine != nil {
					// 将网络连接问题归因为超时
					ds.engine.ReportWithReason(dp, mirror, 0, time.Since(start), false, scheduler.ReasonTimeout)
				}
			}
		}(i, m)
	}
	wg.Wait()

	// 格式化树状日志输出
	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("%s 镜源初始权重画像探测完成：\n", ds.config.Registry))
	sb.WriteString(fmt.Sprintf("🗃️ %s (总数: %d, 可用: %d, 受限: %d, 失败: %d)\n",
		ds.config.Registry, totalCount, successCount, limitedCount, failCount))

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
