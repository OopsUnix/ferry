// docker_service.go 是 service 包的主入口，协调连接池与通用下载引擎，提供针对 Docker Hub 镜像源的加速下载服务。

package service

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oopsunix/ferry/internal/config"
	"github.com/oopsunix/ferry/internal/engine/core"
	"github.com/oopsunix/ferry/internal/engine/scheduler"
	"github.com/oopsunix/ferry/internal/registry/auth"
	"github.com/oopsunix/ferry/internal/registry/client"
	"github.com/oopsunix/ferry/internal/registry/model"
	ulog "github.com/oopsunix/ferry/internal/utils"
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

// DownloadBlobRange 按字节区间（含端点）提交下载请求并流式输出（Range 请求加速）
func (ds *DockerService) DownloadBlobRange(ctx context.Context, req model.DownloadRequest, writer io.Writer, start, end int64) error {
	dp := ds.GetResourceProvider(req.Repository)
	return ds.engine.DownloadRangeAndStream(ctx, dp, req.Digest, writer, start, end)
}

// GetResourceProvider 获取资源提供者
func (ds *DockerService) GetResourceProvider(repository string) *DockerResourceProvider {
	// 将引擎信誉库注入 Provider: 元数据探测与 Range 调度共享同一份节点健康画像
	var rep *scheduler.ReputationStore
	if es, ok := ds.engine.(interface{ GetReputationStore() *scheduler.ReputationStore }); ok {
		rep = es.GetReputationStore()
	}
	return NewDockerResourceProvider(ds.manifestProcessor.GetClient(), ds.connectionPool, ds.config.MirrorURLs, repository, ds.config.Registry, rep)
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

// UpdateEnginePolicy 配置热重载时将新下载策略推送至底层引擎
func (ds *DockerService) UpdateEnginePolicy(cfg config.EngineConfig) {
	if ds.engine != nil {
		ds.engine.UpdatePolicy(config.NewEnginePolicy(cfg))
	}
}

// ReportMirrorPerformance 上报指定镜像源的请求表现 (供外部探测任务与测试注入)
func (ds *DockerService) ReportMirrorPerformance(url string, bytes int64, duration time.Duration, success bool, reason string) {
	if ds.engine == nil {
		return
	}
	dp := ds.GetResourceProvider("")
	ds.engine.ReportWithReason(dp, url, bytes, duration, success, reason)
}

// AnalyzeImageInventory 触发清单分析
func (ds *DockerService) AnalyzeImageInventory(ctx context.Context, repository, tag string) {
	ds.manifestProcessor.ProcessImageRequest(ctx, repository, tag)
}

// GetManifestContent 获取清单原始内容（带 TTL 缓存与并发合并；失败由调用方回退代理回源）
func (ds *DockerService) GetManifestContent(ctx context.Context, repo, reference, accept string) ([]byte, string, string, error) {
	start := time.Now()
	res, err := ds.manifestProcessor.GetManifestContent(ctx, repo, reference, accept)
	if err != nil {
		return nil, "", "", err
	}
	// 将清单命中源的表现反馈给引擎信誉（对未知 URL 自动建档），辅助镜像源排序
	if !res.Cached && res.Mirror != "" {
		ds.ReportMirrorPerformance(res.Mirror, int64(len(res.Body)), time.Since(start), true, "")
	}
	return res.Body, res.ContentType, res.Digest, nil
}

// InitialProbe 初始采样探测并为引擎注入长期信誉
func (ds *DockerService) InitialProbe(ctx context.Context) {
	sentinel := ds.config.SentinelImage
	if sentinel == "" {
		ulog.Warnf("%s 未配置采样镜像，跳过初始探测", ds.config.Registry)
		return
	}
	ulog.Infof("启动 %s 镜像源全量采样探测 (%s)...", ds.config.Registry, sentinel)

	// 2. Token 预热
	repo := sentinel
	tag := "latest"
	if parts := strings.Split(sentinel, ":"); len(parts) > 1 {
		repo, tag = parts[0], parts[1]
	}
	if !strings.Contains(repo, "/") {
		repo = "library/" + repo
	}

	scope := "repository:" + repo + ":pull"
	mainRegistry := "https://" + ds.config.Registry
	if ds.config.Registry == "docker.io" {
		mainRegistry = "https://registry-1.docker.io"
	}

	if _, err := ds.manifestProcessor.GetClient().EnsureToken(ctx, mainRegistry, repo, scope); err != nil {
		ulog.Warnf("Token 预热失败: %v", err)
	}

	// 3. 获取清单 (必须获取全部 Blobs 信息)
	manifestInfo, err := ds.manifestProcessor.ProcessImageRequest(ctx, repo, tag)
	if err != nil || len(manifestInfo.Blobs) == 0 {
		ulog.Warnf("%s 探测预处理失败: 无法获取清单 (%v)", ds.config.Registry, err)
		return
	}

	ulog.Debugf("[%s] 准备对 %d 个层进行全量并发采样", ds.config.Registry, len(manifestInfo.Blobs))

	// 4. 并发探测并反馈信誉库
	mirrors := ds.config.MirrorURLs
	type probeResult struct {
		mirror         string
		status         string // "+", "-", "#"
		size           int64
		duration       time.Duration
		err            error
		statusCode     int
		detailedReason string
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
				res.detailedReason = fmt.Sprintf("Conn Error: %v", err)
				atomic.AddInt32(&failCount, 1)
				return
			}

			// 5. 对该镜像的所有层执行并发采样测试
			var totalSize int64
			var rangeSupported = true
			var mirrorFail = false
			var blobWg sync.WaitGroup
			var lastStatus int
			var localReason string
			var mu sync.Mutex

			updateMirrorState := func(code int, reason string, isFail bool, isRange bool) {
				mu.Lock()
				defer mu.Unlock()
				lastStatus = code
				if localReason == "" {
					localReason = reason
				}
				if isFail { mirrorFail = true }
				if !isRange { rangeSupported = false }
			}

			// 限制采样每个层的大小 (4MB，符合新的最小分片值)
			const singleProbeSize = 4 * 1024 * 1024

			for _, b := range manifestInfo.Blobs {
				blobWg.Add(1)
				go func(blob model.BlobInfo) {
					defer blobWg.Done()
					psize := int64(singleProbeSize)
					if psize > blob.Size {
						psize = blob.Size
					}

					reqURL := mirror // 基础 URL，Provider 会拼接完整路径
					req, _ := http.NewRequestWithContext(ctx, "GET", reqURL, nil)
					req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", 0, psize-1))
					
					// 注入与真实下载完全一致的请求头 (包含 Auth, UA 等)
					if err := dp.PrepareRequest(ctx, req, mirror, blob.Digest); err != nil {
						updateMirrorState(0, fmt.Sprintf("Prepare Error: %v", err), true, true)
						return
					}

					resp, err := c.Do(req)
					if err != nil {
						updateMirrorState(0, fmt.Sprintf("Network Error: %v", err), true, true)
						return
					}
					defer resp.Body.Close()

					if resp.StatusCode == http.StatusPartialContent {
						updateMirrorState(206, "", false, true)
						n, _ := io.Copy(io.Discard, resp.Body)
						atomic.AddInt64(&totalSize, n)
						
						if blob.Size == 0 {
							contentRange := resp.Header.Get("Content-Range")
							if parts := strings.Split(contentRange, "/"); len(parts) == 2 {
								var realSize int64
								fmt.Sscanf(parts[1], "%d", &realSize)
								if realSize > 0 { blob.Size = realSize }
							}
						}
					} else if resp.StatusCode == http.StatusOK {
						updateMirrorState(200, "Range Unsupported", false, false)
					} else {
						body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
						errorMsg := string(body)
						if strings.Contains(errorMsg, "Just a moment...") || strings.Contains(errorMsg, "cf-challenge") {
							errorMsg = "Cloudflare challenge"
						} else {
							var regErr struct {
								Errors []struct {
									Code    string      `json:"code"`
									Message string      `json:"message"`
									Detail  interface{} `json:"detail"`
								} `json:"errors"`
							}
							if json.Unmarshal(body, &regErr) == nil && len(regErr.Errors) > 0 {
								errorMsg = regErr.Errors[0].Message
								if detail := fmt.Sprintf("%v", regErr.Errors[0].Detail); detail != "" && detail != "<nil>" {
									errorMsg += " (" + detail + ")"
								}
							}
						}
						updateMirrorState(resp.StatusCode, errorMsg, false, false)
					}
				}(b)
			}
			blobWg.Wait()

			res.duration = time.Since(start)
			res.size = totalSize
			res.statusCode = lastStatus
			res.detailedReason = localReason

			reportReason := scheduler.ReasonNone
			if res.detailedReason != "" {
				reportReason = fmt.Sprintf("%d - %s", res.statusCode, res.detailedReason)
				if res.statusCode == 0 { reportReason = res.detailedReason }
			}

			if mirrorFail {
				atomic.AddInt32(&failCount, 1)
				if ds.engine != nil {
					ds.engine.ReportWithReason(dp, mirror, 0, res.duration, false, reportReason)
				}
				return
			}

			if rangeSupported && totalSize > 0 {
				res.status = "+"
				atomic.AddInt32(&successCount, 1)
				if ds.engine != nil {
					ds.engine.ReportWithReason(dp, mirror, totalSize, res.duration, true, scheduler.ReasonNone)
				}
			} else {
				res.status = "#"
				atomic.AddInt32(&limitedCount, 1)
				if ds.engine != nil {
					ds.engine.ReportWithReason(dp, mirror, 0, res.duration, true, reportReason)
				}
			}
		}(i, m)
	}
	wg.Wait()

	// 格式化树状日志输出
	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("%s 镜像源初始画像采样完成：\n", ds.config.Registry))
	sb.WriteString(fmt.Sprintf("🐳 %s (总数: %d, 可用: %d, 受限: %d, 失败: %d)\n",
		ds.config.Registry, totalCount, successCount, limitedCount, failCount))

	for i, res := range results {
		connector := "├──"
		if i == len(results)-1 {
			connector = "└──"
		}

		statusMarker := fmt.Sprintf("[%s]", res.status)
		durationStr := res.duration.Truncate(time.Millisecond).String()
		
		statusStr := fmt.Sprintf("%d", res.statusCode)
		if res.statusCode == 0 {
			statusStr = "---"
		}

		abnormalInfo := ""
		if res.status != "+" {
			abnormalInfo = res.detailedReason
		}

		sb.WriteString(fmt.Sprintf("%s [%02d] %s %-40s | %3s | %8s | %8s | %s\n",
			connector, i+1, statusMarker, res.mirror,
			statusStr, durationStr, ulog.FormatBytes(res.size), abnormalInfo))
	}
	ulog.Info(sb.String())
}

func (ds *DockerService) Close() error {
	if ds.engine != nil {
		return ds.engine.Close()
	}
	return nil
}
