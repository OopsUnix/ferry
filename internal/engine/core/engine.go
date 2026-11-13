// engine.go 实现了 DownloadEngine 接口，是通用分片下载引擎的主控制逻辑。

package core

import (
	"context"
	"crypto/sha256"
	"fmt"
	"hash"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oopsunix/ferry/internal/config"
	"github.com/oopsunix/ferry/internal/engine/provider"
	"github.com/oopsunix/ferry/internal/engine/scheduler"
	"github.com/oopsunix/ferry/internal/engine/storage"
	"github.com/oopsunix/ferry/internal/engine/transport"
	"github.com/oopsunix/ferry/internal/monitoring"
	ulog "github.com/oopsunix/ferry/internal/utils"
)

// DefaultEngine 默认下载引擎实现
type DefaultEngine struct {
	storageMgr *storage.StorageManager
	reputation *scheduler.ReputationStore
	policy     atomic.Pointer[config.EnginePolicy]
	httpClient *http.Client
	mu         sync.Mutex

	// 同资源并发互斥: 避免两个下载池同时写同一 cachePath 文件与位图
	inflightMu sync.Mutex
	inflight   map[string]*inflightEntry

	// 监控指标 - 中继加速 (仅限从上游下载)
	currentSpeed    atomic.Int64 // 当前瞬时速率 (字节/秒)
	totalBytes      atomic.Int64 // 总下载流量 (字节)
	lastSampleBytes int64        // 上次采样时的总流量

	// 监控指标 - 全局吞吐 (包含缓存命中)
	globalCurrentSpeed    atomic.Int64
	globalTotalBytes      atomic.Int64
	lastSampleGlobalBytes int64

	activeWorkers atomic.Int64 // 正在执行分片传输的连接数 (与吞吐速率同口径, 由传输层在真实收发期间增减)
}

// inflightEntry 记录一个进行中的资源下载, done 在下载结束时关闭
type inflightEntry struct {
	done chan struct{}
}

func NewDownloadEngine(cacheDir string, cacheSizeMB int, cfg config.EngineConfig) (*DefaultEngine, error) {
	sm, err := storage.NewStorageManager(cacheDir, cacheSizeMB)
	if err != nil {
		return nil, err
	}

	// 核心架构升级：将外部配置融合进中心化策略对象
	policy := config.NewEnginePolicy(cfg)

	// 初始化持久化信誉库，注入信誉策略
	rep, _ := scheduler.NewReputationStore(filepath.Join(cacheDir, "reputation.json"), policy.Reputation)

	// 初始化传输层客户端 (使用策略参数)
	httpClient := &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:          policy.Transport.MaxIdleConns,
			MaxIdleConnsPerHost:   policy.Transport.MaxIdleConnsPerHost,
			IdleConnTimeout:       policy.Transport.IdleConnTimeout,
			ResponseHeaderTimeout: 10 * time.Second, // 响应头超时: 慢/挂起源快速失败换节点, 避免活跃连接长期虚挂
			DisableCompression:    true,
			ForceAttemptHTTP2:     true,
		},
		Timeout: policy.Transport.Timeout,
	}

	e := &DefaultEngine{
		storageMgr: sm,
		reputation: rep,
		httpClient: httpClient,
		inflight:   make(map[string]*inflightEntry),
	}
	e.policy.Store(policy)

	// 启动速率采样协程
	go e.speedSamplerLoop()

	return e, nil
}

func (e *DefaultEngine) speedSamplerLoop() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		policy := e.policy.Load()

		// 1. 更新中继加速速率 (EWMA)
		currentTotal := e.totalBytes.Load()
		delta := currentTotal - e.lastSampleBytes
		e.lastSampleBytes = currentTotal

		oldSpeed := e.currentSpeed.Load()
		// 使用策略中的平滑因子
		smooth := policy.Reputation.EWMASmoothFactor
		newSpeed := int64(float64(oldSpeed)*smooth + float64(delta)*(1.0-smooth))
		e.currentSpeed.Store(newSpeed)

		// 2. 更新全局吞吐速率 (EWMA)
		currentGlobal := e.globalTotalBytes.Load()
		deltaGlobal := currentGlobal - e.lastSampleGlobalBytes
		e.lastSampleGlobalBytes = currentGlobal

		oldGlobalSpeed := e.globalCurrentSpeed.Load()
		newGlobalSpeed := int64(float64(oldGlobalSpeed)*smooth + float64(deltaGlobal)*(1.0-smooth))
		e.globalCurrentSpeed.Store(newGlobalSpeed)

		// 3. 触发各节点实时速率采样
		if e.reputation != nil {
			e.reputation.SampleNodes()
		}
	}
}

// countingWriter 用于统计写入的总字节数
type countingWriter struct {
	io.Writer
	count *atomic.Int64
}

func (cw *countingWriter) Write(p []byte) (int, error) {
	n, err := cw.Writer.Write(p)
	cw.count.Add(int64(n))
	return n, err
}

func (e *DefaultEngine) Submit(ctx context.Context, rp provider.ResourceProvider, resourceID string) error {
	return e.DownloadAndStream(ctx, rp, resourceID, io.Discard)
}

// waitInflight 同资源互斥: 若该资源已在下载中, 等待先行者完成后再走正常流程
// (成功则直接命中缓存; 失败则由当前请求重新发起下载)。返回 true 表示可以继续。
func (e *DefaultEngine) waitInflight(ctx context.Context, resourceID string) bool {
	e.inflightMu.Lock()
	inf, exists := e.inflight[resourceID]
	if !exists {
		inf = &inflightEntry{done: make(chan struct{})}
		e.inflight[resourceID] = inf
		e.inflightMu.Unlock()
		return true // 当前请求持有下载权
	}
	e.inflightMu.Unlock()

	ulog.Infof("资源下载进行中, 等待先行者完成: %s", resourceID[:min(12, len(resourceID))])
	select {
	case <-inf.done:
		return true // 先行者已结束 (无论成败), 由调用方按缓存状态决定后续
	case <-ctx.Done():
		return false
	}
}

// releaseInflight 释放资源下载权并唤醒等待者
func (e *DefaultEngine) releaseInflight(resourceID string) {
	e.inflightMu.Lock()
	if inf, ok := e.inflight[resourceID]; ok {
		delete(e.inflight, resourceID)
		close(inf.done)
	}
	e.inflightMu.Unlock()
}

func (e *DefaultEngine) DownloadAndStream(ctx context.Context, rp provider.ResourceProvider, resourceID string, writer io.Writer) error {
	return e.downloadAndStreamByKey(ctx, rp, resourceID, resourceID, writer, 0, -1)
}

// DownloadRangeAndStream 按字节区间（含端点）下载并流式输出
// 仅调度与传输 [start, end] 覆盖的分片；singleflight 以区间区分，不与全量下载互斥
func (e *DefaultEngine) DownloadRangeAndStream(ctx context.Context, rp provider.ResourceProvider, resourceID string, writer io.Writer, start, end int64) error {
	if start < 0 || end < start {
		return fmt.Errorf("invalid byte range: %d-%d", start, end)
	}
	key := fmt.Sprintf("%s#%d-%d", resourceID, start, end)
	return e.downloadAndStreamByKey(ctx, rp, key, resourceID, writer, start, end)
}

// downloadAndStreamByKey 下载公共主体: inflight 合并 → 弹性输出 → 独立上下文执行
func (e *DefaultEngine) downloadAndStreamByKey(ctx context.Context, rp provider.ResourceProvider, inflightKey, resourceID string, writer io.Writer, start, end int64) error {
	// 同一资源并发请求合并为一次上游下载 (避免双写 cachePath 与位图竞争)
	if !e.waitInflight(ctx, inflightKey) {
		return ctx.Err()
	}

	// 使用包装器统计发往客户端的全局流量, 并叠加弹性输出:
	// 客户端断开后自动切换为丢弃模式, 上游下载转入后台继续完成并入缓存
	cw := &resilientWriter{inner: &countingWriter{Writer: writer, count: &e.globalTotalBytes}}

	doneCh := make(chan error, 1)

	// 下载主体使用独立上下文: 不随客户端断开而取消 (断点续传位图持续落盘)
	gCtx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)

	go func() {
		defer cancel()
		defer e.releaseInflight(inflightKey)
		doneCh <- e.runDownload(gCtx, rp, resourceID, cw, start, end)
	}()

	select {
	case err := <-doneCh:
		return err
	case <-ctx.Done():
		// 客户端已断开: 下载在后台继续, singleflight 由后台协程释放
		return ctx.Err()
	}
}

// runDownload 下载主体: 元数据 → 缓存判定 → 分片并发 → 流式合并 → 校验入库
// resilientWriter 弹性输出器: 底层 writer 出错 (如客户端断开) 后自动切换为
// 丢弃模式假装写入成功, 保证上游合并流程不中断、缓存得以完整落盘
type resilientWriter struct {
	mu    sync.Mutex
	inner io.Writer
}

func (rw *resilientWriter) Write(p []byte) (int, error) {
	rw.mu.Lock()
	defer rw.mu.Unlock()
	if rw.inner == nil {
		return len(p), nil // 丢弃模式
	}
	n, err := rw.inner.Write(p)
	if err != nil {
		rw.inner = nil
		ulog.Warnf("客户端输出中断, 下载转入后台继续: %v", err)
		return len(p), nil
	}
	return n, nil
}

func (e *DefaultEngine) runDownload(ctx context.Context, rp provider.ResourceProvider, resourceID string, writer io.Writer, start, end int64) error {

	defer monitoring.IncActiveDownloads()()
	startTime := time.Now()

	// 1. 获取元数据
	meta, err := rp.GetMetadata(ctx, resourceID)
	if err != nil {
		return fmt.Errorf("failed to get metadata: %w", err)
	}

	// 区间语义解析: end=-1 表示到文件尾; isFull 表示覆盖整个 blob (走完整校验/入库语义)
	if end < 0 || end >= meta.Size {
		end = meta.Size - 1
	}
	if start > end {
		return fmt.Errorf("invalid byte range [%d, %d] for size %d", start, end, meta.Size)
	}
	isFull := start == 0 && end == meta.Size-1

	// 2. 检查缓存 (CAS)
	if e.storageMgr.CheckExistence(resourceID, meta.Size) {
		ulog.Infof("命中全局 CAS 缓存: %s", resourceID[:12])
		monitoring.IncCacheHits()
		f, err := os.Open(e.storageMgr.GetCachePath(resourceID))
		if err == nil {
			defer f.Close()
			if isFull {
				_, err = io.Copy(writer, f)
			} else {
				// Range 请求: 从缓存文件精准输出请求区间
				_, err = io.Copy(writer, io.NewSectionReader(f, start, end-start+1))
			}
			return err
		}
	}
	monitoring.IncCacheMisses()
	startUpstreamBytes := e.totalBytes.Load()

	// 3. 准备下载环境
	cachePath := e.storageMgr.GetCachePath(resourceID)
	metaPath := cachePath + ".meta"

	if err := e.storageMgr.Preallocate(cachePath, meta.Size); err != nil {
		return err
	}

	// 动态计算切片大小 (自适应算法)
	// 理想目标是将文件切成 32-64 个分片以平衡并发度与管理开销
	policy := e.policy.Load()
	sliceSize := policy.Scheduling.MinSliceSize
	if meta.Size > policy.Scheduling.MinSliceSize*32 {
		idealSize := meta.Size / 32
		// 按 1MB 向上取整
		mb := int64(1024 * 1024)
		sliceSize = ((idealSize + mb - 1) / mb) * mb
		if sliceSize > policy.Scheduling.MaxSliceSize {
			sliceSize = policy.Scheduling.MaxSliceSize
		}
	}
	numChunks := int((meta.Size + sliceSize - 1) / sliceSize)

	if isFull {
		ulog.Infof("开始下载 Blob 分片 (%s): 大小 %s, 自适应分片 %s, 共 %d 片",
			resourceID[:12], ulog.FormatBytes(meta.Size), ulog.FormatBytes(sliceSize), numChunks)
	} else {
		ulog.Infof("开始下载 Blob 区间分片 (%s): 区间 [%d, %d], 全量大小 %s, 自适应分片 %s",
			resourceID[:12], start, end, ulog.FormatBytes(meta.Size), ulog.FormatBytes(sliceSize))
	}
	ulog.Tracef("🧩 Blob Partitioning Strategy (%s): Total %s, SliceSize: %d KB, Total Slices: %d",
		resourceID[:12], ulog.FormatBytes(meta.Size), sliceSize/1024, numChunks)

	// 位图策略: 全量下载使用可持久化位图 (.meta); 区间下载使用内存位图 —
	// 区间分片不完整, 不可写入全量位图, 否则会污染后续全量续传;
	// .meta 仅作为"文件未完成"的存在性标记, 防止稀疏文件被 CheckExistence 误判为已完成
	var bitmap *storage.Bitmap
	if isFull {
		bitmap, err = storage.NewBitmap(metaPath, numChunks)
		if err != nil {
			return err
		}
	} else {
		bitmap = storage.NewInMemoryBitmap(numChunks)
		if _, statErr := os.Stat(metaPath); os.IsNotExist(statErr) {
			if _, err := storage.NewBitmap(metaPath, numChunks); err != nil {
				return err
			}
		}
	}

	// 4. 初始化调度与负载均衡
	nodes, err := rp.GetNodes(ctx, resourceID)
	if err != nil || len(nodes) == 0 {
		return fmt.Errorf("no available download nodes")
	}

	balancer := scheduler.NewWeightBalancer(rp.GetModule(), nodes, e.reputation)
	sch := scheduler.NewAdaptiveScheduler(meta.Size, policy.Scheduling)
	if isFull {
		// 断点续传初始化: 跳过位图中已完成的前缀分片
		firstUnfinished := 0
		for i := 0; i < numChunks; i++ {
			if !bitmap.IsCompleted(i) {
				firstUnfinished = i
				break
			}
		}
		sch.SkipAlreadyCompleted(int64(firstUnfinished) * sliceSize)
	} else {
		// 区间模式: 调度上界收敛为 end+1, 并跳过区间内已完成的前缀分片 (区间断点续传)
		sch = scheduler.NewAdaptiveScheduler(end+1, policy.Scheduling)
		idx := start / sliceSize
		for ; idx*sliceSize <= end; idx++ {
			if !bitmap.IsCompleted(int(idx)) {
				break
			}
		}
		skip := int64(idx) * sliceSize
		if skip > end+1 {
			skip = end + 1
		}
		if skip > start {
			sch.SkipAlreadyCompleted(skip)
		}
	}

	// 5. 创建流式合并器
	f, err := os.OpenFile(cachePath, os.O_RDWR, 0644)
	if err != nil {
		return err
	}
	defer f.Close()

	// 区间下载禁用哈希器: sha256 覆盖整个 blob, 切片无法校验 (与代理回源同信任级)
	var hasher hash.Hash
	if isFull {
		hasher = sha256.New()
	}
	merger := storage.NewSlidingWindowMergerAt(f, bitmap, end+1, sliceSize, start, hasher)
	defer merger.Close()

	// 6. 启动 Worker 池
	pool := transport.NewWorkerPool(
		policy.Transport.MaxConcurrency,
		policy.Transport,
		e.httpClient,
		balancer,
		sch,
		rp,
		resourceID,
		f,
		func(offset int, size int64) {
			// 字节统计已由 onProgress 流式入账, 此处仅负责位图标记与合并通知
			startIdx := offset / int(sliceSize)
			endIdx := (offset + int(size) - 1) / int(sliceSize)
			for i := startIdx; i <= endIdx; i++ {
				bitmap.MarkCompleted(i)
			}
			merger.NotifyChunkDone()
		},
			func(delta int32) {
				e.activeWorkers.Add(int64(delta))
			},
			// 实时字节进度: 分片传输中流式上报, 保证上游速率统计与真实数据流动同步
			// (原实现仅在分片完成时整片入账, 传输等待期间速率会虚假归零)
			func(delta int64) {
				e.totalBytes.Add(delta)
			},
		)
	pool.SetSliceSize(sliceSize)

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
		monitoring.ObserveDownload(false, time.Since(startTime), 0)
		return fmt.Errorf("download error: %w", downloadErr)
	}
	if streamErr != nil {
		monitoring.ObserveDownload(false, time.Since(startTime), 0)
		return fmt.Errorf("streaming error: %w", streamErr)
	}

	if !isFull {
		// 部分区间: 不做整包校验, 保留 .meta 位图 (区间分片进度留给后续全量续传), 不入 CAS 完成态
		monitoring.ObserveDownload(true, time.Since(startTime), end-start+1)
		monitoring.AddDownloadBytes(e.totalBytes.Load() - startUpstreamBytes)
		ulog.Infof("区间下载完成 (%s): [%d, %d], 位图进度 %d/%d 分片",
			resourceID[:12], start, end, bitmap.TotalCompleted(), numChunks)
		return nil
	}

	actualHash := merger.GetHash()
	if meta.Checksum != "" && actualHash != meta.Checksum {
		monitoring.ObserveDownload(false, time.Since(startTime), 0)
		return fmt.Errorf("checksum mismatch: expected %s, got %s", meta.Checksum, actualHash)
	}

	monitoring.ObserveDownload(true, time.Since(startTime), meta.Size)
	monitoring.AddDownloadBytes(e.totalBytes.Load() - startUpstreamBytes)

	os.Remove(metaPath)
	e.storageMgr.RegisterEntry(resourceID, meta.Size)

	return rp.OnCompleted(ctx, resourceID, cachePath)
}

func (e *DefaultEngine) GetStats() map[string]interface{} {
	stats := make(map[string]interface{})

	// 1. 全局统计
	stats["total"] = map[string]interface{}{
		"active_workers":       e.activeWorkers.Load(),
		"current_speed":        e.currentSpeed.Load(),
		"total_bytes":          e.totalBytes.Load(),
		"global_current_speed": e.globalCurrentSpeed.Load(),
		"global_total_bytes":   e.globalTotalBytes.Load(),
		"timestamp":            time.Now().Format(time.RFC3339),
	}

	// 2. 模块化统计
	if e.reputation != nil {
		stats["modules"] = e.reputation.GetDetailedStats()
	}

	return stats
}

func (e *DefaultEngine) GetReputationStore() *scheduler.ReputationStore {
	return e.reputation
}

// Report 允许外部模块（如探测任务）向引擎反馈节点表现，自动注入模块标签
func (e *DefaultEngine) Report(rp provider.ResourceProvider, url string, bytes int64, duration time.Duration, success bool) {
	e.ReportWithReason(rp, url, bytes, duration, success, scheduler.ReasonNone)
}

func (e *DefaultEngine) ReportWithReason(rp provider.ResourceProvider, url string, bytes int64, duration time.Duration, success bool, reason string) {
	if e.reputation != nil && rp != nil {
		e.reputation.ReportWithReason(rp.GetModule(), url, bytes, duration, success, reason)
	}
}

func (e *DefaultEngine) Close() error {
	if e.reputation != nil {
		return e.reputation.Close()
	}
	return nil
}

// UpdatePolicy 热更新引擎策略：对新提交的下载任务生效，不影响进行中的任务
// (每个下载任务在启动时对策略取值快照)。配置热重载时由调度器调用。
func (e *DefaultEngine) UpdatePolicy(p *config.EnginePolicy) {
	if p == nil {
		return
	}
	e.policy.Store(p)
	ulog.Infof("引擎策略已热更新: 并发 %d, 重试 %d 次, 超时 %v",
		p.Transport.MaxConcurrency, p.Transport.MaxRetries, p.Transport.Timeout)
}
