// layer_downloader.go 实现了镜像层文件的分片并发下载逻辑，并包含了镜源负载均衡和重试机制。

package service

import (
	"context"
	ulog "docker-relay-service/internal/utils"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"docker-relay-service/internal/config"
	"docker-relay-service/internal/registry/model"
)

const (
	DefaultChunkSize = 4 * 1024 * 1024
	MaxRetries       = 3
	RetryDelay       = time.Second
)

type BlobChunk struct {
	ChunkID     int    `json:"chunkId"`
	Start       int64  `json:"start"`
	End         int64  `json:"end"`
	Size        int64  `json:"size"`
	MirrorURL   string `json:"mirrorUrl"`
	RangeHeader string `json:"rangeHeader"`
}

type ChunkDownloadTask struct {
	BlobDigest  string `json:"blobDigest"`
	BlobIndex   int    `json:"blobIndex"`
	TaskID      string `json:"taskId"`
	ChunkID     int    `json:"chunkId"`
	Start       int64  `json:"start"`
	End         int64  `json:"end"`
	MirrorURL   string `json:"mirrorUrl"`
	Repository  string `json:"repository"`
	RangeHeader string `json:"rangeHeader"`
	Retry       int    `json:"retry"`
	WorkerID    int    `json:"workerId"`
}

type ChunkResult struct {
	ChunkID   int           `json:"chunkId"`
	Data      []byte        `json:"data"`
	Error     error         `json:"error"`
	Duration  time.Duration `json:"duration"`
	MirrorURL string        `json:"mirrorUrl"`
	Size      int64         `json:"size"`
}

type BlobChunkStrategy struct {
	BlobDigest string      `json:"blobDigest"`
	BlobSize   int64       `json:"blobSize"`
	ChunkSize  int64       `json:"chunkSize"`
	ChunkCount int         `json:"chunkCount"`
	Chunks     []BlobChunk `json:"chunks"`
}

type MirrorBalancer struct {
	mirrors     []string
	performance map[string]*MirrorPerformance
	mu          sync.RWMutex
}

type MirrorPerformance struct {
	URL                 string        `json:"url"`
	TotalRequests       int64         `json:"totalRequests"`
	SuccessCount        int64         `json:"successCount"`
	FailureCount        int64         `json:"failureCount"`
	ConsecutiveFailures int           `json:"consecutiveFailures"`
	DisabledUntil       time.Time     `json:"disabledUntil"`
	AvgDuration         time.Duration `json:"avgDuration"`
	AvgBandwidth        float64       `json:"avgBandwidth"` // 平均带宽 (Bytes/s)
	LastUsed            time.Time     `json:"lastUsed"`
	Weight              float64       `json:"weight"`
	SupportRange        bool          `json:"supportRange"` // 是否支持 Range 请求
}

type BlobChunkDownloader struct {
	mirrors        []string
	connectionPool *MirrorConnectionPool
	balancer       *MirrorBalancer
	maxConcurrency int
	chunkSize      int64
}

func NewMirrorBalancer(mirrors []string) *MirrorBalancer {
	performance := make(map[string]*MirrorPerformance)
	for _, mirror := range mirrors {
		performance[mirror] = &MirrorPerformance{
			URL:          mirror,
			Weight:       1.0,
			SupportRange: true, // 初始假设支持
		}
	}
	return &MirrorBalancer{mirrors: mirrors, performance: performance}
}

func (mb *MirrorBalancer) UpdateMirrorStats(mirrorURL string, duration time.Duration, size int64, success bool) {
	mb.mu.Lock()
	defer mb.mu.Unlock()
	perf, exists := mb.performance[mirrorURL]
	if !exists {
		return
	}
	perf.TotalRequests++
	perf.LastUsed = time.Now()
	if success {
		perf.SuccessCount++
		perf.ConsecutiveFailures = 0
		perf.DisabledUntil = time.Time{}
		
		// 计算本次带宽 (Bytes/s)
		currentBandwidth := float64(size) / duration.Seconds()
		if duration.Seconds() < 0.001 { // 极小耗时保护
			currentBandwidth = float64(size) * 1000
		}

		if perf.AvgDuration == 0 {
			perf.AvgDuration = duration
			perf.AvgBandwidth = currentBandwidth
		} else {
			// EMA：平滑加权移动平均
			perf.AvgDuration = time.Duration(float64(perf.AvgDuration)*0.6 + float64(duration)*0.4)
			perf.AvgBandwidth = perf.AvgBandwidth*0.6 + currentBandwidth*0.4
		}
	} else {
		perf.FailureCount++
		perf.ConsecutiveFailures++
		// 激进熔断：连续 2 次失败即熔断
		if perf.ConsecutiveFailures >= 2 {
			perf.DisabledUntil = time.Now().Add(30 * time.Minute)
			ulog.Warnf("Mirror Circuit Breaker: %s 连续失败 %d 次，进入观察期 (30m)", mirrorURL, perf.ConsecutiveFailures)
		}
	}
	
	// 权重计算逻辑升级：
	// 1. 成功率因子
	successRate := float64(perf.SuccessCount+1) / float64(perf.TotalRequests+1)
	
	// 2. 带宽敏感权重 (Speed Factor)
	// 将带宽归一化：以 1MB/s 为基准权重 1.0
	// 使用带宽的 1.5 次方，让快源的优势更加突出
	speedFactor := perf.AvgBandwidth / (1024 * 1024)
	if speedFactor < 0.1 { speedFactor = 0.1 } // 最小带宽保底
	speedFactor = speedFactor * speedFactor // 采用平方，进一步放大极速源优势
	
	// 3. 一票否决
	rangeFactor := 1.0
	if !perf.SupportRange {
		rangeFactor = 0.01
	}
	
	perf.Weight = successRate * speedFactor * rangeFactor
}

func (mb *MirrorBalancer) SetRangeSupport(mirrorURL string, supported bool) {
	mb.mu.Lock()
	defer mb.mu.Unlock()
	if perf, exists := mb.performance[mirrorURL]; exists {
		perf.SupportRange = supported
	}
}

// DisableMirror 将镜源禁用一段时间
func (mb *MirrorBalancer) DisableMirror(mirrorURL string, duration time.Duration) {
	mb.mu.Lock()
	defer mb.mu.Unlock()
	if perf, exists := mb.performance[mirrorURL]; exists {
		perf.DisabledUntil = time.Now().Add(duration)
		perf.ConsecutiveFailures = 3 // 强制触发熔断计数
		ulog.Warnf("Mirror Disabled: %s 将被屏蔽 %v", mirrorURL, duration)
	}
}

func (mb *MirrorBalancer) SelectBestMirror() string {
	mb.mu.RLock()
	defer mb.mu.RUnlock()
	
	if len(mb.mirrors) == 0 {
		return ""
	}

	now := time.Now()
	var fastTier, normalTier, observationTier []string

	for _, m := range mb.mirrors {
		perf := mb.performance[m]
		
		// 过滤熔断中的源
		if !perf.DisabledUntil.IsZero() && now.Before(perf.DisabledUntil) {
			continue
		}

		// 分级逻辑
		// 1. 第一梯队：耗时 < 500ms 且成功率高 (或者尚未探测完成但初始探测成功)
		// 2. 第二梯队：耗时 < 2000ms
		// 3. 观察区：其余
		
		avgDuration := perf.AvgDuration
		if avgDuration == 0 {
			normalTier = append(normalTier, m)
			continue
		}

		if avgDuration < 500*time.Millisecond && perf.ConsecutiveFailures == 0 {
			fastTier = append(fastTier, m)
		} else if avgDuration < 2000*time.Millisecond {
			normalTier = append(normalTier, m)
		} else {
			observationTier = append(observationTier, m)
		}
	}

	// 优先从第一梯队中按权重选择
	if len(fastTier) > 0 {
		return mb.selectByWeight(fastTier)
	}
	// 其次从第二梯队
	if len(normalTier) > 0 {
		return mb.selectByWeight(normalTier)
	}
	// 最后观察区
	if len(observationTier) > 0 {
		return mb.selectByWeight(observationTier)
	}

	// 兜底：如果都不可用，强制返回第一个（可能触发重试切换）
	return mb.mirrors[0]
}

// selectByWeight 在给定的候选集中根据权重进行排序选择 (Top-1)
func (mb *MirrorBalancer) selectByWeight(candidates []string) string {
	if len(candidates) == 0 {
		return ""
	}
	if len(candidates) == 1 {
		return candidates[0]
	}

	sort.Slice(candidates, func(i, j int) bool {
		return mb.performance[candidates[i]].Weight > mb.performance[candidates[j]].Weight
	})

	return candidates[0]
}

func NewBlobChunkDownloaderWithPool(mirrors []string, pool *MirrorConnectionPool) *BlobChunkDownloader {
	chunkSize := int64(DefaultChunkSize)
	if config.IsInitialized() {
		chunkSize = config.GetChunkSizeInBytes()
	}
	return &BlobChunkDownloader{
		mirrors:        mirrors,
		connectionPool: pool,
		balancer:       NewMirrorBalancer(mirrors),
		maxConcurrency: len(mirrors) * 4,
		chunkSize:      chunkSize,
	}
}

func (bcd *BlobChunkDownloader) CalculateBlobChunks(digest string, blobSize int64) BlobChunkStrategy {
	chunkSize := bcd.chunkSize
	// 如果 Blob 过小，则不进行分片，直接作为一个整体
	if blobSize < 8*1024*1024 {
		chunkSize = blobSize
	}
	chunkCount := int((blobSize + chunkSize - 1) / chunkSize)

	// 输出单行决策日志 (Stage 2: Decision)
	mode := "CHUNKED"
	if chunkCount <= 1 {
		mode = "DIRECT "
	}
	ulog.Debugf("Layer: %s... 分片决策：BlobSize: %10s | Mode: %s | ChunkCount: %d | ChunkSize: %s",
		digest[:12], ulog.FormatBytes(blobSize), mode, chunkCount, ulog.FormatBytes(chunkSize))

	chunks := make([]BlobChunk, chunkCount)
	for i := 0; i < chunkCount; i++ {
		start := int64(i) * chunkSize
		end := start + chunkSize - 1
		if end >= blobSize {
			end = blobSize - 1
		}
		chunks[i] = BlobChunk{
			ChunkID: i, Start: start, End: end, Size: end - start + 1,
			MirrorURL:   bcd.mirrors[i%len(bcd.mirrors)],
			RangeHeader: fmt.Sprintf("bytes=%d-%d", start, end),
		}
	}
	return BlobChunkStrategy{BlobDigest: "", BlobSize: blobSize, ChunkSize: chunkSize, ChunkCount: chunkCount, Chunks: chunks}
}

func (bcd *BlobChunkDownloader) DownloadBlobChunks(ctx context.Context, repo string, blobInfo model.BlobInfo, chunks []BlobChunk) ([]ChunkResult, error) {
	taskCh := make(chan ChunkDownloadTask, len(chunks))
	resultCh := make(chan ChunkResult, len(chunks))
	var wg sync.WaitGroup
	workerCount := min(bcd.maxConcurrency, len(chunks))
	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for task := range taskCh {
				task.WorkerID = id
				resultCh <- bcd.downloadChunkWithRetry(ctx, task)
			}
		}(i + 1)
	}
	go func() {
		var b strings.Builder
		b.WriteString(fmt.Sprintf("Layer (%s...) 任务指派：\n", blobInfo.Digest[:12]))
		b.WriteString(fmt.Sprintf("Layer: %s (%d Chunks)", blobInfo.Digest, len(chunks)))
		for i, c := range chunks {
			prefix := "├──"
			if i == len(chunks)-1 {
				prefix = "└──"
			}
			b.WriteString(fmt.Sprintf("\n%s [%02d] %-25s -> %s", prefix, c.ChunkID, c.RangeHeader, c.MirrorURL))
			taskCh <- ChunkDownloadTask{
				BlobDigest:  blobInfo.Digest,
				BlobIndex:   blobInfo.Index,
				ChunkID:     c.ChunkID,
				Start:       c.Start,
				End:         c.End,
				MirrorURL:   c.MirrorURL,
				Repository:  repo,
				RangeHeader: c.RangeHeader,
			}
		}
		ulog.Debug(b.String())
		close(taskCh)
	}()
	go func() { wg.Wait(); close(resultCh) }()
	results := make([]ChunkResult, len(chunks))
	var errCount int
	for r := range resultCh {
		results[r.ChunkID] = r
		if r.Error != nil {
			errCount++
		}
	}
	if errCount > 0 {
		return results, fmt.Errorf("%d chunks failed", errCount)
	}
	return results, nil
}

func (bcd *BlobChunkDownloader) downloadChunkWithRetry(ctx context.Context, task ChunkDownloadTask) ChunkResult {
	var lastErr error
	for i := 0; i <= MaxRetries; i++ {
		if i > 0 {
			oldMirror := task.MirrorURL
			task.MirrorURL = bcd.balancer.SelectBestMirror()
			ulog.Debugf("Retrying Chunk [%02d] (Attempt %d/%d): Immediate Switching from %s to %s", task.ChunkID, i, MaxRetries, oldMirror, task.MirrorURL)
			// 取消 time.Sleep，实现零等待重试
		}
		res := bcd.downloadChunk(ctx, task)
		if res.Error == nil {
			bcd.balancer.UpdateMirrorStats(res.MirrorURL, res.Duration, res.Size, true)
			return res
		}
		lastErr = res.Error
		ulog.Debugf("Chunk [%02d] failed on %s: %v", task.ChunkID, task.MirrorURL, res.Error)
		bcd.balancer.UpdateMirrorStats(task.MirrorURL, res.Duration, 0, false)
	}
	return ChunkResult{ChunkID: task.ChunkID, Error: lastErr, MirrorURL: task.MirrorURL}
}

func (bcd *BlobChunkDownloader) downloadChunk(ctx context.Context, task ChunkDownloadTask) ChunkResult {
	start := time.Now()
	ulog.Debugf("GET Chunk [%02d] | Range: %s | Mirror: %s", task.ChunkID, task.RangeHeader, task.MirrorURL)
	c, err := bcd.connectionPool.GetClient(task.MirrorURL)
	if err != nil {
		return ChunkResult{ChunkID: task.ChunkID, Error: err, Duration: time.Since(start), MirrorURL: task.MirrorURL}
	}
	defer bcd.connectionPool.ReturnClient(task.MirrorURL, c)

	resp, err := c.GetBlobRange(ctx, task.MirrorURL, task.Repository, task.BlobDigest, task.Start, task.End)
	if err != nil {
		return ChunkResult{ChunkID: task.ChunkID, Error: err, Duration: time.Since(start), MirrorURL: task.MirrorURL}
	}
	defer resp.Body.Close()

	// 校验 1: 必须返回 206 Partial Content
	if resp.StatusCode != http.StatusPartialContent {
		return ChunkResult{
			ChunkID:   task.ChunkID,
			Error:     fmt.Errorf("无效的状态码: %d (期待 206)", resp.StatusCode),
			Duration:  time.Since(start),
			MirrorURL: task.MirrorURL,
		}
	}

	// 校验 2: 验证响应头中的 Content-Length（如果存在）
	contentLength := resp.ContentLength
	expectedLen := task.End - task.Start + 1
	if contentLength > 0 && contentLength != expectedLen {
		return ChunkResult{
			ChunkID:   task.ChunkID,
			Error:     fmt.Errorf("Content-Length 不匹配: 得到 %d, 期待 %d", contentLength, expectedLen),
			Duration:  time.Since(start),
			MirrorURL: task.MirrorURL,
		}
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return ChunkResult{ChunkID: task.ChunkID, Error: err, Duration: time.Since(start), MirrorURL: task.MirrorURL}
	}

	// 校验 3: 校验读取到的实际长度
	if int64(len(data)) != expectedLen {
		return ChunkResult{
			ChunkID:   task.ChunkID,
			Error:     fmt.Errorf("分片读取长度不匹配: 得到 %d, 期待 %d", len(data), expectedLen),
			Duration:  time.Since(start),
			MirrorURL: task.MirrorURL,
		}
	}

	duration := time.Since(start)
	ulog.Debugf("COMPLETED Chunk [%02d] | Size: %s | Duration: %v | Mirror: %s", 
		task.ChunkID, ulog.FormatBytes(int64(len(data))), duration.Truncate(time.Millisecond), task.MirrorURL)

	return ChunkResult{ChunkID: task.ChunkID, Data: data, Duration: duration, MirrorURL: task.MirrorURL, Size: int64(len(data))}
}

func (bcd *BlobChunkDownloader) DownloadBlobChunksStreaming(ctx context.Context, repo string, blobInfo model.BlobInfo, chunks []BlobChunk, chunkCh chan<- ChunkResult) error {
	taskCh := make(chan ChunkDownloadTask, len(chunks)*2) // 容纳对冲任务
	var wg sync.WaitGroup

	// 记录已完成的分片，用于对冲过滤
	var mu sync.Mutex
	completed := make(map[int]bool)
	pendingCount := len(chunks)

	for i := 0; i < bcd.maxConcurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range taskCh {
				res := bcd.downloadChunkWithRetry(ctx, t)
				
				mu.Lock()
				if !completed[res.ChunkID] {
					completed[res.ChunkID] = true
					pendingCount--
					mu.Unlock()
					chunkCh <- res
				} else {
					mu.Unlock()
					// 如果该分片已由其他 worker 完成，则丢弃本次结果
				}
			}
		}()
	}

	// 初始分片任务指派
	for _, c := range chunks {
		taskCh <- ChunkDownloadTask{BlobDigest: blobInfo.Digest, BlobIndex: blobInfo.Index, ChunkID: c.ChunkID, Start: c.Start, End: c.End, MirrorURL: c.MirrorURL, Repository: repo, RangeHeader: c.RangeHeader}
	}

	// 并发对冲 (Hedging) 监控
	// 如果在 3 秒后还有未完成的分片，为每个未完成分片额外指派一个最优源
	go func() {
		time.Sleep(3 * time.Second)
		mu.Lock()
		if pendingCount > 0 {
			for i, c := range chunks {
				if !completed[i] {
					fastest := bcd.balancer.SelectBestMirror()
					ulog.Infof("🚀 Hedging: Chunk [%02d] 进度缓慢，指派加速源 %s 进行对冲", i, fastest)
					taskCh <- ChunkDownloadTask{
						BlobDigest: blobInfo.Digest, BlobIndex: blobInfo.Index, ChunkID: c.ChunkID, 
						Start: c.Start, End: c.End, MirrorURL: fastest, 
						Repository: repo, RangeHeader: c.RangeHeader,
					}
				}
			}
		}
		mu.Unlock()

		// 持续监控直到全部完成
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for range ticker.C {
			mu.Lock()
			done := pendingCount == 0
			mu.Unlock()
			if done {
				close(taskCh)
				return
			}
		}
	}()

	wg.Wait()
	return nil
}

func (bcd *BlobChunkDownloader) UpdateMirrorStats(m string, d time.Duration, size int64, s bool) {
	bcd.balancer.UpdateMirrorStats(m, d, size, s)
}
func (bcd *BlobChunkDownloader) GetBalancerStats() map[string]*MirrorPerformance {
	bcd.balancer.mu.RLock()
	defer bcd.balancer.mu.RUnlock()
	res := make(map[string]*MirrorPerformance)
	for k, v := range bcd.balancer.performance {
		res[k] = v
	}
	return res
}
func (bcd *BlobChunkDownloader) Close() error { return bcd.connectionPool.Close() }
func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
