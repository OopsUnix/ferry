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
	LastUsed            time.Time     `json:"lastUsed"`
	Weight              float64       `json:"weight"`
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
			URL:    mirror,
			Weight: 1.0,
		}
	}
	return &MirrorBalancer{mirrors: mirrors, performance: performance}
}

func (mb *MirrorBalancer) UpdateMirrorStats(mirrorURL string, duration time.Duration, success bool) {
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
	} else {
		perf.FailureCount++
		perf.ConsecutiveFailures++
		if perf.ConsecutiveFailures >= 5 {
			perf.DisabledUntil = time.Now().Add(24 * time.Hour)
			ulog.Warnf("Mirror Circuit Breaker: %s 连续失败 %d 次，熔断 24 小时", mirrorURL, perf.ConsecutiveFailures)
		}
	}
	if perf.AvgDuration == 0 {
		perf.AvgDuration = duration
	} else {
		perf.AvgDuration = time.Duration(float64(perf.AvgDuration)*0.8 + float64(duration)*0.2)
	}
	successRate := float64(perf.SuccessCount) / float64(perf.TotalRequests)
	speedFactor := 1.0 / (float64(perf.AvgDuration.Milliseconds()) + 1)
	perf.Weight = successRate * speedFactor * 1000
}

func (mb *MirrorBalancer) SelectBestMirror() string {
	mb.mu.RLock()
	defer mb.mu.RUnlock()
	if len(mb.mirrors) == 0 {
		return ""
	}
	now := time.Now()
	var weights []struct {
		url    string
		weight float64
	}
	for _, m := range mb.mirrors {
		perf := mb.performance[m]
		if perf.DisabledUntil.IsZero() || now.After(perf.DisabledUntil) {
			weights = append(weights, struct {
				url    string
				weight float64
			}{m, perf.Weight})
		}
	}
	if len(weights) == 0 {
		return mb.mirrors[0]
	}
	sort.Slice(weights, func(i, j int) bool { return weights[i].weight > weights[j].weight })
	return weights[0].url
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
			ulog.Debugf("Retrying Chunk [%02d] (Attempt %d/%d): Switching from %s to %s", task.ChunkID, i, MaxRetries, oldMirror, task.MirrorURL)
			time.Sleep(time.Duration(i) * time.Second)
		}
		res := bcd.downloadChunk(ctx, task)
		if res.Error == nil {
			bcd.balancer.UpdateMirrorStats(res.MirrorURL, res.Duration, true)
			return res
		}
		lastErr = res.Error
		ulog.Debugf("Chunk [%02d] failed on %s: %v", task.ChunkID, task.MirrorURL, res.Error)
		bcd.balancer.UpdateMirrorStats(task.MirrorURL, res.Duration, false)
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
	taskCh := make(chan ChunkDownloadTask, len(chunks))
	var wg sync.WaitGroup

	var b strings.Builder
	b.WriteString(fmt.Sprintf("Layer (%s...) 任务指派：\n", blobInfo.Digest[:12]))
	b.WriteString(fmt.Sprintf("Layer: %s (%d Chunks)", blobInfo.Digest, len(chunks)))
	for i, c := range chunks {
		prefix := "├──"
		if i == len(chunks)-1 {
			prefix = "└──"
		}
		b.WriteString(fmt.Sprintf("\n%s [%02d] %-25s -> %s", prefix, c.ChunkID, c.RangeHeader, c.MirrorURL))
	}
	ulog.Debug(b.String())

	for i := 0; i < bcd.maxConcurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range taskCh {
				chunkCh <- bcd.downloadChunkWithRetry(ctx, t)
			}
		}()
	}
	for _, c := range chunks {
		taskCh <- ChunkDownloadTask{BlobDigest: blobInfo.Digest, BlobIndex: blobInfo.Index, ChunkID: c.ChunkID, Start: c.Start, End: c.End, MirrorURL: c.MirrorURL, Repository: repo, RangeHeader: c.RangeHeader}
	}
	close(taskCh)
	wg.Wait()
	return nil
}

func (bcd *BlobChunkDownloader) UpdateMirrorStats(m string, d time.Duration, s bool) {
	bcd.balancer.UpdateMirrorStats(m, d, s)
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
