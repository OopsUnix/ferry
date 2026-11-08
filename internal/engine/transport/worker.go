// worker.go 实现了并发下载 Worker，负责执行具体的 HTTP Range 请求。

package transport

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/oopsunix/ferry/internal/config"
	"github.com/oopsunix/ferry/internal/engine/model"
	"github.com/oopsunix/ferry/internal/engine/provider"
	"github.com/oopsunix/ferry/internal/engine/scheduler"
)

// DownloadWorker 下载工作者
type DownloadWorker struct {
	id         int
	client     *http.Client
	provider   provider.ResourceProvider
	resourceID string
	destFile   *os.File
	policy     config.TransportPolicy
	// progressCb 分片传输进度回调 (每写入一块即上报字节数, 供实时速率统计)
	progressCb func(int64)
}

func NewDownloadWorker(id int, client *http.Client, rp provider.ResourceProvider, resID string, file *os.File, policy config.TransportPolicy, progressCb func(int64)) *DownloadWorker {
	return &DownloadWorker{
		id:         id,
		client:     client,
		provider:   rp,
		resourceID: resID,
		destFile:   file,
		policy:     policy,
		progressCb: progressCb,
	}
}

// Execute 执行一个分片下载任务
func (w *DownloadWorker) Execute(ctx context.Context, node string, r *model.DownloadRange) (*model.ChunkResult, error) {
	start := time.Now()
	
	reqURL := fmt.Sprintf("%s", node) // 基础 URL，Provider 可能会修改它
	req, err := http.NewRequestWithContext(ctx, "GET", reqURL, nil)
	if err != nil {
		return nil, err
	}

	// 设置 Range 头
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", r.Start, r.End))
	
	// 让 Provider 注入业务逻辑（如 Auth）
	if err := w.provider.PrepareRequest(ctx, req, node, w.resourceID); err != nil {
		return nil, fmt.Errorf("provider prepare error: %w", err)
	}

	resp, err := w.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		if resp.StatusCode == http.StatusBadRequest {
			return nil, fmt.Errorf("HTTP 400: potential range unsupported")
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			return nil, fmt.Errorf("HTTP 429: rate limited")
		}
		return nil, fmt.Errorf("unexpected status code: %d", resp.StatusCode)
	}

	// 1. 严格校验 Content-Length
	expectedSize := r.End - r.Start + 1
	if resp.ContentLength > 0 && resp.ContentLength != expectedSize {
		return nil, fmt.Errorf("%s: content-length mismatch: expected %d, got %d", scheduler.ReasonRangeUnsupported, expectedSize, resp.ContentLength)
	}

	// 2. 写入文件并校验实际下载长度
	n, err := w.copyToDest(resp.Body, r.Start, expectedSize)
	if err != nil {
		return nil, fmt.Errorf("write error: %w", err)
	}

	if n != expectedSize {
		return nil, fmt.Errorf("incomplete download: expected %d, got %d", expectedSize, n)
	}

	return &model.ChunkResult{
		Size:      n,
		Duration:  time.Since(start),
		MirrorURL: node,
	}, nil
}

func (w *DownloadWorker) copyToDest(src io.Reader, offset int64, size int64) (int64, error) {
	// 每次写入最大使用 32KB 缓冲区
	buf := make([]byte, 32*1024)
	var totalWritten int64
	
	for totalWritten < size {
		nr, er := src.Read(buf)
		if nr > 0 {
			// 确保不写入超出范围的数据
			limit := nr
			if totalWritten + int64(nr) > size {
				limit = int(size - totalWritten)
			}
			
			nw, ew := w.destFile.WriteAt(buf[:limit], offset + totalWritten)
			if nw > 0 {
				totalWritten += int64(nw)
				if w.progressCb != nil {
					w.progressCb(int64(nw))
				}
			}
			if ew != nil {
				return totalWritten, ew
			}
			if nr != nw && limit == nr {
				return totalWritten, io.ErrShortWrite
			}
		}
		if er != nil {
			if er == io.EOF {
				break
			}
			return totalWritten, er
		}
	}
	return totalWritten, nil
}
