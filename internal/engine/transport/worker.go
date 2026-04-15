// worker.go 实现了并发下载 Worker，负责执行具体的 HTTP Range 请求。

package transport

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"docker-relay-service/internal/engine/model"
	"docker-relay-service/internal/engine/provider"
)

// DownloadWorker 下载工作者
type DownloadWorker struct {
	id         int
	client     *http.Client
	provider   provider.ResourceProvider
	resourceID string
	destFile   *os.File
}

func NewDownloadWorker(id int, client *http.Client, rp provider.ResourceProvider, resID string, file *os.File) *DownloadWorker {
	return &DownloadWorker{
		id:         id,
		client:     client,
		provider:   rp,
		resourceID: resID,
		destFile:   file,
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
		return nil, fmt.Errorf("unexpected status code: %d", resp.StatusCode)
	}

	// 写入文件指定位置 (WriteAt 实现零偏移拷贝逻辑)
	// 使用带缓冲的写入以提高 IO 效率
	size := r.End - r.Start + 1
	
	// 创建一个局部 SectionWriter 确保并发写入安全
	// 注意：os.File.WriteAt 本身是线程安全的
	n, err := w.copyToDest(resp.Body, r.Start, size)
	if err != nil {
		return nil, fmt.Errorf("write error: %w", err)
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
