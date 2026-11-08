// manifest_processor.go 负责处理镜像 Manifest 的解析、多镜源获取以及本地缓存状态检查。

package client

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/oopsunix/ferry/internal/registry/auth"
	"github.com/oopsunix/ferry/internal/registry/model"
	ulog "github.com/oopsunix/ferry/internal/utils"
)

// ManifestProcessor Manifest处理器
type ManifestProcessor struct {
	client   *Client  // Registry客户端
	cacheDir string   // 缓存目录 /cache
	mirrors  []string // 镜源列表
	mu       sync.RWMutex
}

// NewManifestProcessor 创建新的Manifest处理器
func NewManifestProcessor(cacheDir string, mirrors []string, am *auth.AuthManager) *ManifestProcessor {
	return &ManifestProcessor{
		client:   NewWithAuth(am),
		cacheDir: cacheDir,
		mirrors:  mirrors,
	}
}

// ProcessImageRequest 处理镜像请求，解析清单（支持多架构自动下钻）
func (mp *ManifestProcessor) ProcessImageRequest(
	ctx context.Context,
	repo, tag string,
) (*model.ImageManifestInfo, error) {
	var body []byte
	var contentType string
	var errDetails []string

	for _, mirror := range mp.mirrors {
		resp, ctype, getErr := mp.client.GetManifest(ctx, mirror, repo, tag, "")
		if getErr != nil {
			errDetails = append(errDetails, fmt.Sprintf("%s: %v", mirror, getErr))
			continue
		}

		var readErr error
		body, readErr = io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			errDetails = append(errDetails, fmt.Sprintf("%s: read body failed: %v", mirror, readErr))
			continue
		}
		contentType = ctype
		break
	}

	if body == nil {
		if len(errDetails) > 0 {
			return nil, fmt.Errorf("所有镜像源均无法获取清单: %s", strings.Join(errDetails, "; "))
		}
		return nil, fmt.Errorf("无法获取清单: 未找到可用镜像源")
	}

	// 处理索引 (Index)
	if strings.Contains(contentType, "index") || strings.Contains(contentType, "list") {
		return mp.handleManifestIndex(ctx, body, repo, tag)
	}

	// 处理单清单 (Manifest)
	return mp.handleSingleManifest(ctx, body, repo, tag)
}

// GetManifestContent 从镜像源拉取清单原始内容（镜像源优先，供响应直出）
// 返回清单字节、Content-Type 与 Digest（优先取响应头，缺失时按 body 计算 sha256）
// 不做索引下钻：首个返回 200 的镜像源即命中
func (mp *ManifestProcessor) GetManifestContent(
	ctx context.Context,
	repo, reference, accept string,
) ([]byte, string, string, error) {
	var errDetails []string

	for _, mirror := range mp.mirrors {
		resp, ctype, getErr := mp.client.GetManifest(ctx, mirror, repo, reference, accept)
		if getErr != nil {
			errDetails = append(errDetails, fmt.Sprintf("%s: %v", mirror, getErr))
			continue
		}

		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			errDetails = append(errDetails, fmt.Sprintf("%s: read body failed: %v", mirror, readErr))
			continue
		}

		digest := resp.Header.Get("Docker-Content-Digest")
		if digest == "" {
			sum := sha256.Sum256(body)
			digest = "sha256:" + hex.EncodeToString(sum[:])
		}
		return body, ctype, digest, nil
	}

	if len(errDetails) > 0 {
		return nil, "", "", fmt.Errorf("所有镜像源均无法获取清单: %s", strings.Join(errDetails, "; "))
	}
	return nil, "", "", fmt.Errorf("无法获取清单: 未找到可用镜像源")
}

// handleManifestIndex 处理多架构索引展示
func (mp *ManifestProcessor) handleManifestIndex(ctx context.Context, body []byte, repo, tag string) (*model.ImageManifestInfo, error) {
	index, err := model.DecodeIndex(body)
	if err != nil {
		return nil, err
	}

	var b strings.Builder
	b.WriteString("镜像索引：\n")
	b.WriteString(fmt.Sprintf("🏷️ %s:%s (%d Index)\n", repo, tag, len(index.Manifests)))

	for i, d := range index.Manifests {
		prefix := "├──"
		if i == len(index.Manifests)-1 {
			prefix = "└──"
		}
		osStr, arch := "unknown", "unknown"
		if d.Platform != nil {
			osStr = d.Platform.OS
			arch = d.Platform.Architecture
		}
		// 格式：[ID] OS(10位) ARCH(10位) DIGEST
		b.WriteString(fmt.Sprintf("%s [%02d] %-10s %-10s %s\n", prefix, i+1, osStr, arch, d.Digest))
	}

	ulog.Debug(b.String())

	// 如果清单列表不为空，自动下钻到第一个清单以获取层信息（主要用于探测和直接拉取）
	if len(index.Manifests) > 0 {
		target := index.Manifests[0]
		info, err := mp.ProcessImageRequest(ctx, repo, target.Digest)
		if err == nil && info != nil && target.Platform != nil {
			info.Platform = target.Platform.OS
			info.Architecture = target.Platform.Architecture
		}
		return info, err
	}

	return &model.ImageManifestInfo{Repository: repo, Tag: tag}, nil
}

// handleSingleManifest 处理单架构层清单展示
func (mp *ManifestProcessor) handleSingleManifest(ctx context.Context, body []byte, repo, tag string) (*model.ImageManifestInfo, error) {
	manifest, err := model.DecodeManifest(body)
	if err != nil {
		return nil, err
	}

	blobs := make([]model.BlobInfo, len(manifest.Layers))

	// 并发补全缺失的大小信息 (Schema 1 镜像通常没有 size)
	var wg sync.WaitGroup
	missingCount := 0
	for i := range manifest.Layers {
		if manifest.Layers[i].Size > 0 {
			continue
		}
		missingCount++

		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			// 尝试从第一个可用的镜像源获取大小
			for _, mirror := range mp.mirrors {
				resp, err := mp.client.HeadBlob(ctx, mirror, repo, manifest.Layers[idx].Digest)
				if err == nil && resp.StatusCode == 200 {
					manifest.Layers[idx].Size = resp.ContentLength
					resp.Body.Close()
					break
				}
				if resp != nil {
					resp.Body.Close()
				}
			}
		}(i)
	}
	if missingCount > 0 {
		ulog.Debugf("[%s] 清单缺失 %d 个层的大小信息，正在尝试通过 HEAD 补全...", repo, missingCount)
		wg.Wait()
	}

	var totalSize, cachedSize int64
	for i, layer := range manifest.Layers {
		cachePath := ulog.GetSafeCachePath(mp.cacheDir, layer.Digest)
		exists := mp.checkCacheExists(cachePath, layer.Size)
		if exists {
			cachedSize += layer.Size
		}
		totalSize += layer.Size
		blobs[i] = model.BlobInfo{
			Digest: layer.Digest, Size: layer.Size, MediaType: layer.MediaType,
			CachePath: cachePath, Exists: exists, Index: i + 1,
		}
	}

	hitRate := 0.0
	if totalSize > 0 {
		hitRate = float64(cachedSize) / float64(totalSize) * 100
	}

	var b strings.Builder
	b.WriteString("镜像清单：\n")
	b.WriteString(fmt.Sprintf("📦 %s:%s (%d layers, %s, %.1f%% cache hit)\n",
		repo, tag, len(manifest.Layers), ulog.FormatBytes(totalSize), hitRate))

	for i, blob := range blobs {
		prefix := "├──"
		if i == len(blobs)-1 {
			prefix = "└──"
		}
		status := "MISS"
		if blob.Exists {
			status = "HIT"
		}

		// 分离数值和单位
		valStr, unitStr := ulog.FormatBytesParts(blob.Size)

		// 格式控制：
		// %-5s  -> STAT 左对齐，预留 5 位
		// %7s   -> 数值右对齐，预留 7 位
		// %-3s  -> 单位左对齐，预留 3 位（确保单位列起始一致）
		b.WriteString(fmt.Sprintf("%s [%02d] %-5s %7s %-3s %s\n",
			prefix, blob.Index, status, valStr, unitStr, blob.Digest))
	}

	ulog.Debug(b.String())

	return &model.ImageManifestInfo{
		Repository: repo, Tag: tag, Blobs: blobs,
		TotalSize: totalSize, CachedSize: cachedSize,
	}, nil
}

// checkCacheExists 检查缓存文件是否存在且大小正确
func (mp *ManifestProcessor) checkCacheExists(cachePath string, expectedSize int64) bool {
	info, err := os.Stat(cachePath)
	if err != nil {
		return false
	}
	return info.Size() == expectedSize
}

// GetUncachedBlobs 获取未缓存的blob列表
func (mp *ManifestProcessor) GetUncachedBlobs(manifestInfo *model.ImageManifestInfo) []model.BlobInfo {
	var uncachedBlobs []model.BlobInfo
	for _, blob := range manifestInfo.Blobs {
		if !blob.Exists {
			uncachedBlobs = append(uncachedBlobs, blob)
		}
	}
	return uncachedBlobs
}

// GetClient 获取内部客户端
func (mp *ManifestProcessor) GetClient() *Client {
	return mp.client
}

// EnsureCacheDir 确保缓存目录存在
func (mp *ManifestProcessor) EnsureCacheDir() error {
	return os.MkdirAll(mp.cacheDir, 0755)
}

// GetCacheStats 获取缓存统计信息
func (mp *ManifestProcessor) GetCacheStats() (map[string]interface{}, error) {
	mp.mu.RLock()
	defer mp.mu.RUnlock()

	var totalFiles int
	var totalSize int64

	err := filepath.Walk(mp.cacheDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return nil // 忽略单个错误
		}
		if !info.IsDir() {
			totalFiles++
			totalSize += info.Size()
		}
		return nil
	})

	if err != nil {
		return nil, fmt.Errorf("遍历缓存目录失败: %v", err)
	}

	stats := map[string]interface{}{
		"cacheDir":   mp.cacheDir,
		"totalFiles": totalFiles,
		"totalSize":  totalSize,
		"mirrors":    len(mp.mirrors),
		"timestamp":  time.Now().Unix(),
	}

	return stats, nil
}
