// manifest_processor.go 负责处理镜像 Manifest 的解析、多镜源获取以及本地缓存状态检查。

package client

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"docker-relay-service/internal/registry"
	ulog "docker-relay-service/internal/utils"
)

// ManifestProcessor Manifest处理器
type ManifestProcessor struct {
	client   *Client  // Registry客户端
	cacheDir string   // 缓存目录 /cache
	mirrors  []string // 镜源列表
	mu       sync.RWMutex
}

// NewManifestProcessor 创建新的Manifest处理器
func NewManifestProcessor(cacheDir string, mirrors []string) *ManifestProcessor {
	return &ManifestProcessor{
		client:   New(),
		cacheDir: cacheDir,
		mirrors:  mirrors,
	}
}

// ProcessImageRequest 处理镜像请求，解析manifest并检查缓存
func (mp *ManifestProcessor) ProcessImageRequest(
	ctx context.Context,
	repo, tag string,
) (*registry.ImageManifestInfo, error) {
	ulog.Infof("开始处理镜像请求: repository=%s, tag=%s", repo, tag)

	var manifestData []byte
	var manifestDigest string
	var err error

	for _, mirror := range mp.mirrors {
		ulog.Debugf("尝试从镜源获取manifest: mirror=%s", mirror)

		resp, digest, getErr := mp.client.GetManifest(ctx, mirror, repo, tag)
		if getErr != nil {
			ulog.Warnf("从镜源获取manifest失败: mirror=%s, error=%v", mirror, getErr)
			continue
		}
		defer resp.Body.Close()

		manifestData, err = io.ReadAll(resp.Body)
		if err != nil {
			ulog.Warnf("读取manifest数据失败: mirror=%s, error=%v", mirror, err)
			continue
		}

		manifestDigest = digest
		ulog.Infof("成功从镜源获取manifest: mirror=%s, digest=%s", mirror, digest)
		break
	}

	if manifestData == nil {
		return nil, fmt.Errorf("无法从任何镜源获取manifest: %v", err)
	}

	manifest, err := registry.DecodeManifest(manifestData)
	if err != nil {
		return nil, fmt.Errorf("解析manifest失败: %v", err)
	}

	ulog.Infof("成功解析manifest: layers=%d", len(manifest.Layers))

	blobs := make([]registry.BlobInfo, len(manifest.Layers))
	var totalSize, cachedSize int64

	for i, layer := range manifest.Layers {
		cachePath := filepath.Join(mp.cacheDir, layer.Digest)
		exists := mp.checkCacheExists(cachePath, layer.Size)

		blobs[i] = registry.BlobInfo{
			Digest:    layer.Digest,
			Size:      layer.Size,
			MediaType: layer.MediaType,
			CachePath: cachePath,
			Exists:    exists,
			Index:     i + 1,
		}

		totalSize += layer.Size
		if exists {
			cachedSize += layer.Size
		}

		ulog.Debugf("Blob缓存检查: digest=%s, cached=%t", layer.Digest, exists)
	}

	result := &registry.ImageManifestInfo{
		Repository: repo,
		Tag:        tag,
		Digest:     manifestDigest,
		Blobs:      blobs,
		TotalSize:  totalSize,
		CachedSize: cachedSize,
	}

	ulog.Infof("Manifest处理完成: totalBlobs=%d, totalSize=%d, cachedSize=%d, cacheHitRate=%.2f%%",
		len(blobs), totalSize, cachedSize, float64(cachedSize)/float64(totalSize)*100)

	return result, nil
}

// checkCacheExists 检查缓存文件是否存在且大小正确
func (mp *ManifestProcessor) checkCacheExists(cachePath string, expectedSize int64) bool {
	info, err := os.Stat(cachePath)
	if err != nil {
		return false
	}

	if info.Size() != expectedSize {
		ulog.Warnf("缓存文件大小不匹配: path=%s, expected=%d, actual=%d",
			cachePath, expectedSize, info.Size())
		return false
	}

	return true
}

// GetUncachedBlobs 获取未缓存的blob列表
func (mp *ManifestProcessor) GetUncachedBlobs(manifestInfo *registry.ImageManifestInfo) []registry.BlobInfo {
	var uncachedBlobs []registry.BlobInfo

	for _, blob := range manifestInfo.Blobs {
		if !blob.Exists {
			uncachedBlobs = append(uncachedBlobs, blob)
		}
	}

	return uncachedBlobs
}

// EnsureCacheDir 确保缓存目录存在
func (mp *ManifestProcessor) EnsureCacheDir() error {
	return os.MkdirAll(mp.cacheDir, 0755)
}

// GetCacheStats 获取缓存统计信息
func (mp *ManifestProcessor) GetCacheStats() (map[string]interface{}, error) {
	mp.mu.RLock()
	defer mp.mu.RUnlock()

	entries, err := os.ReadDir(mp.cacheDir)
	if err != nil {
		return nil, fmt.Errorf("读取缓存目录失败: %v", err)
	}

	var totalFiles int
	var totalSize int64

	for _, entry := range entries {
		if !entry.IsDir() {
			info, err := entry.Info()
			if err == nil {
				totalFiles++
				totalSize += info.Size()
			}
		}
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
