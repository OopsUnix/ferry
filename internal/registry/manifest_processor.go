package registry

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	ulog "docker-relay-service/internal/utils"

	"github.com/sirupsen/logrus"
)

// BlobInfo Blob信息结构体
type BlobInfo struct {
	Digest    string `json:"digest"`    // sha256:abc123...
	Size      int64  `json:"size"`      // Blob大小
	MediaType string `json:"mediaType"` // 媒体类型
	CachePath string `json:"cachePath"` // 本地缓存路径
	Exists    bool   `json:"exists"`    // 是否已缓存
	Index     int    `json:"index"`     // Blob序号（从1开始）
}

// ImageManifestInfo 镜像Manifest信息结构体
type ImageManifestInfo struct {
	Repository string     `json:"repository"` // 仓库名
	Tag        string     `json:"tag"`        // 标签
	Digest     string     `json:"digest"`     // Manifest digest
	Blobs      []BlobInfo `json:"blobs"`      // Blob列表
	TotalSize  int64      `json:"totalSize"`  // 总大小
	CachedSize int64      `json:"cachedSize"` // 已缓存大小
}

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
) (*ImageManifestInfo, error) {
	ulog.Info("开始处理镜像请求", logrus.Fields{"repository": repo, "tag": tag})

	// 1. 尝试从多个镜源获取manifest
	var manifestData []byte
	var manifestDigest string
	var err error

	for _, mirror := range mp.mirrors {
		ulog.Debug("尝试从镜源获取manifest", logrus.Fields{"mirror": mirror})

		resp, digest, getErr := mp.client.GetManifest(ctx, mirror, repo, tag)
		if getErr != nil {
			ulog.Warn("从镜源获取manifest失败", logrus.Fields{"mirror": mirror, "error": getErr})
			continue
		}
		defer resp.Body.Close()

		manifestData, err = io.ReadAll(resp.Body)
		if err != nil {
			ulog.Warn("读取manifest数据失败", logrus.Fields{"mirror": mirror, "error": err})
			continue
		}

		manifestDigest = digest
		ulog.Info("成功从镜源获取manifest", logrus.Fields{"mirror": mirror, "digest": digest})
		break
	}

	if manifestData == nil {
		return nil, fmt.Errorf("无法从任何镜源获取manifest: %v", err)
	}

	// 2. 解析manifest
	manifest, err := decodeManifest(manifestData)
	if err != nil {
		return nil, fmt.Errorf("解析manifest失败: %v", err)
	}

	ulog.Info("成功解析manifest", logrus.Fields{"layers": len(manifest.Layers)})

	// 3. 检查本地缓存并构建blob信息
	blobs := make([]BlobInfo, len(manifest.Layers))
	var totalSize, cachedSize int64

	for i, layer := range manifest.Layers {
		cachePath := filepath.Join(mp.cacheDir, layer.Digest)
		exists := mp.checkCacheExists(cachePath, layer.Size)

		blobs[i] = BlobInfo{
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

		ulog.Debug("Blob缓存检查", logrus.Fields{
			"digest": layer.Digest,
			"cached": exists,
		})
	}

	// 输出详细的镜像信息
	ulog.Debug("镜像信息", logrus.Fields{
		"repository": repo,
		"tag":        tag,
		"platform":   "linux/amd64", // 默认平台，后续可从manifest中解析
		"size":       ulog.FormatBytes(totalSize),
		"totalLayer": len(manifest.Layers),
	})

	// 输出Blob文件详细信息
	ulog.Debug("Blob文件信息:")
	for i, blob := range blobs {
		// 完整digest与人类可读大小
		ulog.Debug(fmt.Sprintf("Blob %02d", i+1), logrus.Fields{
			"digest": blob.Digest,
			"size":   ulog.FormatBytes(blob.Size),
		})
	}

	result := &ImageManifestInfo{
		Repository: repo,
		Tag:        tag,
		Digest:     manifestDigest,
		Blobs:      blobs,
		TotalSize:  totalSize,
		CachedSize: cachedSize,
	}

	ulog.Info("Manifest处理完成", logrus.Fields{
		"totalBlobs":   len(blobs),
		"totalSize":    totalSize,
		"cachedSize":   cachedSize,
		"cacheHitRate": fmt.Sprintf("%.2f%%", float64(cachedSize)/float64(totalSize)*100),
	})

	return result, nil
}

// checkCacheExists 检查缓存文件是否存在且大小正确
func (mp *ManifestProcessor) checkCacheExists(cachePath string, expectedSize int64) bool {
	info, err := os.Stat(cachePath)
	if err != nil {
		return false
	}

	// 检查文件大小是否匹配
	if info.Size() != expectedSize {
		ulog.Warn("缓存文件大小不匹配", logrus.Fields{
			"path":     cachePath,
			"expected": expectedSize,
			"actual":   info.Size(),
		})
		return false
	}

	return true
}

// GetUncachedBlobs 获取未缓存的blob列表
func (mp *ManifestProcessor) GetUncachedBlobs(manifestInfo *ImageManifestInfo) []BlobInfo {
	var uncachedBlobs []BlobInfo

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

	// 扫描缓存目录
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
