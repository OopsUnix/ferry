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
	client           *Client  // Registry客户端
	cacheDir         string   // 缓存目录 /cache
	mirrors          []string // 镜源列表
	manifestCache    map[string]*manifestCacheEntry
	manifestInflight map[string]*manifestInflight
	cacheSeq         uint64 // 缓存写入计数器
	mu               sync.RWMutex
}

// NewManifestProcessor 创建新的Manifest处理器
func NewManifestProcessor(cacheDir string, mirrors []string, am *auth.AuthManager) *ManifestProcessor {
	return &ManifestProcessor{
		client:           NewWithAuth(am),
		cacheDir:         cacheDir,
		mirrors:          mirrors,
		manifestCache:    make(map[string]*manifestCacheEntry),
		manifestInflight: make(map[string]*manifestInflight),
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

// ManifestResult 一次清单获取的结果
type ManifestResult struct {
	Body        []byte // 清单原始字节
	ContentType string // 响应 Content-Type
	Digest      string // 清单 Digest（优先响应头，缺失时按 body 计算 sha256）
	Mirror      string // 命中的镜像源 URL
	Cached      bool   // 是否来自本地 TTL 缓存
}

// manifestCacheEntry 缓存条目
type manifestCacheEntry struct {
	res    *ManifestResult
	expiry time.Time
	seq    uint64 // 写入序号：过期时间相同的条目按写入顺序 FIFO 驱逐
}

// manifestInflight 进行中的并发拉取（singleflight 合并）
type manifestInflight struct {
	wg  sync.WaitGroup
	res *ManifestResult
	err error
}

const (
	manifestTagCacheTTL    = time.Minute   // tag 引用：可能被 push 覆盖，短缓存
	manifestDigestCacheTTL = 6 * time.Hour // digest 引用：内容不可变，长缓存
	manifestCacheMax       = 512           // 缓存条目上限
)

// GetManifestContent 获取清单原始内容：TTL 缓存 → 并发合并 → 镜像源循环
// digest 引用不可变可长缓存，tag 引用短缓存；失败由调用方回退代理回源
func (mp *ManifestProcessor) GetManifestContent(
	ctx context.Context,
	repo, reference, accept string,
) (*ManifestResult, error) {
	key := repo + "|" + reference

	if res := mp.lookupManifestCache(key, accept); res != nil {
		cp := *res
		cp.Cached = true
		ulog.Debugf("manifest 缓存命中: %s:%s (%s, %dB)", repo, reference, res.ContentType, len(res.Body))
		return &cp, nil
	}

	// singleflight：相同 key 的并发请求合并为一次镜像源拉取
	mp.mu.Lock()
	if in, ok := mp.manifestInflight[key]; ok {
		mp.mu.Unlock()
		in.wg.Wait()
		return in.res, in.err
	}
	in := &manifestInflight{}
	in.wg.Add(1)
	mp.manifestInflight[key] = in
	mp.mu.Unlock()

	res, err := mp.fetchManifestContent(ctx, repo, reference, accept)

	mp.mu.Lock()
	in.res, in.err = res, err
	delete(mp.manifestInflight, key)
	mp.mu.Unlock()
	in.wg.Done()

	if err == nil {
		mp.storeManifestCache(key, manifestCacheTTL(reference), res)
	}
	return res, err
}

// fetchManifestContent 遍历镜像源拉取清单原始内容，首个 200 即命中（不做索引下钻）
func (mp *ManifestProcessor) fetchManifestContent(
	ctx context.Context,
	repo, reference, accept string,
) (*ManifestResult, error) {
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
		return &ManifestResult{Body: body, ContentType: ctype, Digest: digest, Mirror: mirror}, nil
	}

	if len(errDetails) > 0 {
		return nil, fmt.Errorf("所有镜像源均无法获取清单: %s", strings.Join(errDetails, "; "))
	}
	return nil, fmt.Errorf("无法获取清单: 未找到可用镜像源")
}

// manifestCacheTTL digest 引用内容不可变可长缓存；tag 引用短缓存
func manifestCacheTTL(reference string) time.Duration {
	if strings.HasPrefix(reference, "sha256:") {
		return manifestDigestCacheTTL
	}
	return manifestTagCacheTTL
}

// lookupManifestCache 命中条件：未过期且媒体类型被本次 Accept 接受
func (mp *ManifestProcessor) lookupManifestCache(key, accept string) *ManifestResult {
	mp.mu.RLock()
	e := mp.manifestCache[key]
	mp.mu.RUnlock()
	if e == nil || time.Now().After(e.expiry) {
		return nil
	}
	if !manifestAcceptable(accept, e.res.ContentType) {
		return nil
	}
	return e.res
}

// storeManifestCache 写入缓存；超限时先清过期条目，仍超限则驱逐最早过期者
func (mp *ManifestProcessor) storeManifestCache(key string, ttl time.Duration, res *ManifestResult) {
	mp.mu.Lock()
	defer mp.mu.Unlock()
	if len(mp.manifestCache) >= manifestCacheMax {
		now := time.Now()
		for k, e := range mp.manifestCache {
			if now.After(e.expiry) {
				delete(mp.manifestCache, k)
			}
		}
	}
	if len(mp.manifestCache) >= manifestCacheMax {
		var oldestKey string
		var oldest *manifestCacheEntry
		for k, e := range mp.manifestCache {
			if oldest == nil || e.expiry.Before(oldest.expiry) ||
				(e.expiry.Equal(oldest.expiry) && e.seq < oldest.seq) {
				oldestKey, oldest = k, e
			}
		}
		delete(mp.manifestCache, oldestKey)
	}
	mp.cacheSeq++
	mp.manifestCache[key] = &manifestCacheEntry{res: res, expiry: time.Now().Add(ttl), seq: mp.cacheSeq}
}

// manifestAcceptable 简单匹配 Accept 列表（忽略 q 值等参数）；空 Accept 视为全接受
func manifestAcceptable(accept, contentType string) bool {
	if strings.TrimSpace(accept) == "" || contentType == "" {
		return true
	}
	mt := strings.TrimSpace(strings.SplitN(contentType, ";", 2)[0])
	for _, part := range strings.Split(accept, ",") {
		p := strings.TrimSpace(strings.SplitN(part, ";", 2)[0])
		if p == "*/*" {
			return true
		}
		if p != "" && strings.EqualFold(p, mt) {
			return true
		}
	}
	return false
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
