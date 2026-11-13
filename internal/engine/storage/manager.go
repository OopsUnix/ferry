// manager.go 实现了存储管理器，提供空间预分配、内容寻址（CAS）及缓存淘汰功能。

package storage

import (
	"container/list"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/oopsunix/ferry/internal/monitoring"
	ulog "github.com/oopsunix/ferry/internal/utils"
)

// StorageManager 存储管理器
type StorageManager struct {
	cacheDir string
	maxSize  int64 // 最大缓存容量 (字节)
	mu       sync.Mutex
	lru      *list.List
	entries  map[string]*list.Element
}

type cacheEntry struct {
	id       string
	path     string
	size     int64
	lastUsed time.Time
}

// NewStorageManager 创建存储管理器
func NewStorageManager(cacheDir string, maxSizeMB int) (*StorageManager, error) {
	if err := os.MkdirAll(cacheDir, 0755); err != nil {
		return nil, err
	}

	sm := &StorageManager{
		cacheDir: cacheDir,
		maxSize:  int64(maxSizeMB) * 1024 * 1024,
		lru:      list.New(),
		entries:  make(map[string]*list.Element),
	}

	// 初始扫描缓存目录建立 LRU
	sm.scanCache()
	return sm, nil
}

// Preallocate 预分配文件空间
func (sm *StorageManager) Preallocate(path string, size int64) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}

	// 已存在且大小一致: 保留已有分片数据 (断点续传与区间下载共用缓存文件, 严禁截断)
	if info, err := os.Stat(path); err == nil && info.Size() == size {
		return nil
	}

	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	// 跨平台空洞文件预分配
	if err := f.Truncate(size); err != nil {
		return fmt.Errorf("failed to preallocate file: %w", err)
	}

	return nil
}

// GetCachePath 根据资源 ID 获取缓存路径
func (sm *StorageManager) GetCachePath(id string) string {
	// 1. 处理 Windows 兼容性：去除 "sha256:" 前缀或替换冒号
	hash := id
	if strings.HasPrefix(id, "sha256:") {
		hash = id[7:]
	}
	
	// 2. 实现二级目录结构：cacheDir/{hash}/{hash}
	// 这样可以方便管理每个分片及其相关的元数据
	return filepath.Join(sm.cacheDir, hash, hash)
}

// CheckExistence 检查资源是否已完全缓存
// 注意: 引擎会预先将文件 Truncate 到全尺寸 (预分配), 因此仅凭 size 相等无法区分
// "下载完成" 与 "预分配占位"。以 .meta 位图文件为标记: 存在即代表下载未完成。
func (sm *StorageManager) CheckExistence(id string, expectedSize int64) bool {
	path := sm.GetCachePath(id)
	if _, err := os.Stat(path + ".meta"); err == nil {
		return false // 位图仍在, 下载未完成 (或失败残留)
	}

	info, err := os.Stat(path)
	if err != nil {
		return false
	}

	exists := info.Size() == expectedSize
	if exists {
		sm.MarkUsed(id)
	}
	return exists
}

// MarkUsed 标记缓存条目被使用 (更新 LRU)
func (sm *StorageManager) MarkUsed(id string) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	if el, ok := sm.entries[id]; ok {
		el.Value.(*cacheEntry).lastUsed = time.Now()
		sm.lru.MoveToFront(el)
	}
}

// RegisterEntry 将新下载完成的文件注册进 LRU
func (sm *StorageManager) RegisterEntry(id string, size int64) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	path := sm.GetCachePath(id)
	entry := &cacheEntry{
		id:       id,
		path:     path,
		size:     size,
		lastUsed: time.Now(),
	}

	if el, ok := sm.entries[id]; ok {
		sm.lru.Remove(el)
	}
	
	el := sm.lru.PushFront(entry)
	sm.entries[id] = el

	// 触发淘汰逻辑
	sm.evictIfNecessary()
}

func (sm *StorageManager) scanCache() {
	// 使用 Walk 递归扫描多级目录
	filepath.Walk(sm.cacheDir, func(path string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() && !strings.HasSuffix(path, ".meta") {
			filename := filepath.Base(path)
			// 如果文件名是 64 位哈希值，则尝试还原成 ID
			if len(filename) == 64 {
				// 带位图文件的条目是未完成的预分配占位, 不可作为有效缓存
				if _, err := os.Stat(path + ".meta"); err == nil {
					return nil
				}
				id := "sha256:" + filename
				sm.RegisterEntry(id, info.Size())
			}
		}
		return nil
	})
}

func (sm *StorageManager) evictIfNecessary() {
	var currentSize int64
	for el := sm.lru.Front(); el != nil; el = el.Next() {
		currentSize += el.Value.(*cacheEntry).size
	}

	for currentSize > sm.maxSize && sm.lru.Len() > 0 {
		el := sm.lru.Back()
		entry := el.Value.(*cacheEntry)

		ulog.Infof("LRU 淘汰: 清理缓存文件 %s (%s)", entry.id, ulog.FormatBytes(entry.size))
		os.Remove(entry.path)

		currentSize -= entry.size
		delete(sm.entries, entry.id)
		sm.lru.Remove(el)
	}

	monitoring.SetCacheMetrics(currentSize, sm.lru.Len())
}
