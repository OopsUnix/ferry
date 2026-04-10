package registry

import (
	"context"
	"fmt"
	"sync"
	"time"

	ulog "docker-relay-service/internal/utils"

	"github.com/sirupsen/logrus"
)

// ConnectionPool 单个镜源的连接池
type ConnectionPool struct {
	mirrorURL string       // 镜源URL
	clients   []*Client    // 预创建的客户端列表
	available chan *Client // 可用连接池
	inUse     int          // 正在使用的连接数
	maxConn   int          // 最大连接数
	mu        sync.Mutex   // 保护并发访问
	created   time.Time    // 创建时间
}

// MirrorConnectionPool 镜源连接池管理器
type MirrorConnectionPool struct {
	pools        map[string]*ConnectionPool // 每个镜源的连接池
	maxPerMirror int                        // 单镜源最大连接数
	totalMirrors int                        // 镜源总数
	mu           sync.RWMutex               // 保护并发访问
	stats        *PoolStats                 // 连接池统计
}

// PoolStats 连接池统计信息
type PoolStats struct {
	TotalPools        int                   `json:"totalPools"`        // 总连接池数
	TotalConnections  int                   `json:"totalConnections"`  // 总连接数
	ActiveConnections int                   `json:"activeConnections"` // 活跃连接数
	PoolDetails       map[string]PoolDetail `json:"poolDetails"`       // 各镜源详情
	mu                sync.RWMutex          // 保护统计数据
}

// PoolDetail 单个连接池详情
type PoolDetail struct {
	MirrorURL            string    `json:"mirrorURL"`            // 镜源URL
	MaxConnections       int       `json:"maxConnections"`       // 最大连接数
	ActiveConnections    int       `json:"activeConnections"`    // 活跃连接数
	AvailableConnections int       `json:"availableConnections"` // 可用连接数
	CreatedAt            time.Time `json:"createdAt"`            // 创建时间
}

// NewMirrorConnectionPool 创建镜源连接池管理器
func NewMirrorConnectionPool(mirrors []string, maxConnections int) *MirrorConnectionPool {

	pools := make(map[string]*ConnectionPool)
	stats := &PoolStats{
		TotalPools:       len(mirrors),
		TotalConnections: len(mirrors) * maxConnections,
		PoolDetails:      make(map[string]PoolDetail),
	}

	// 为每个镜源创建连接池
	for _, mirror := range mirrors {
		pool := &ConnectionPool{
			mirrorURL: mirror,
			clients:   make([]*Client, maxConnections),
			available: make(chan *Client, maxConnections),
			maxConn:   maxConnections,
			created:   time.Now(),
		}

		// 预创建连接
		for i := 0; i < maxConnections; i++ {
			client := NewWithTimeout(30 * time.Second) // 30秒超时
			pool.clients[i] = client
			pool.available <- client
		}

		pools[mirror] = pool

		// 更新统计信息
		stats.PoolDetails[mirror] = PoolDetail{
			MirrorURL:            mirror,
			MaxConnections:       maxConnections,
			ActiveConnections:    0,
			AvailableConnections: maxConnections,
			CreatedAt:            pool.created,
		}
	}

	mcp := &MirrorConnectionPool{
		pools:        pools,
		maxPerMirror: maxConnections,
		totalMirrors: len(mirrors),
		stats:        stats,
	}

	return mcp
}

// GetClient 从指定镜源获取连接
func (mcp *MirrorConnectionPool) GetClient(mirrorURL string) (*Client, error) {
	mcp.mu.RLock()
	pool, exists := mcp.pools[mirrorURL]
	mcp.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("镜源不存在: %s", mirrorURL)
	}

	// 尝试获取连接，设置超时
	select {
	case client := <-pool.available:
		// 更新统计信息
		pool.mu.Lock()
		pool.inUse++
		pool.mu.Unlock()

		mcp.updateStats(mirrorURL, 1, -1) // 活跃+1，可用-1

		ulog.Debug("获取连接成功", logrus.Fields{
			"mirror": mirrorURL,
			"inUse":  pool.inUse,
		})

		return client, nil

	case <-time.After(5 * time.Second):
		ulog.Warn("获取连接超时", logrus.Fields{"mirror": mirrorURL})
		return nil, fmt.Errorf("获取连接超时: %s", mirrorURL)
	}
}

// ReturnClient 归还连接到指定镜源
func (mcp *MirrorConnectionPool) ReturnClient(mirrorURL string, client *Client) {
	mcp.mu.RLock()
	pool, exists := mcp.pools[mirrorURL]
	mcp.mu.RUnlock()

	if !exists {
		ulog.Warn("尝试归还连接到不存在的镜源", logrus.Fields{"mirror": mirrorURL})
		return
	}

	// 尝试归还连接
	select {
	case pool.available <- client:
		// 更新统计信息
		pool.mu.Lock()
		pool.inUse--
		pool.mu.Unlock()

		mcp.updateStats(mirrorURL, -1, 1) // 活跃-1，可用+1

		ulog.Debug("归还连接成功", logrus.Fields{
			"mirror": mirrorURL,
			"inUse":  pool.inUse,
		})

	default:
		// 连接池已满，丢弃连接
		ulog.Warn("连接池已满，丢弃连接", logrus.Fields{"mirror": mirrorURL})
	}
}

// updateStats 更新统计信息
func (mcp *MirrorConnectionPool) updateStats(mirrorURL string, activeDelta, availableDelta int) {
	mcp.stats.mu.Lock()
	defer mcp.stats.mu.Unlock()

	if detail, exists := mcp.stats.PoolDetails[mirrorURL]; exists {
		detail.ActiveConnections += activeDelta
		detail.AvailableConnections += availableDelta
		mcp.stats.PoolDetails[mirrorURL] = detail
	}

	// 更新全局活跃连接数
	mcp.stats.ActiveConnections += activeDelta
}

// GetStats 获取连接池统计信息
func (mcp *MirrorConnectionPool) GetStats() *PoolStats {
	mcp.stats.mu.RLock()
	defer mcp.stats.mu.RUnlock()

	// 创建副本以避免并发修改
	statsCopy := &PoolStats{
		TotalPools:        mcp.stats.TotalPools,
		TotalConnections:  mcp.stats.TotalConnections,
		ActiveConnections: mcp.stats.ActiveConnections,
		PoolDetails:       make(map[string]PoolDetail),
	}

	for k, v := range mcp.stats.PoolDetails {
		statsCopy.PoolDetails[k] = v
	}

	return statsCopy
}

// GetPoolStatus 获取指定镜源的连接池状态
func (mcp *MirrorConnectionPool) GetPoolStatus(mirrorURL string) (*PoolDetail, error) {
	mcp.mu.RLock()
	pool, exists := mcp.pools[mirrorURL]
	mcp.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("镜源不存在: %s", mirrorURL)
	}

	pool.mu.Lock()
	defer pool.mu.Unlock()

	detail := &PoolDetail{
		MirrorURL:            mirrorURL,
		MaxConnections:       pool.maxConn,
		ActiveConnections:    pool.inUse,
		AvailableConnections: len(pool.available),
		CreatedAt:            pool.created,
	}

	return detail, nil
}

// Close 关闭连接池管理器
func (mcp *MirrorConnectionPool) Close() error {
	mcp.mu.Lock()
	defer mcp.mu.Unlock()

	ulog.Info("关闭镜源连接池管理器")

	for mirrorURL, pool := range mcp.pools {
		// 关闭连接池中的所有连接
		close(pool.available)

		// 清空可用连接
		for len(pool.available) > 0 {
			<-pool.available
		}

		ulog.Debug("关闭镜源连接池", logrus.Fields{"mirror": mirrorURL})
	}

	// 清空连接池映射
	mcp.pools = make(map[string]*ConnectionPool)

	ulog.Info("镜源连接池管理器已关闭")
	return nil
}

// GetTotalCapacity 获取总连接容量
func (mcp *MirrorConnectionPool) GetTotalCapacity() int {
	return mcp.totalMirrors * mcp.maxPerMirror
}

// GetMirrorList 获取所有镜源列表
func (mcp *MirrorConnectionPool) GetMirrorList() []string {
	mcp.mu.RLock()
	defer mcp.mu.RUnlock()

	mirrors := make([]string, 0, len(mcp.pools))
	for mirror := range mcp.pools {
		mirrors = append(mirrors, mirror)
	}
	return mirrors
}

// GetBlobSize 通过HEAD请求获取blob大小
func (mcp *MirrorConnectionPool) GetBlobSize(ctx context.Context, mirrorURL, repository, digest string) (int64, error) {
	client, err := mcp.GetClient(mirrorURL)
	if err != nil {
		return 0, fmt.Errorf("获取客户端失败: %w", err)
	}
	defer mcp.ReturnClient(mirrorURL, client)

	// 使用HeadBlob方法获取blob大小
	resp, err := client.HeadBlob(ctx, mirrorURL, repository, digest)
	if err != nil {
		return 0, fmt.Errorf("HEAD请求失败: %w", err)
	}
	defer resp.Body.Close()

	// 从Content-Length头获取大小
	contentLength := resp.Header.Get("Content-Length")
	if contentLength == "" {
		return 0, fmt.Errorf("响应中缺少Content-Length头")
	}

	var size int64
	if _, err := fmt.Sscanf(contentLength, "%d", &size); err != nil {
		return 0, fmt.Errorf("解析Content-Length失败: %w", err)
	}

	return size, nil
}
