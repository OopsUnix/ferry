// connection_pool.go 实现了针对不同镜像源的持久连接池管理，优化了高并发下的 TCP 连接复用。

package service

import (
	"context"
	"fmt"
	"sync"
	"time"

	"docker-relay-service/internal/registry/client"
	ulog "docker-relay-service/internal/utils"
)

// ConnectionPool 单个镜源的连接池
type ConnectionPool struct {
	mirrorURL string         // 镜源URL
	clients   []*client.Client // 预创建的客户端列表
	available chan *client.Client // 可用连接池
	inUse     int            // 正在使用的连接数
	maxConn   int            // 最大连接数
	mu        sync.Mutex     // 保护并发访问
	created   time.Time      // 创建时间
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

	for _, mirror := range mirrors {
		pool := &ConnectionPool{
			mirrorURL: mirror,
			clients:   make([]*client.Client, maxConnections),
			available: make(chan *client.Client, maxConnections),
			maxConn:   maxConnections,
			created:   time.Now(),
		}

		for i := 0; i < maxConnections; i++ {
			// 使用优化的客户端创建方法
			c := client.NewOptimized(30*time.Second, maxConnections*2)
			pool.clients[i] = c
			pool.available <- c
		}

		pools[mirror] = pool
		stats.PoolDetails[mirror] = PoolDetail{
			MirrorURL:            mirror,
			MaxConnections:       maxConnections,
			ActiveConnections:    0,
			AvailableConnections: maxConnections,
			CreatedAt:            pool.created,
		}
	}

	return &MirrorConnectionPool{
		pools:        pools,
		maxPerMirror: maxConnections,
		totalMirrors: len(mirrors),
		stats:        stats,
	}
}

// GetClient 从指定镜源获取连接
func (mcp *MirrorConnectionPool) GetClient(mirrorURL string) (*client.Client, error) {
	mcp.mu.RLock()
	pool, exists := mcp.pools[mirrorURL]
	mcp.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("镜源不存在: %s", mirrorURL)
	}

	select {
	case c := <-pool.available:
		pool.mu.Lock()
		pool.inUse++
		pool.mu.Unlock()
		mcp.updateStats(mirrorURL, 1, -1)
		return c, nil
	case <-time.After(5 * time.Second):
		return nil, fmt.Errorf("获取连接超时: %s", mirrorURL)
	}
}

// ReturnClient 归还连接到指定镜源
func (mcp *MirrorConnectionPool) ReturnClient(mirrorURL string, c *client.Client) {
	mcp.mu.RLock()
	pool, exists := mcp.pools[mirrorURL]
	mcp.mu.RUnlock()

	if !exists {
		return
	}

	select {
	case pool.available <- c:
		pool.mu.Lock()
		pool.inUse--
		pool.mu.Unlock()
		mcp.updateStats(mirrorURL, -1, 1)
	default:
		ulog.Warnf("连接池已满，丢弃连接: mirror=%s", mirrorURL)
	}
}

func (mcp *MirrorConnectionPool) updateStats(mirrorURL string, activeDelta, availableDelta int) {
	mcp.stats.mu.Lock()
	defer mcp.stats.mu.Unlock()

	if detail, exists := mcp.stats.PoolDetails[mirrorURL]; exists {
		detail.ActiveConnections += activeDelta
		detail.AvailableConnections += availableDelta
		mcp.stats.PoolDetails[mirrorURL] = detail
	}
	mcp.stats.ActiveConnections += activeDelta
}

// GetStats 获取连接池统计信息
func (mcp *MirrorConnectionPool) GetStats() *PoolStats {
	mcp.stats.mu.RLock()
	defer mcp.stats.mu.RUnlock()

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

// Close 关闭连接池管理器
func (mcp *MirrorConnectionPool) Close() error {
	mcp.mu.Lock()
	defer mcp.mu.Unlock()

	for mirrorURL, pool := range mcp.pools {
		close(pool.available)
		for len(pool.available) > 0 {
			<-pool.available
		}
		ulog.Debugf("关闭镜源连接池: mirror=%s", mirrorURL)
	}
	mcp.pools = make(map[string]*ConnectionPool)
	return nil
}

// GetBlobSize 通过HEAD请求获取blob大小
func (mcp *MirrorConnectionPool) GetBlobSize(ctx context.Context, mirrorURL, repository, digest string) (int64, error) {
	c, err := mcp.GetClient(mirrorURL)
	if err != nil {
		return 0, err
	}
	defer mcp.ReturnClient(mirrorURL, c)

	resp, err := c.HeadBlob(ctx, mirrorURL, repository, digest)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	var size int64
	if _, err := fmt.Sscanf(resp.Header.Get("Content-Length"), "%d", &size); err != nil {
		return 0, fmt.Errorf("解析Content-Length失败: %w", err)
	}
	return size, nil
}
