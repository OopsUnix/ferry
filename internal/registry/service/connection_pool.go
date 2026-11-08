// connection_pool.go 负责管理不同镜源的 HTTP 客户端实例，通过优化底层 Transport 实现高效的连接复用。

package service

import (
	"sync"
	"time"

	"github.com/oopsunix/ferry/internal/registry/auth"
	"github.com/oopsunix/ferry/internal/registry/client"
)

// MirrorConnectionPool 镜源连接池管理器
// 它为每个镜源维护一个高性能的并发安全客户端，利用 http.Transport 原生连接池实现复用。
type MirrorConnectionPool struct {
	clients      map[string]*client.Client // 镜源 URL -> 优化后的客户端
	maxPerMirror int                       // 每个镜源的最大并发连接数
	authMgr      *auth.AuthManager         // 共享认证管理器
	mu           sync.RWMutex              // 保护 clients 映射
}

// NewMirrorConnectionPool 创建镜源连接管理器
func NewMirrorConnectionPool(mirrors []string, maxConnections int, am *auth.AuthManager) *MirrorConnectionPool {
	mcp := &MirrorConnectionPool{
		clients:      make(map[string]*client.Client),
		maxPerMirror: maxConnections,
		authMgr:      am,
	}

	for _, mirror := range mirrors {
		// 为每个镜源创建一个经过深度优化的并发安全客户端
		// 内部 Transport 会自动管理该镜源的 TCP 连接池
		c := client.NewOptimized(30*time.Second, maxConnections*2, am)
		mcp.clients[mirror] = c
	}

	return mcp
}

// GetClient 获取指定镜源的并发安全客户端。
// 由于 client.Client 是线程安全的，调用方可以直接并行使用，无需手动归还。
func (mcp *MirrorConnectionPool) GetClient(mirrorURL string) (*client.Client, error) {
	mcp.mu.RLock()
	c, exists := mcp.clients[mirrorURL]
	mcp.mu.RUnlock()

	if !exists {
		// 动态创建（兜底逻辑）
		mcp.mu.Lock()
		defer mcp.mu.Unlock()
		if c, exists = mcp.clients[mirrorURL]; exists {
			return c, nil
		}
		c = client.NewOptimized(30*time.Second, mcp.maxPerMirror*2, mcp.authMgr)
		mcp.clients[mirrorURL] = c
	}

	return c, nil
}

// Close 关闭管理器（当前实现中 http.Client 不需要手动关闭，由 GC 回收）
func (mcp *MirrorConnectionPool) Close() error {
	mcp.mu.Lock()
	defer mcp.mu.Unlock()
	mcp.clients = make(map[string]*client.Client)
	return nil
}
