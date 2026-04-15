package internal

import (
	"context"
	"net/http"
	"time"

	"docker-relay-service/internal/config"
	"docker-relay-service/internal/monitoring"
	"docker-relay-service/internal/registry/api"
	"docker-relay-service/internal/registry/client"
	"docker-relay-service/internal/server"
)

// CoreDispatcher 核心调度器，用于统筹全局服务
type CoreDispatcher struct {
	Cfg             *config.Config
	Stats           *monitoring.StatsCollector
	RegistryHandler *api.Handler
	AdminHandler    *server.AdminHandler
}

// NewCoreDispatcher 创建一个新的核心调度器
func NewCoreDispatcher(cfg *config.Config) *CoreDispatcher {
	return &CoreDispatcher{
		Cfg:   cfg,
		Stats: monitoring.NewStatsCollector(),
	}
}

// Init 全局初始化操作
func (c *CoreDispatcher) Init(mirrorsPath string, accelerate bool, isHTTPS bool, listenAddr string) error {
	// 1. 获取 Docker 镜像模块配置
	mCfg := c.Cfg.GetMirrorConfig("docker-registry")
	dockerEnabled := mCfg != nil && mCfg.Enabled
	
	// 如果用户通过命令行强制关闭加速，则覆盖配置
	effectiveAccelerate := accelerate && dockerEnabled

	// 2. 初始化镜源池 (关键：加载 mirrors.txt)
	if mCfg != nil {
		// 初始化全局镜源池，这样 api.Handler 内部才能获取到全量镜源
		config.InitMirrorPool(mCfg)
	}

	// 3. 准备镜源列表 (BaseURL 通常作为主上游)
	mirrors, _ := config.LoadMirrors(mirrorsPath)
	if len(mirrors) == 0 {
		mirrors = []string{"https://registry-1.docker.io"}
	}

	// 4. 实例化 Registry 接入层
	regClient := client.NewWithTimeout(30 * time.Second)
	
	// 提取模块特定并发与分片大小
	modConcurrency := 20
	var modChunkSize int64 = 0 // 默认自适应
	if mCfg != nil {
		modConcurrency = mCfg.Concurrency
		modChunkSize = mCfg.ChunkSize
	}

	// 注意：NewHandler 内部会自动从 GlobalMirrorPool 加载全量镜源
	c.RegistryHandler = api.NewHandler(
		regClient,
		mirrors[0], // 第一个作为主 BaseURL
		c.Stats,
		effectiveAccelerate,
		modConcurrency,
		modChunkSize,
	)
	c.RegistryHandler.IsHTTPS = isHTTPS

	// 5. 初始化全局管理模块 Admin
	c.AdminHandler = server.NewAdminHandler(
		c.Stats,
		mirrors[0],
		listenAddr,
		c.RegistryHandler.GetDockerService(),
	)

	return nil
}

// ProbeMirrors 触发 Registry 模块的镜源采样探测
func (c *CoreDispatcher) ProbeMirrors() {
	if c.RegistryHandler != nil && c.RegistryHandler.GetDockerService() != nil {
		c.RegistryHandler.GetDockerService().InitialProbe(context.Background())
	}
}

// SetupAllRoutes 统筹所有子服务的路由注册
func (c *CoreDispatcher) SetupAllRoutes() http.Handler {
	mux := http.NewServeMux()

	// 直接注册 Registry 路由 (/v2/)
	if c.RegistryHandler != nil {
		mux.Handle("/v2/", c.RegistryHandler.SetupRoutes())
	}

	// 注册全局管理路由 (挂载在根 /)
	if c.AdminHandler != nil {
		mux.Handle("/", c.AdminHandler.SetupAdminRoutes())
	}

	return mux
}
