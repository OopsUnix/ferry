package internal

import (
	"net/http"

	"docker-relay-service/internal/config"
	"docker-relay-service/internal/monitoring"
	"docker-relay-service/internal/registry"
	"docker-relay-service/internal/server"
)

// CoreDispatcher 核心调度器，用于统筹全局服务
type CoreDispatcher struct {
	Cfg                *config.Config
	Stats              *monitoring.StatsCollector
	RegistryDispatcher *registry.RegistryDispatcher
	AdminHandler       *server.AdminHandler
	// 后续可以添加：GitHubDispatcher, HuggingFaceDispatcher 等
}

// NewCoreDispatcher 创建一个新的核心调度器
func NewCoreDispatcher(cfg *config.Config) *CoreDispatcher {
	stats := monitoring.NewStatsCollector()
	return &CoreDispatcher{
		Cfg:                cfg,
		Stats:              stats,
		RegistryDispatcher: registry.NewRegistryDispatcher(cfg, stats),
	}
}

// Init 全局初始化操作
func (c *CoreDispatcher) Init(mirrorsPath string, accelerate bool, isHTTPS bool, listenAddr string) error {
	// 1. 初始化 Registry 调度器 (二级调度)
	if err := c.RegistryDispatcher.Init(mirrorsPath, accelerate, isHTTPS); err != nil {
		return err
	}

	// 2. 初始化全局管理模块 Admin (由核心调度器统筹)
	c.AdminHandler = server.NewAdminHandler(
		c.Stats,
		c.RegistryDispatcher.GetBaseMirror(),
		listenAddr,
		c.RegistryDispatcher.GetMultiMirrorService(),
	)

	return nil
}

// SetupAllRoutes 统筹所有子服务的路由注册
func (c *CoreDispatcher) SetupAllRoutes() http.Handler {
	mux := http.NewServeMux()

	// 注册二级加速路由
	c.RegistryDispatcher.SetupRoutes(mux)

	// 注册全局管理路由 (挂载在根 /)
	if c.AdminHandler != nil {
		mux.Handle("/", c.AdminHandler.SetupAdminRoutes())
	}

	return mux
}
