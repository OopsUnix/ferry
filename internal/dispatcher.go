package internal

import (
	"context"
	"docker-relay-service/internal/registry/service"
	"net/http"
	"time"

	"docker-relay-service/internal/config"
	"docker-relay-service/internal/registry/api"
	"docker-relay-service/internal/registry/client"
	"docker-relay-service/internal/server"
)

// CoreDispatcher 核心调度器，用于统筹全局服务
type CoreDispatcher struct {
	Cfg             *config.Config
	RegistryHandler *api.Handler
	AdminHandler    *server.AdminHandler
}

// NewCoreDispatcher 创建一个新的核心调度器
func NewCoreDispatcher(cfg *config.Config) *CoreDispatcher {
	return &CoreDispatcher{
		Cfg: cfg,
	}
}

// Init 全局初始化操作
func (c *CoreDispatcher) Init(mirrorsPath string, accelerate bool, isHTTPS bool, listenAddr string) error {
	// 0. 注入命令行参数覆盖
	if mirrorsPath != "" {
		c.Cfg.Relay.Source = mirrorsPath
	}

	// 1. 获取 Docker 镜像模块配置
	mCfg := c.Cfg.GetMirrorConfig("docker-registry")
	dockerEnabled := mCfg != nil && mCfg.Enabled

	// 如果用户通过命令行强制关闭加速，则覆盖配置
	effectiveAccelerate := accelerate && dockerEnabled

	// 2. 初始化全局镜源池 (支持远端 URL 或本地 JSON 文件，带自动更新)
	config.InitMirrorPool(c.Cfg.Relay)

	// 3. 准备初始镜源列表 (主要用于获取主 Registry 的元数据)
	var mirrors []string
	if config.GlobalMirrorPool != nil {
		mirrors = config.GlobalMirrorPool.GetMirrors("docker.io")
	}
	
	if len(mirrors) == 0 {
		mirrors = []string{"https://registry-1.docker.io"}
	}

	// 4. 初始化 Docker 业务服务 (模块化配置)
	var ds *service.DockerService
	if mCfg != nil {
		dCfg := &service.DockerConfig{
			Registry:                     "docker.io", // 目前固定为 docker.io
			MirrorURLs:                   mirrors,
			MaxConnPerMirror:             mCfg.Concurrency,
			ChunkSize:                    mCfg.ChunkSize,
			CacheDir:                     c.Cfg.Download.Cache.Dir,
			CacheMaxSizeGB:               c.Cfg.Download.Cache.MaxSizeGB,
			CacheEnabled:                 c.Cfg.Download.Cache.Enabled,
			BufferSize:                   1024 * 1024,
			SentinelImage:                mCfg.SentinelImage,
			InitialProbeDisabledDuration: mCfg.InitialProbeDisabledDuration,
			Engine:                       c.Cfg.Download.Engine,
		}
		var err error
		ds, err = service.NewDockerService(dCfg)
		if err != nil {
			// 如果初始化失败，继续运行，但加速功能不可用
		}
	}

	// 5. 实例化 Registry 接入层
	regClient := client.NewWithTimeout(30 * time.Second)

	c.RegistryHandler = api.NewHandler(
		regClient,
		mirrors[0], // 第一个作为主 BaseURL
		effectiveAccelerate,
		ds,
	)
	c.RegistryHandler.IsHTTPS = isHTTPS

	// 6. 初始化全局管理模块 Admin
	c.AdminHandler = server.NewAdminHandler(
		mirrors[0],
		listenAddr,
		ds,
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
