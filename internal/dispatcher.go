package internal

import (
	"context"
	"github.com/oopsunix/ferry/internal/registry/service"
	"net/http"
	"time"

	"github.com/oopsunix/ferry/internal/config"
	"github.com/oopsunix/ferry/internal/registry/api"
	"github.com/oopsunix/ferry/internal/registry/client"
	"github.com/oopsunix/ferry/internal/server"
	ulog "github.com/oopsunix/ferry/internal/utils"
)

// CoreDispatcher 核心调度器，用于统筹全局服务
type CoreDispatcher struct {
	Cfg              *config.Config
	Handlers         map[string]*api.Handler
	DockerServices   map[string]*service.DockerService
	AdminHandler     *server.AdminHandler
}

// NewCoreDispatcher 创建一个新的核心调度器
func NewCoreDispatcher(cfg *config.Config) *CoreDispatcher {
	return &CoreDispatcher{
		Cfg:            cfg,
		Handlers:       make(map[string]*api.Handler),
		DockerServices: make(map[string]*service.DockerService),
	}
}

// Init 全局初始化操作
func (c *CoreDispatcher) Init(mirrorsPath string, accelerate bool, isHTTPS bool, listenAddr string) error {
	// 0. 注入命令行参数覆盖
	if mirrorsPath != "" {
		c.Cfg.Relay.Source = mirrorsPath
	}

	// 1. 初始化全局镜源池 (支持远端 URL 或本地 JSON 文件，带自动更新)
	config.InitMirrorPool(c.Cfg.Relay)

	// 2. 遍历所有注册的 Registry 并初始化对应的加速服务
	registries := config.GlobalMirrorPool.GetAllRegistries()
	if len(registries) == 0 {
		registries = []string{"docker.io"}
	}

	regClient := client.NewWithTimeout(30 * time.Second)

	for _, reg := range registries {
		mirrors := config.GlobalMirrorPool.GetMirrors(reg)
		if len(mirrors) == 0 && reg == "docker.io" {
			mirrors = []string{"https://registry-1.docker.io"}
		}

		// 仅支持直接使用 Registry 域名（如 docker.io, ghcr.io）匹配配置文件中的 name
		mCfg := c.Cfg.GetMirrorConfig(reg)
		
		var ds *service.DockerService
		effectiveAccelerate := accelerate && (mCfg != nil && mCfg.Enabled)

		if mCfg != nil && mCfg.Enabled {
			dCfg := &service.DockerConfig{
				Registry:                     reg,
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
			if err == nil {
				c.DockerServices[reg] = ds
			}
		}

		// 实例化 Registry 接入层 (目前所有 Registry 共享一个 Handler 逻辑，由其内部路由)
		// 注意：BaseURL 对非 docker.io 来说是动态的，这里传入 mirrors[0] 仅作为兼容
		mainMirror := "https://" + reg
		if len(mirrors) > 0 {
			mainMirror = mirrors[0]
		}

		handler := api.NewHandler(
			regClient,
			mainMirror,
			effectiveAccelerate,
			ds,
		)
		handler.IsHTTPS = isHTTPS
		c.Handlers[reg] = handler
	}

	// 3. 初始化全局管理模块 Admin (主要关联主 Registry 或所有)
	primaryBase := "https://registry-1.docker.io"
	if mirrors := config.GlobalMirrorPool.GetMirrors("docker.io"); len(mirrors) > 0 {
		primaryBase = mirrors[0]
	}

	c.AdminHandler = server.NewAdminHandler(
		primaryBase,
		listenAddr,
		c.DockerServices,
	)

	return nil
}

// ProbeMirrors 触发所有 Registry 模块的镜源采样探测
func (c *CoreDispatcher) ProbeMirrors() {
	for _, ds := range c.DockerServices {
		go ds.InitialProbe(context.Background())
	}
}

// OnConfigChanged 实现 config.ConfigChangeNotifier：
// 配置热重载后将新的下载策略推送至各 Registry 引擎 (对新任务生效)
func (c *CoreDispatcher) OnConfigChanged(oldConfig, newConfig *config.Config) {
	for reg, ds := range c.DockerServices {
		if ds == nil {
			continue
		}
		ds.UpdateEnginePolicy(newConfig.Download.Engine)
		ulog.Debugf("配置热重载: 新策略已推送至 %s 引擎", reg)
	}
}

// SetupAllRoutes 统筹所有子服务的路由注册
func (c *CoreDispatcher) SetupAllRoutes() http.Handler {
	mux := http.NewServeMux()

	// 使用一个统一的 V2 Handler 逻辑来分发请求
	// 如果有多个 Handler，目前逻辑上它们是相似的，
	// 我们取第一个 Handler (通常是 docker.io) 作为主路由入口，
	// 因为它内部现在需要具备识别路径中 registry 的能力。
	var mainHandler *api.Handler
	if h, ok := c.Handlers["docker.io"]; ok {
		mainHandler = h
	} else {
		for _, h := range c.Handlers {
			mainHandler = h
			break
		}
	}

	if mainHandler != nil {
		// 注入所有 DockerServices 供 Handler 动态选择
		mainHandler.SetDockerServices(c.DockerServices)
		mux.Handle("/v2/", mainHandler.SetupRoutes())
	}

	// 注册全局管理路由 (挂载在根 /)
	if c.AdminHandler != nil {
		mux.Handle("/", c.AdminHandler.SetupAdminRoutes())
	}

	return mux
}
