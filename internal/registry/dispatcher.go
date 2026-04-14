// Package registry 提供了 Docker 镜像仓库加速的核心实现。
// dispatcher.go 负责 registry 模块的二级调度，协调 API、Client 和 Service 子模块。

package registry

import (
	"context"
	"net/http"
	"time"

	"docker-relay-service/internal/config"
	"docker-relay-service/internal/monitoring"
	"docker-relay-service/internal/registry/api"
	"docker-relay-service/internal/registry/client"
	"docker-relay-service/internal/registry/service"
	ulog "docker-relay-service/internal/utils"
)

// RegistryDispatcher Docker 镜像加速二级调度器
type RegistryDispatcher struct {
	cfg            *config.Config
	stats          *monitoring.StatsCollector
	serviceHandler *api.Handler
}

func NewRegistryDispatcher(cfg *config.Config, stats *monitoring.StatsCollector) *RegistryDispatcher {
	return &RegistryDispatcher{cfg: cfg, stats: stats}
}

// Init 初始化 Registry 加速服务
func (d *RegistryDispatcher) Init(mirrorsPath string, accelerate bool, isHTTPS bool) error {
	if d.cfg.HubMirror.Enabled {
		config.InitMirrorPool(&d.cfg.HubMirror)
	}
	mirrors, _ := config.LoadMirrors(mirrorsPath)
	if len(mirrors) == 0 { mirrors = []string{"https://registry-1.docker.io"} }
	
	ulog.Infof("Registry 模块初始化: mirrors=%d", len(mirrors))

	c := client.NewWithTimeout(30 * time.Second)
	d.serviceHandler = api.NewHandler(c, mirrors[0], d.stats, accelerate, d.cfg.HubMirror.MaxConnPerMirror, d.cfg.GetChunkSizeInBytes())
	d.serviceHandler.IsHTTPS = isHTTPS

	return nil
}

func (d *RegistryDispatcher) GetMultiMirrorService() *service.MultiMirrorService {
	if d.serviceHandler != nil { return d.serviceHandler.GetMultiMirrorService() }
	return nil
}

func (d *RegistryDispatcher) GetBaseMirror() string {
	if d.serviceHandler != nil { return d.serviceHandler.BaseURL }
	return "https://registry-1.docker.io"
}

func (d *RegistryDispatcher) ProbeMirrors(workers int) {
	svc := d.GetMultiMirrorService()
	if svc != nil { svc.InitialProbe(context.Background(), workers) }
}

func (d *RegistryDispatcher) SetupRoutes(mux *http.ServeMux) {
	if d.serviceHandler != nil { mux.Handle("/v2/", d.serviceHandler.SetupRoutes()) }
}
