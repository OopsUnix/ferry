// docker_provider.go 实现了通用引擎的 ResourceProvider 接口，用于适配 Docker Registry 协议。

package service

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"github.com/oopsunix/ferry/internal/engine/model"
	"github.com/oopsunix/ferry/internal/registry/client"
	ulog "github.com/oopsunix/ferry/internal/utils"
)

// DockerResourceProvider 适配 Docker 镜像协议
type DockerResourceProvider struct {
	client         *client.Client
	connectionPool *MirrorConnectionPool
	mirrors        []string
	repository     string // 每个资源通常关联一个 repository
	registry       string // 所属 Registry 域名 (如 docker.io, ghcr.io)
}

func NewDockerResourceProvider(c *client.Client, cp *MirrorConnectionPool, mirrors []string, repo string, registry string) *DockerResourceProvider {
	return &DockerResourceProvider{
		client:         c,
		connectionPool: cp,
		mirrors:        mirrors,
		repository:     repo,
		registry:       registry,
	}
}

// GetModule 返回模块名称
func (p *DockerResourceProvider) GetModule() string {
	if p.registry != "" {
		return p.registry
	}
	return "docker"
}

// GetMetadata 获取 Blob 元数据
func (p *DockerResourceProvider) GetMetadata(ctx context.Context, digest string) (*model.ResourceMetadata, error) {
	// 尝试从镜源获取 Blob 大小
	var size int64
	var err error

	// 遍历镜源尝试获取 HEAD 信息以获取大小
	for _, m := range p.mirrors {
		size, err = p.getBlobSize(ctx, m, p.repository, digest)
		if err == nil && size > 0 {
			break
		}
	}

	if err != nil || size <= 0 {
		return nil, fmt.Errorf("failed to get blob size from any mirror: %w", err)
	}

	return &model.ResourceMetadata{
		ID:           digest,
		Size:         size,
		Checksum:     digest, // Docker Digest 本身就是校验和 (sha256:...)
		SupportRange: true,   // 默认镜像仓库支持 Range
	}, nil
}

// getBlobSize 通过特定镜源的客户端执行 HEAD 请求获取 Blob 大小
func (p *DockerResourceProvider) getBlobSize(ctx context.Context, mirrorURL, repository, digest string) (int64, error) {
	c, err := p.connectionPool.GetClient(mirrorURL)
	if err != nil {
		return 0, err
	}

	// 直接调用并发安全的客户端执行 HEAD 操作
	resp, err := c.HeadBlob(ctx, mirrorURL, repository, digest)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("invalid status code: %d", resp.StatusCode)
	}

	var size int64
	if _, err := fmt.Sscanf(resp.Header.Get("Content-Length"), "%d", &size); err != nil {
		return 0, fmt.Errorf("failed to parse Content-Length: %w", err)
	}
	return size, nil
}

// GetNodes 获取可用镜源列表
func (p *DockerResourceProvider) GetNodes(ctx context.Context, id string) ([]string, error) {
	return p.mirrors, nil
}

// PrepareRequest 为特定镜源请求注入 Auth Token
func (p *DockerResourceProvider) PrepareRequest(ctx context.Context, req *http.Request, node string, resourceID string) error {
	// 1. 确保 Token 已就绪
	token, err := p.client.EnsureToken(ctx, node, p.repository, "repository:"+strings.TrimLeft(p.repository, "/")+":pull")
	if err != nil {
		return fmt.Errorf("auth failure on %s: %w", node, err)
	}

	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	// 2. 构造正确的镜像仓库 Blob URL
	// 引擎传入的 node 可能是基础域名，我们需要补全 V2 路径
	// 如果 node 已经是完整 URL，则无需处理，否则在此处重写 req.URL
	if !strings.Contains(req.URL.Path, "/v2/") {
		req.URL.Path = fmt.Sprintf("/v2/%s/blobs/%s", strings.TrimLeft(p.repository, "/"), resourceID)
	}

	return nil
}

// OnCompleted 下载完成回调
func (p *DockerResourceProvider) OnCompleted(ctx context.Context, id string, localPath string) error {
	ulog.Debugf("Docker Blob 下载完成并已接入引擎缓存: %s", id[:12])
	return nil
}
