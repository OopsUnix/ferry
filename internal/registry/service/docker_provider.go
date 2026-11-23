// docker_provider.go 实现了通用引擎的 ResourceProvider 接口，用于适配 Docker Registry 协议。

package service

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/oopsunix/ferry/internal/engine/model"
	"github.com/oopsunix/ferry/internal/engine/scheduler"
	"github.com/oopsunix/ferry/internal/registry/client"
	ulog "github.com/oopsunix/ferry/internal/utils"
)

// DockerResourceProvider 适配 Docker 镜像协议
type DockerResourceProvider struct {
	client         *client.Client
	connectionPool *MirrorConnectionPool
	mirrors        []string
	repository     string                     // 每个资源通常关联一个 repository
	registry       string                     // 所属 Registry 域名 (如 docker.io, ghcr.io)
	rep            *scheduler.ReputationStore // 节点健康画像 (可为 nil)
}

func NewDockerResourceProvider(c *client.Client, cp *MirrorConnectionPool, mirrors []string, repo string, registry string, rep *scheduler.ReputationStore) *DockerResourceProvider {
	return &DockerResourceProvider{
		client:         c,
		connectionPool: cp,
		mirrors:        mirrors,
		repository:     repo,
		registry:       registry,
		rep:            rep,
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
// 选路策略: 借助信誉库对镜像排序 (未冷却/最近成功优先), 避免在已知坏源上
// 逐个支付超时代价 (这是大 Blob 启动延迟的主要来源);
// 探测结果同步回写信誉库, 使后续 Range 调度与元数据探测共同受益。
func (p *DockerResourceProvider) GetMetadata(ctx context.Context, digest string) (*model.ResourceMetadata, error) {
	// 尝试从镜源获取 Blob 大小
	var size int64
	var err error

	candidates := p.mirrors
	if p.rep != nil {
		candidates = p.rep.OrderMirrors(p.mirrors)
	}

	// 遍历镜源尝试获取 HEAD 信息以获取大小
	for _, m := range candidates {
		size, err = p.getBlobSize(ctx, m, p.repository, digest)
		if err == nil && size > 0 {
			if p.rep != nil {
				p.rep.MarkSuccess(m)
			}
			break
		}
		// 404/405 属于资源暂缺 (如懒加载镜像源) 或方法不支持, 不代表源站不可用, 不计入健康惩罚
		if err != nil && isHardProbeFailure(err) && p.rep != nil {
			p.rep.ReportWithReason(p.GetModule(), m, 0, 0, false, classifyProbeFailure(err))
		}
	}

	if err != nil || size <= 0 {
		return nil, fmt.Errorf("failed to get blob size from any mirror: %w", err)
	}

	// 元数据获取成功后，异步为新 scope 并行预热各镜像源 Token:
	// Docker Bearer Token 按 (源, scope) 绑定，新仓库首次拉取时逐源取 Token
	// 会形成串行等待链 (每源一次网络往返，坏源还要吃满超时)。这里并行预热，
	// 让首个分片调度时令牌已就绪。
	go p.warmTokens(ctx)

	return &model.ResourceMetadata{
		ID:           digest,
		Size:         size,
		Checksum:     digest, // Docker Digest 本身就是校验和 (sha256:...)
		SupportRange: true,   // 默认镜像仓库支持 Range
	}, nil
}

// warmTokens 并行为各镜像源预热当前仓库 scope 的拉取令牌 (有界并发，忽略失败:
// 失败源由认证冷却机制快速出局，不阻塞主流程)
func (p *DockerResourceProvider) warmTokens(ctx context.Context) {
	if len(p.mirrors) == 0 {
		return
	}

	warmCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	scope := "repository:" + strings.TrimLeft(p.repository, "/") + ":pull"
	sem := make(chan struct{}, 8) // 有界并发，防止令牌请求风暴
	var wg sync.WaitGroup

	for _, m := range p.mirrors {
		if p.rep != nil && p.rep.IsCoolingDown(m) {
			continue // 冷却中的源跳过预热
		}
		wg.Add(1)
		go func(mirror string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			if _, err := p.client.EnsureToken(warmCtx, mirror, p.repository, scope); err != nil {
				ulog.Debugf("Token 预热未成功 (%s): %v", mirror, err)
			}
		}(m)
	}
	wg.Wait()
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

// isHardProbeFailure 判断元数据探测失败是否为源站健康问题 (非 404 类资源缺失)
func isHardProbeFailure(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return !strings.Contains(msg, "status code: 404") && !strings.Contains(msg, "status code: 405")
}

// classifyProbeFailure 将探测失败归因为调度器可识别的原因
func classifyProbeFailure(err error) string {
	msg := err.Error()
	switch {
	case strings.Contains(msg, "x509"), strings.Contains(msg, "certificate"),
		strings.Contains(msg, "no such host"), strings.Contains(msg, "connection refused"):
		return scheduler.ReasonUnavailable
	case strings.Contains(msg, "status code: 401"), strings.Contains(msg, "status code: 403"):
		return scheduler.ReasonAuthDenied
	case strings.Contains(msg, "429"):
		return scheduler.ReasonRateLimit
	case strings.Contains(msg, "timeout"), strings.Contains(msg, "deadline"):
		return scheduler.ReasonTimeout
	default:
		return scheduler.ReasonNone
	}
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
