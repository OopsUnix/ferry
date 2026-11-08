// provider.go 定义了资源提供者接口，是具体业务模块接入通用引擎的适配层。

package provider

import (
	"context"
	"net/http"

	"github.com/oopsunix/ferry/internal/engine/model"
)

// ResourceProvider 资源提供者接口
// 业务模块（如 Docker, GitHub, HuggingFace）需实现该接口。
type ResourceProvider interface {
	// GetModule 获取模块名称 (如 docker, github)
	GetModule() string

	// GetMetadata 获取资源的元数据
	GetMetadata(ctx context.Context, id string) (*model.ResourceMetadata, error)

	// GetNodes 获取该资源的可用下载节点列表
	GetNodes(ctx context.Context, id string) ([]string, error)

	// PrepareRequest 为特定节点构造下载请求（注入 Auth, Header 等）
	PrepareRequest(ctx context.Context, req *http.Request, node string, resourceID string) error

	// OnCompleted 任务完成回调
	OnCompleted(ctx context.Context, id string, localPath string) error
}
