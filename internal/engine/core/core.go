// core.go 定义了下载引擎的核心接口。

package core

import (
	"context"
	"io"
	"time"

	"github.com/oopsunix/ferry/internal/config"
	"github.com/oopsunix/ferry/internal/engine/model"
	"github.com/oopsunix/ferry/internal/engine/provider"
)

// DownloadEngine 下载引擎核心接口
type DownloadEngine interface {
	// Submit 提交并启动下载任务
	Submit(ctx context.Context, rp provider.ResourceProvider, resourceID string) error

	// DownloadAndStream 提交下载任务并以流式方式输出（适配 Docker Proxy 场景）
	DownloadAndStream(ctx context.Context, rp provider.ResourceProvider, resourceID string, writer io.Writer) error

	// DownloadRangeAndStream 按字节区间（含端点）下载并以流式方式输出
	// 仅调度与传输 [start, end] 覆盖的分片；部分区间不做整包 sha256 校验，也不入 CAS 完成态
	DownloadRangeAndStream(ctx context.Context, rp provider.ResourceProvider, resourceID string, writer io.Writer, start, end int64) error

	// Report 反馈节点实战表现（支持探测结果反馈）
	Report(rp provider.ResourceProvider, url string, bytes int64, duration time.Duration, success bool)

	// ReportWithReason 反馈节点表现并携带归因原因
	ReportWithReason(rp provider.ResourceProvider, url string, bytes int64, duration time.Duration, success bool, reason string)

	// GetStats 获取全局性能统计
	GetStats() map[string]interface{}

	// UpdatePolicy 配置热重载时更新引擎策略 (新任务生效)
	UpdatePolicy(p *config.EnginePolicy)

	// Close 优雅关闭引擎，释放资源
	Close() error
}

// SlicingPolicy 分片策略枚举
type SlicingPolicy int

const (
	PolicyFixed     SlicingPolicy = iota // 固定分片 (Fixed Chunking)
	PolicyAdaptive                       // 自适应分片 (Adaptive Slicing)
)

// SlicingStrategy 分片算法策略接口
type SlicingStrategy interface {
	// CalculateNextRange 获取下一个待下载的范围（拉取式调度关键）
	// metadata: 资源元数据
	// node: 申请任务的节点画像
	CalculateNextRange(metadata *model.ResourceMetadata, node *model.NodePerformance) (*model.DownloadRange, bool)
}
