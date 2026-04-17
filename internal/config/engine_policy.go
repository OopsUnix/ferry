// engine_policy.go 定义了下载引擎的中心化策略对象，用于统一管理所有硬编码参数与配置项。

package config

import "time"

// EnginePolicy 汇总所有下载引擎的运行参数
type EnginePolicy struct {
	Scheduling SchedulingPolicy
	Reputation ReputationPolicy
	Transport  TransportPolicy
	Storage    StoragePolicy
}

// SchedulingPolicy 调度相关参数
type SchedulingPolicy struct {
	MinSliceSize      int64   // 最小分片大小 (默认 1MB)
	MaxSliceSize      int64   // 最大分片大小 (默认 32MB)
	BaseChunkSize     float64 // 动态计算基准大小 (默认 4MB)
	AdaptivityFactor  float64 // 带宽调节因子
	PrefetchThreshold float64 // 预取阈值 (暂时预留)
}

// ReputationPolicy 节点信誉与画像参数
type ReputationPolicy struct {
	DefaultMaxFullSize   int64         // 初始全量下载阈值 (默认 1MB)
	MaxFullSizeLimit     int64         // 最大允许的全量下载阈值 (默认 20MB)
	ConsecutiveFailLimit int           // 判定为 Error/Banned 的连续失败次数 (3次)
	InitialBackoff       time.Duration // 初始退避时间 (单次失败后的冷却时长)
	BackoffBase          float64       // 指数退避基数 (2.0)
	MaxBackoff           time.Duration // 最大冷却时间
	EWMASmoothFactor     float64       // EWMA 平滑因子 (默认 0.7)
}

// TransportPolicy 网络传输相关参数
type TransportPolicy struct {
	MaxConcurrency     int           // 最大并发数
	MaxRetries         int           // 最大重试次数
	RetryDelay         time.Duration // 重试固定延迟
	Timeout            time.Duration // 下载超时时间
	BackoffBase        float64       // 指数退避基数 (2.0)
	HedgeThresholdMult float64       // 对冲触发因子 (1.5 * P95)
	MinHedgeDelay      time.Duration // 最小对冲等待 (3s)
	IdleConnTimeout    time.Duration // 空闲连接超时 (90s)
	MaxIdleConns       int           // 总空闲连接数
	MaxIdleConnsPerHost int          // 每主机空闲连接数
}

// StoragePolicy 存储相关参数
type StoragePolicy struct {
	BitmapAutoSaveInterval time.Duration // 位图落盘间隔
	FilePreallocate        bool          // 是否开启文件预分配
}

// NewEnginePolicy 创建策略对象，并将外部配置文件参数合并进来
func NewEnginePolicy(cfg EngineConfig) *EnginePolicy {
	// 获取全局 download 配置作为基础映射
	globalDownload := GetGlobalConfig().Download

	p := &EnginePolicy{
		Scheduling: SchedulingPolicy{
			MinSliceSize:     4 * 1024 * 1024,
			MaxSliceSize:     512 * 1024 * 1024,
			BaseChunkSize:    16 * 1024 * 1024,
			AdaptivityFactor: 2.0,
		},
		Reputation: ReputationPolicy{
			DefaultMaxFullSize:   1024 * 1024,
			MaxFullSizeLimit:     20 * 1024 * 1024,
			ConsecutiveFailLimit: 3,
			InitialBackoff:       30 * time.Minute, // 单次失败即冷却 30 分钟
			BackoffBase:          2.0,
			MaxBackoff:           24 * time.Hour,   // 最高冷却 24 小时
			EWMASmoothFactor:     0.7,
		},
		Transport: TransportPolicy{
			MaxConcurrency:     cfg.MaxConcurrency,
			MaxRetries:         globalDownload.RetryCount,
			RetryDelay:         time.Duration(globalDownload.RetryDelay) * time.Second,
			Timeout:            time.Duration(globalDownload.Timeout) * time.Second,
			BackoffBase:        2.0,
			HedgeThresholdMult: 1.5,
			MinHedgeDelay:      3 * time.Second,
			IdleConnTimeout:    90 * time.Second,
			MaxIdleConns:       1000,
			MaxIdleConnsPerHost: 10,
		},
		Storage: StoragePolicy{
			BitmapAutoSaveInterval: 5 * time.Second,
			FilePreallocate:        true,
		},
	}

	if cfg.SliceSizeKB > 0 {
		p.Scheduling.MinSliceSize = int64(cfg.SliceSizeKB) * 1024
	}

	return p
}

// GetDefaultPolicy 提供一个不带外部配置的纯默认策略
func GetDefaultPolicy() *EnginePolicy {
	return NewEnginePolicy(EngineConfig{MaxConcurrency: 20, SliceSizeKB: 4096})
}
