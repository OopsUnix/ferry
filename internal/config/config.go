package config

import (
	"fmt"
	"strings"

	"github.com/spf13/viper"
)

// Config 应用程序配置结构体
type Config struct {
	// 服务器配置
	Server ServerConfig `mapstructure:"server" yaml:"server" json:"server"`

	// 日志配置
	Log LogConfig `mapstructure:"log" yaml:"log" json:"log"`

	// 下载配置
	Download DownloadConfig `mapstructure:"download" yaml:"download" json:"download"`

	// 中继加速全局配置与策略
	Relay RelayBlock `mapstructure:"relay" yaml:"relay" json:"relay"`
}

// ServerConfig 服务器配置
type ServerConfig struct {
	Host string `mapstructure:"host" yaml:"host" json:"host"`
	Port int    `mapstructure:"port" yaml:"port" json:"port"`
	// UIHTTPPort 可选的明文 HTTP Web 访问端口: 局域网内免证书直接用 http://IP:端口 打开 Web 页面;
	// 0 表示禁用 (默认)。仅 HTTPS 模式下生效, Registry API 仍以主端口 TLS 为准。
	UIHTTPPort int    `mapstructure:"ui_http_port" yaml:"ui_http_port" json:"ui_http_port"`
	Domain     string `mapstructure:"domain" yaml:"domain" json:"domain"`
	CertDir    string `mapstructure:"cert_dir" yaml:"cert_dir" json:"cert_dir"`
	CertFile   string `mapstructure:"cert_file" yaml:"cert_file" json:"cert_file"`
	KeyFile    string `mapstructure:"key_file" yaml:"key_file" json:"key_file"`
}

// LogConfig 日志配置
type LogConfig struct {
	Level string `mapstructure:"level" yaml:"level" json:"level"`
	File  string `mapstructure:"file" yaml:"file" json:"file"`
}

// DownloadConfig 下载配置
type DownloadConfig struct {
	Timeout    int          `mapstructure:"timeout" yaml:"timeout" json:"timeout"`
	RetryCount int          `mapstructure:"retry_count" yaml:"retry_count" json:"retry_count"`
	RetryDelay int          `mapstructure:"retry_delay" yaml:"retry_delay" json:"retry_delay"`
	Cache      CacheConfig  `mapstructure:"cache" yaml:"cache" json:"cache"`
	Engine     EngineConfig `mapstructure:"engine" yaml:"engine" json:"engine"`
}

// CacheConfig 缓存配置
type CacheConfig struct {
	Enabled    bool   `mapstructure:"enabled" yaml:"enabled" json:"enabled"`
	Dir        string `mapstructure:"dir" yaml:"dir" json:"dir"`
	MaxSizeGB  int    `mapstructure:"max_size_gb" yaml:"max_size_gb" json:"max_size_gb"`
	LRUEnabled bool   `mapstructure:"lru_enabled" yaml:"lru_enabled" json:"lru_enabled"`
}

// EngineConfig 通用下载引擎配置
type EngineConfig struct {
	MaxConcurrency int `mapstructure:"max_concurrency" yaml:"max_concurrency" json:"max_concurrency"`
	SliceSizeKB    int `mapstructure:"slice_size_kb" yaml:"slice_size_kb" json:"slice_size_kb"`
}

// RelayBlock 中继加速配置块
type RelayBlock struct {
	Source         string         `mapstructure:"source" yaml:"source" json:"source"`
	UpdateInterval int            `mapstructure:"update_interval" yaml:"update_interval" json:"update_interval"`
	Mirror         []MirrorConfig `mapstructure:"mirror" yaml:"mirror" json:"mirror"`
}

// MirrorConfig 针对特定服务的加速策略配置
type MirrorConfig struct {
	Name                         string `mapstructure:"name" yaml:"name" json:"name"`
	Enabled                      bool   `mapstructure:"enabled" yaml:"enabled" json:"enabled"`
	ChunkSize                    int64  `mapstructure:"chunk_size" yaml:"chunk_size" json:"chunk_size"`
	Concurrency                  int    `mapstructure:"concurrency" yaml:"concurrency" json:"concurrency"`
	SentinelImage                string `mapstructure:"sentinel_image" yaml:"sentinel_image" json:"sentinel_image"`
	InitialProbeDisabledDuration int    `mapstructure:"initial_probe_disabled_duration" yaml:"initial_probe_disabled_duration" json:"initial_probe_disabled_duration"`
}

// DefaultConfigTemplate 带中文注释的配置文件模板
const DefaultConfigTemplate = `server:
    host: 0.0.0.0
    port: 8080
    domain: ""
    cert_dir: ./cert
    cert_file: server.crt
    key_file: server.key
log:
    level: info                                # 日志级别：TRACE/DEBUG/INFO/WARNING/ERROR
    file: /data/hubp.log                       # 日志文件路径
download:
    timeout: 30                                # 下载超时时间 (秒)
    retry_count: 3                             # 下载重试次数
    retry_delay: 1                             # 重试延迟 (秒)
    cache:
        enabled: true
        dir: ./cache                           # 缓存目录路径
        max_size_gb: 10                        # 缓存最大容量（GB）
        lru_enabled: true                      # LRU 缓存淘汰，达到上限时自动清理久未使用缓存
    engine:
        max_concurrency: 200                   # 全局最大并发下载数
        slice_size_kb: 4096                    # 调度位图精度 (KB)
relay:
    source: ""                                 # 镜像源文件路径 (本地路径或远程URL)，留空使用默认远端源
    update_interval: 72                        # 远端镜像源更新间隔 (小时)，默认3天
    mirror:
      - name: docker.io
        enabled: true  
        chunk_size: 0                          # 每个分片大小（字节），≤0 表示启用自适应分片
        concurrency: 50                        # 并行下载线程数
        sentinel_image: library/nginx:alpine   # 初始镜源画像探测镜像
        initial_probe_disabled_duration: 24    # 镜源出错熔断时间 (小时)
      - name: ghcr.io
        enabled: true  
        chunk_size: 0                          # 每个分片大小（字节），≤0 表示启用自适应分片
        concurrency: 50                        # 并行下载线程数
        sentinel_image: fatedier/frpc:v0.67.0  # 初始镜源画像探测镜像
        initial_probe_disabled_duration: 24    # 镜源出错熔断时间 (小时)
`

// DefaultConfig 返回默认配置对象 (供代码内部缺省使用)
func DefaultConfig() *Config {
	return &Config{
		Server: ServerConfig{
			Host:     "0.0.0.0",
			Port:     8080,
			CertDir:  "./cert",
			CertFile: "server.crt",
			KeyFile:  "server.key",
		},
		Log: LogConfig{
			Level: "info",
			File:  "/data/hubp.log",
		},
		Download: DownloadConfig{
			Timeout:    30,
			RetryCount: 3,
			RetryDelay: 1,
			Cache: CacheConfig{
				Enabled:    true,
				Dir:        "./cache",
				MaxSizeGB:  10,
				LRUEnabled: true,
			},
			Engine: EngineConfig{
				MaxConcurrency: 200,
				SliceSizeKB:    4096,
			},
		},
		Relay: RelayBlock{
			Source:         "",
			UpdateInterval: 72,
			Mirror: []MirrorConfig{
				{
					Name:                         "docker.io",
					Enabled:                      true,
					ChunkSize:                    0,
					Concurrency:                  50,
					SentinelImage:                "library/nginx:alpine",
					InitialProbeDisabledDuration: 24,
				},
				{
					Name:                         "ghcr.io",
					Enabled:                      true,
					ChunkSize:                    0,
					Concurrency:                  50,
					SentinelImage:                "fatedier/frpc:v0.67.0",
					InitialProbeDisabledDuration: 24,
				},
			},
		},
	}
}

// Load 加载配置
func Load(configPath string) (*Config, error) {
	config := DefaultConfig()
	v := viper.New()

	if configPath != "" {
		v.SetConfigFile(configPath)
	} else {
		v.SetConfigName("config")
		v.SetConfigType("yaml")
		v.AddConfigPath(".")
	}

	v.SetEnvPrefix("HUBP")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	bindEnvVars(v)

	if err := v.ReadInConfig(); err != nil {
		if _, ok := err.(viper.ConfigFileNotFoundError); !ok {
			return nil, fmt.Errorf("读取配置文件失败: %w", err)
		}
	}

	if err := v.Unmarshal(config); err != nil {
		return nil, fmt.Errorf("解析配置失败: %w", err)
	}

	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("配置验证失败: %w", err)
	}

	return config, nil
}

func bindEnvVars(v *viper.Viper) {
	v.BindEnv("server.host", "HUBP_SERVER_HOST")
	v.BindEnv("server.port", "HUBP_SERVER_PORT")
	v.BindEnv("server.domain", "HUBP_SERVER_DOMAIN")
	v.BindEnv("log.level", "HUBP_LOG_LEVEL")
	v.BindEnv("download.timeout", "HUBP_DOWNLOAD_TIMEOUT")
	v.BindEnv("download.cache.dir", "HUBP_DOWNLOAD_CACHE_DIR")
	v.BindEnv("download.cache.max_size_gb", "HUBP_DOWNLOAD_CACHE_MAX_SIZE_GB")
	v.BindEnv("download.engine.max_concurrency", "HUBP_DOWNLOAD_ENGINE_MAX_CONCURRENCY")
}

// Validate 验证配置
func (c *Config) Validate() error {
	if c.Server.Port < 1024 || c.Server.Port > 65535 {
		return fmt.Errorf("无效的服务器端口: %d (允许范围 1024-65535)", c.Server.Port)
	}

	if c.Server.UIHTTPPort > 0 &&
		(c.Server.UIHTTPPort < 1024 || c.Server.UIHTTPPort > 65535 || c.Server.UIHTTPPort == c.Server.Port) {
		return fmt.Errorf("无效的 UI HTTP 端口: %d (允许范围 1024-65535, 且不能与主端口相同)", c.Server.UIHTTPPort)
	}

	if c.Download.Timeout < 5 || c.Download.Timeout > 300 {
		return fmt.Errorf("无效的下载超时时间: %ds (允许范围 5-300 秒)", c.Download.Timeout)
	}

	if c.Download.RetryCount < 0 || c.Download.RetryCount > 10 {
		return fmt.Errorf("无效的重试次数: %d (允许范围 0-10)", c.Download.RetryCount)
	}

	if c.Download.Engine.MaxConcurrency <= 0 {
		return fmt.Errorf("最大并发数必须大于0")
	}

	// 调度位图分片大小允许范围 256KB - 100MB (决定调度与对冲粒度)
	if kb := c.Download.Engine.SliceSizeKB; kb != 0 && (kb < 256 || kb > 102400) {
		return fmt.Errorf("无效的调度分片大小: %dKB (允许范围 256KB-100MB)", kb)
	}

	// 各镜像源固定分片大小: 0 表示自适应，否则必须在 1MB - 100MB 之间
	const minChunk, maxChunk = int64(1024 * 1024), int64(100 * 1024 * 1024)
	for _, m := range c.Relay.Mirror {
		if m.ChunkSize != 0 && (m.ChunkSize < minChunk || m.ChunkSize > maxChunk) {
			return fmt.Errorf("镜像源 %s 的分片大小无效: %d (0 表示自适应，或允许范围 1MB-100MB)", m.Name, m.ChunkSize)
		}
	}

	totalMirrorConcurrency := 0
	for _, m := range c.Relay.Mirror {
		if m.Enabled {
			totalMirrorConcurrency += m.Concurrency
		}
	}

	if totalMirrorConcurrency > c.Download.Engine.MaxConcurrency {
		return fmt.Errorf("各模块并发数之和 (%d) 不得超过全局最大并发数 (%d)",
			totalMirrorConcurrency, c.Download.Engine.MaxConcurrency)
	}

	return nil
}

// GetCacheSizeInBytes 获取缓存大小（字节）
func (c *Config) GetCacheSizeInBytes() int64 {
	return int64(c.Download.Cache.MaxSizeGB) * 1024 * 1024 * 1024
}

// GetSliceSizeInBytes 获取调度位图分片大小（字节）
func (c *Config) GetSliceSizeInBytes() int64 {
	return int64(c.Download.Engine.SliceSizeKB) * 1024
}

// GetDownloadTimeout 获取下载超时时间
func (c *Config) GetDownloadTimeout() int {
	return c.Download.Timeout
}

func (c *Config) GetMirrorConfig(name string) *MirrorConfig {
	for i := range c.Relay.Mirror {
		if c.Relay.Mirror[i].Name == name {
			return &c.Relay.Mirror[i]
		}
	}
	return nil
}
