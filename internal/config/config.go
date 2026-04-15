package config

import (
	"fmt"
	"os"
	"path/filepath"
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
	
	// Docker Hub镜源配置
	HubMirror HubMirrorConfig `mapstructure:"hub_mirror" yaml:"hub_mirror" json:"hub_mirror"`
}

// ServerConfig 服务器配置
type ServerConfig struct {
	// 监听地址
	Host string `mapstructure:"host" yaml:"host" json:"host"`
	
	// 监听端口
	Port int `mapstructure:"port" yaml:"port" json:"port"`

	// 服务域名
	Domain string `mapstructure:"domain" yaml:"domain" json:"domain"`

	// 证书目录
	CertDir string `mapstructure:"cert_dir" yaml:"cert_dir" json:"cert_dir"`

	// 证书文件路径
	CertFile string `mapstructure:"cert_file" yaml:"cert_file" json:"cert_file"`

	// 私钥文件路径
	KeyFile string `mapstructure:"key_file" yaml:"key_file" json:"key_file"`
}

// LogConfig 日志配置
type LogConfig struct {
	// 日志等级: trace, debug, info, warn, error, fatal, panic
	Level string `mapstructure:"level" yaml:"level" json:"level"`
	
	// 日志输出文件路径，空则输出到控制台
	File string `mapstructure:"file" yaml:"file" json:"file"`
}

// DownloadConfig 下载配置
type DownloadConfig struct {
	// 默认分片大小 (MB)
	Chunk int `mapstructure:"chunk" yaml:"chunk" json:"chunk"`
	
	// 下载超时时间 (秒)
	Timeout int `mapstructure:"timeout" yaml:"timeout" json:"timeout"`
	
	// 下载重试次数
	RetryCount int `mapstructure:"retry_count" yaml:"retry_count" json:"retry_count"`
	
	// 重试延迟 (秒)
	RetryDelay int `mapstructure:"retry_delay" yaml:"retry_delay" json:"retry_delay"`
	
	// 缓存配置
	Cache CacheConfig `mapstructure:"cache" yaml:"cache" json:"cache"`
}

// CacheConfig 缓存配置
type CacheConfig struct {
	// 是否启用缓存
	Enabled bool `mapstructure:"enabled" yaml:"enabled" json:"enabled"`
	
	// 缓存目录
	Dir string `mapstructure:"dir" yaml:"dir" json:"dir"`
	
	// 目录最大缓存大小 (MB)
	MaxSize int `mapstructure:"max_size" yaml:"max_size" json:"max_size"`
	
	// 缓存过期时间 (秒)
	TTL int `mapstructure:"ttl" yaml:"ttl" json:"ttl"`
}

// HubMirrorConfig Docker Hub镜源配置
type HubMirrorConfig struct {
	// 是否启用镜源
	Enabled bool `mapstructure:"enabled" yaml:"enabled" json:"enabled"`
	
	// 每个镜像的最大并发连接数
	MaxConnPerMirror int `mapstructure:"max_conn_per_mirror" yaml:"max_conn_per_mirror" json:"max_conn_per_mirror"`
	
	// 健康检查间隔 (秒)
	HealthCheckInterval int `mapstructure:"health_check_interval" yaml:"health_check_interval" json:"health_check_interval"`

	// 哨兵探测镜像 (例如 library/alpine:latest)
	SentinelImage string `mapstructure:"sentinel_image" yaml:"sentinel_image" json:"sentinel_image"`

	// 初始探测失败后的屏蔽时间 (小时)
	InitialProbeDisabledDuration int `mapstructure:"initial_probe_disabled_duration" yaml:"initial_probe_disabled_duration" json:"initial_probe_disabled_duration"`
}

// DefaultConfig 返回默认配置
func DefaultConfig() *Config {
	return &Config{
		Server: ServerConfig{
			Host:    "0.0.0.0",
			Port:    8080,
			CertDir:  "./cert",
			CertFile: "server.crt",
			KeyFile:  "server.key",
		},
		Log: LogConfig{
			Level: "info",
			File:  "",
		},
		Download: DownloadConfig{
			Chunk:      4, // 优化为4MB，与代码常量保持一致
			Timeout:    30,
			RetryCount: 3,
			RetryDelay: 1,
			Cache: CacheConfig{
				Enabled: true,
				Dir:     "./cache",
				MaxSize: 100,
				TTL:     86400,
			},
		},
		HubMirror: HubMirrorConfig{
			Enabled:                      true,
			MaxConnPerMirror:             4,
			HealthCheckInterval:          300,
			SentinelImage:                "library/alpine:latest",
			InitialProbeDisabledDuration: 24,
		},
	}
}

// Load 加载配置
// 支持配置文件和环境变量
// 优先级: 环境变量 > 配置文件 > 默认值
func Load(configPath string) (*Config, error) {
	// 设置默认值
	config := DefaultConfig()
	
	// 初始化viper
	v := viper.New()
	
	// 设置配置文件搜索路径
	if configPath != "" {
		v.SetConfigFile(configPath)
	} else {
		// 默认搜索路径
		v.SetConfigName("config")
		v.SetConfigType("yaml")
		v.AddConfigPath(".")
		v.AddConfigPath("./config")
		v.AddConfigPath("/etc/hubps")
		
		// 用户目录
		if homeDir, err := os.UserHomeDir(); err == nil {
			v.AddConfigPath(filepath.Join(homeDir, ".hubps"))
		}
	}
	
	// 设置环境变量前缀
	v.SetEnvPrefix("HUBPS")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()
	
	// 绑定环境变量
	bindEnvVars(v)
	
	// 读取配置文件
	if err := v.ReadInConfig(); err != nil {
		if _, ok := err.(viper.ConfigFileNotFoundError); !ok {
			return nil, fmt.Errorf("读取配置文件失败: %w", err)
		}
		// 配置文件不存在时使用默认配置
	}
	
	// 解析配置到结构体
	if err := v.Unmarshal(config); err != nil {
		return nil, fmt.Errorf("解析配置失败: %w", err)
	}
	
	// 验证配置
	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("配置验证失败: %w", err)
	}
	
	return config, nil
}
// bindEnvVars 绑定环境变量
func bindEnvVars(v *viper.Viper) {
	// 服务器配置
	v.BindEnv("server.host", "HUBPS_SERVER_HOST")
	v.BindEnv("server.port", "HUBPS_SERVER_PORT")
	v.BindEnv("server.domain", "HUBPS_SERVER_DOMAIN")
	v.BindEnv("server.cert_dir", "HUBPS_SERVER_CERT_DIR")
	v.BindEnv("server.cert_file", "HUBPS_SERVER_CERT_FILE")
	v.BindEnv("server.key_file", "HUBPS_SERVER_KEY_FILE")

	// 日志配置
	v.BindEnv("log.level", "HUBPS_LOG_LEVEL")
	v.BindEnv("log.file", "HUBPS_LOG_FILE")
	
	// 下载配置
	v.BindEnv("download.chunk", "HUBPS_DOWNLOAD_CHUNK")
	v.BindEnv("download.timeout", "HUBPS_DOWNLOAD_TIMEOUT")
	v.BindEnv("download.retry_count", "HUBPS_DOWNLOAD_RETRY_COUNT")
	
	// 缓存配置
	v.BindEnv("download.cache.enabled", "HUBPS_DOWNLOAD_CACHE_ENABLED")
	v.BindEnv("download.cache.dir", "HUBPS_DOWNLOAD_CACHE_DIR")
	v.BindEnv("download.cache.max_size", "HUBPS_DOWNLOAD_CACHE_MAX_SIZE")
	v.BindEnv("download.cache.ttl", "HUBPS_DOWNLOAD_CACHE_TTL")
	
	// 镜源配置
	v.BindEnv("hub_mirror.enabled", "HUBPS_HUB_MIRROR_ENABLED")
	v.BindEnv("hub_mirror.max_conn_per_mirror", "HUBPS_HUB_MIRROR_MAX_CONN_PER_MIRROR")
	v.BindEnv("hub_mirror.health_check_interval", "HUBPS_HUB_MIRROR_HEALTH_CHECK_INTERVAL")
	v.BindEnv("hub_mirror.sentinel_image", "HUBPS_SENTINEL_IMAGE")
	v.BindEnv("hub_mirror.initial_probe_disabled_duration", "HUBPS_INITIAL_PROBE_DISABLED_DURATION")
}

// Validate 验证配置
func (c *Config) Validate() error {
	// 验证服务器配置
	if c.Server.Port <= 0 || c.Server.Port > 65535 {
		return fmt.Errorf("无效的服务器端口: %d", c.Server.Port)
	}
	
	// 验证日志配置
	validLevels := []string{"trace", "debug", "info", "warn", "error", "fatal", "panic"}
	if !contains(validLevels, c.Log.Level) {
		return fmt.Errorf("无效的日志等级: %s", c.Log.Level)
	}
	
	// 验证下载配置
	if c.Download.Chunk <= 0 {
		return fmt.Errorf("分片大小必须大于0: %d", c.Download.Chunk)
	}
	if c.Download.Timeout <= 0 {
		return fmt.Errorf("超时时间必须大于0: %d", c.Download.Timeout)
	}
	if c.Download.RetryCount < 0 {
		return fmt.Errorf("重试次数不能为负数: %d", c.Download.RetryCount)
	}
	
	// 验证缓存配置
	if c.Download.Cache.Enabled {
		if c.Download.Cache.Dir == "" {
			return fmt.Errorf("启用缓存时必须指定缓存目录")
		}
		if c.Download.Cache.MaxSize <= 0 {
			return fmt.Errorf("缓存大小必须大于0: %d", c.Download.Cache.MaxSize)
		}
		if c.Download.Cache.TTL <= 0 {
			return fmt.Errorf("缓存TTL必须大于0: %d", c.Download.Cache.TTL)
		}
	}
	
	// 验证镜源配置
	if c.HubMirror.Enabled {
		if c.HubMirror.MaxConnPerMirror <= 0 {
			return fmt.Errorf("每个镜像的最大连接数必须大于0: %d", c.HubMirror.MaxConnPerMirror)
		}
		if c.HubMirror.HealthCheckInterval <= 0 {
			return fmt.Errorf("健康检查间隔必须大于0: %d", c.HubMirror.HealthCheckInterval)
		}
	}
	
	return nil
}

// GetChunkSizeInBytes 获取分片大小（字节）
func (c *Config) GetChunkSizeInBytes() int64 {
	return int64(c.Download.Chunk) * 1024 * 1024
}

// GetCacheSizeInBytes 获取缓存大小（字节）
func (c *Config) GetCacheSizeInBytes() int64 {
	return int64(c.Download.Cache.MaxSize) * 1024 * 1024
}

// contains 检查切片是否包含指定元素
func contains(slice []string, item string) bool {
	for _, s := range slice {
		if s == item {
			return true
		}
	}
	return false
}