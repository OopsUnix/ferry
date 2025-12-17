package config

import (
	"fmt"
	"sync"
)

var (
	// 全局配置实例
	globalConfig *Config
	// 配置加载锁
	configMutex sync.RWMutex
	// 配置是否已初始化
	initialized bool
)

// Manager 配置管理器
type Manager struct {
	config *Config
	mutex  sync.RWMutex
}

// NewManager 创建配置管理器
func NewManager(configPath string) (*Manager, error) {
	config, err := Load(configPath)
	if err != nil {
		return nil, err
	}
	
	return &Manager{
		config: config,
	}, nil
}

// GetConfig 获取配置
func (m *Manager) GetConfig() *Config {
	m.mutex.RLock()
	defer m.mutex.RUnlock()
	return m.config
}

// ReloadConfig 重新加载配置
func (m *Manager) ReloadConfig(configPath string) error {
	newConfig, err := Load(configPath)
	if err != nil {
		return err
	}
	
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.config = newConfig
	
	return nil
}

// InitGlobalConfig 初始化全局配置
func InitGlobalConfig(configPath string) error {
	configMutex.Lock()
	defer configMutex.Unlock()
	
	if initialized {
		return fmt.Errorf("全局配置已经初始化")
	}
	
	config, err := Load(configPath)
	if err != nil {
		return fmt.Errorf("初始化全局配置失败: %w", err)
	}
	
	globalConfig = config
	initialized = true
	
	return nil
}

// GetGlobalConfig 获取全局配置
func GetGlobalConfig() *Config {
	configMutex.RLock()
	defer configMutex.RUnlock()
	
	if !initialized {
		// 如果未初始化，返回默认配置
		return DefaultConfig()
	}
	
	return globalConfig
}

// ReloadGlobalConfig 重新加载全局配置
func ReloadGlobalConfig(configPath string) error {
	configMutex.Lock()
	defer configMutex.Unlock()
	
	config, err := Load(configPath)
	if err != nil {
		return fmt.Errorf("重新加载全局配置失败: %w", err)
	}
	
	globalConfig = config
	initialized = true
	
	return nil
}

// IsInitialized 检查全局配置是否已初始化
func IsInitialized() bool {
	configMutex.RLock()
	defer configMutex.RUnlock()
	return initialized
}

// 便捷方法：获取常用配置项

// GetLogLevel 获取日志等级
func GetLogLevel() string {
	return GetGlobalConfig().Log.Level
}

// GetLogFile 获取日志文件路径
func GetLogFile() string {
	return GetGlobalConfig().Log.File
}

// GetChunkSize 获取分片大小（MB）
func GetChunkSize() int {
	return GetGlobalConfig().Download.Chunk
}

// GetChunkSizeInBytes 获取分片大小（字节）
func GetChunkSizeInBytes() int64 {
	return GetGlobalConfig().GetChunkSizeInBytes()
}

// GetCacheDir 获取缓存目录
func GetCacheDir() string {
	return GetGlobalConfig().Download.Cache.Dir
}

// GetCacheMaxSize 获取缓存最大大小（MB）
func GetCacheMaxSize() int {
	return GetGlobalConfig().Download.Cache.MaxSize
}

// GetCacheMaxSizeInBytes 获取缓存最大大小（字节）
func GetCacheMaxSizeInBytes() int64 {
	return GetGlobalConfig().GetCacheSizeInBytes()
}

// GetCacheEnabled 获取缓存是否启用
func GetCacheEnabled() bool {
	return GetGlobalConfig().Download.Cache.Enabled
}

// GetCacheTTL 获取缓存TTL（秒）
func GetCacheTTL() int {
	return GetGlobalConfig().Download.Cache.TTL
}

// GetServerAddr 获取服务器地址
func GetServerAddr() string {
	config := GetGlobalConfig()
	return fmt.Sprintf("%s:%d", config.Server.Host, config.Server.Port)
}

// GetAdminAddr 获取管理服务器地址
func GetAdminAddr() string {
	config := GetGlobalConfig()
	return fmt.Sprintf("%s:%d", config.Server.Host, config.Server.AdminPort)
}

// GetDownloadTimeout 获取下载超时时间
func GetDownloadTimeout() int {
	return GetGlobalConfig().Download.Timeout
}

// GetRetryCount 获取重试次数
func GetRetryCount() int {
	return GetGlobalConfig().Download.RetryCount
}

// GetRetryDelay 获取重试延迟（秒）
func GetRetryDelay() int {
	return GetGlobalConfig().Download.RetryDelay
}

// GetHubMirrorEnabled 获取镜源是否启用
func GetHubMirrorEnabled() bool {
	return GetGlobalConfig().HubMirror.Enabled
}

// GetMaxConnPerMirror 获取每个镜源的最大连接数
func GetMaxConnPerMirror() int {
	return GetGlobalConfig().HubMirror.MaxConnPerMirror
}

// GetHealthCheckInterval 获取健康检查间隔
func GetHealthCheckInterval() int {
	return GetGlobalConfig().HubMirror.HealthCheckInterval
}

// SetGlobalConfigForTest 设置全局配置（仅用于测试）
func SetGlobalConfigForTest(config *Config) {
	configMutex.Lock()
	defer configMutex.Unlock()
	globalConfig = config
	initialized = true
}