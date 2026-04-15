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

// GetCacheDir 获取缓存目录
func GetCacheDir() string {
	return GetGlobalConfig().Download.Cache.Dir
}

// GetCacheMaxSizeInBytes 获取缓存最大大小（字节）
func GetCacheMaxSizeInBytes() int64 {
	return GetGlobalConfig().GetCacheSizeInBytes()
}

// GetCacheEnabled 获取缓存是否启用
func GetCacheEnabled() bool {
	return GetGlobalConfig().Download.Cache.Enabled
}

// GetServerAddr 获取服务器地址
func GetServerAddr() string {
	config := GetGlobalConfig()
	return fmt.Sprintf("%s:%d", config.Server.Host, config.Server.Port)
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

// GetMirrorConfig 获取指定名称的镜源配置
func GetMirrorConfig(name string) *MirrorConfig {
	return GetGlobalConfig().GetMirrorConfig(name)
}

// SetGlobalConfigForTest 设置全局配置（仅用于测试）
func SetGlobalConfigForTest(config *Config) {
	configMutex.Lock()
	defer configMutex.Unlock()
	globalConfig = config
	initialized = true
}
