// hotreload.go 实现配置文件热重载：fsnotify 监听变更、防抖、验证新配置、
// 记录变更日志（旧值 → 新值）、无效配置自动回滚（保留旧配置对象）并通知订阅者。

package config

import (
	"path/filepath"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
	ulog "github.com/oopsunix/ferry/internal/utils"
)

// ConfigChangeNotifier 配置变更通知接口
type ConfigChangeNotifier interface {
	OnConfigChanged(oldConfig, newConfig *Config)
}

// ConfigChangeFunc 函数式订阅适配器
type ConfigChangeFunc func(oldConfig, newConfig *Config)

// OnConfigChanged 实现 ConfigChangeNotifier 接口
func (f ConfigChangeFunc) OnConfigChanged(oldConfig, newConfig *Config) { f(oldConfig, newConfig) }

var (
	notifiersMu sync.RWMutex
	notifiers   []ConfigChangeNotifier

	hotReloadOnce   sync.Once
	hotReloadStop   chan struct{}
	hotReloadStopMu sync.Mutex
)

// SubscribeConfigChange 注册配置变更订阅者
func SubscribeConfigChange(n ConfigChangeNotifier) {
	notifiersMu.Lock()
	defer notifiersMu.Unlock()
	notifiers = append(notifiers, n)
}

// OnConfigChange 注册函数式配置变更订阅者
func OnConfigChange(f func(oldConfig, newConfig *Config)) {
	SubscribeConfigChange(ConfigChangeFunc(f))
}

// swapGlobalConfig 以原子方式替换全局配置 (仅热重载内部使用)
func swapGlobalConfig(cfg *Config) {
	configMutex.Lock()
	defer configMutex.Unlock()
	globalConfig = cfg
	initialized = true
}

// notifyConfigChange 通知所有订阅者 (在全局配置完成替换之后调用)
func notifyConfigChange(old, new *Config) {
	notifiersMu.RLock()
	defer notifiersMu.RUnlock()
	for _, n := range notifiers {
		n.OnConfigChanged(old, new)
	}
}

// StartConfigHotReload 启动配置文件热重载监听 (进程内幂等，重复调用返回 nil)
func StartConfigHotReload(configPath string) error {
	hotReloadOnce.Do(func() {
		hotReloadStopMu.Lock()
		hotReloadStop = make(chan struct{})
		hotReloadStopMu.Unlock()

		if configPath == "" {
			configPath = "config.yaml"
		}
		absPath, _ := filepath.Abs(configPath)
		watchDir := filepath.Dir(absPath)

		watcher, err := fsnotify.NewWatcher()
		if err != nil {
			ulog.Warnf("配置热重载启动失败 (无法创建文件监听器): %v", err)
			return
		}

		// 同时监听文件与其所在目录：编辑器常通过 "写临时文件 + 原子重命名" 保存配置，
		// 此时仅监听文件本身会丢失事件
		if err := watcher.Add(absPath); err != nil {
			ulog.Warnf("配置热重载: 监听文件 %s 失败: %v", absPath, err)
		}
		if err := watcher.Add(watchDir); err != nil {
			ulog.Warnf("配置热重载: 监听目录 %s 失败: %v", watchDir, err)
		}

		go hotReloadLoop(watcher, absPath, hotReloadStop)
		ulog.Infof("配置热重载已启动，监听文件: %s", absPath)
	})
	return nil
}

// StopConfigHotReload 停止热重载监听 (主要用于测试)
func StopConfigHotReload() {
	hotReloadStopMu.Lock()
	defer hotReloadStopMu.Unlock()
	if hotReloadStop != nil {
		close(hotReloadStop)
		hotReloadStop = nil
	}
}

// hotReloadLoop 消费文件事件，防抖后触发重载
func hotReloadLoop(watcher *fsnotify.Watcher, targetPath string, stop chan struct{}) {
	defer watcher.Close()

	const debounceInterval = 300 * time.Millisecond
	debounce := time.NewTimer(time.Hour)
	debounce.Stop()
	defer debounce.Stop()

	targetFile := filepath.Clean(targetPath)
	needsReload := false

	for {
		select {
		case <-stop:
			return

		case event, ok := <-watcher.Events:
			if !ok {
				return
			}
			// 仅关注目标配置文件自身的变更
			if filepath.Clean(event.Name) != targetFile {
				continue
			}
			if event.Op&(fsnotify.Write|fsnotify.Create|fsnotify.Rename) != 0 {
				if !needsReload {
					needsReload = true
					debounce.Reset(debounceInterval)
				}
			}

		case err, ok := <-watcher.Errors:
			if !ok {
				return
			}
			ulog.Warnf("配置热重载监听异常: %v", err)

		case <-debounce.C:
			needsReload = false
			reloadConfigFromFile(targetPath)
		}
	}
}

// reloadConfigFromFile 加载并应用新配置；失败时保留旧配置 (回滚)
func reloadConfigFromFile(configPath string) {
	oldConfig := GetGlobalConfig()

	newConfig, err := Load(configPath)
	if err != nil {
		// 无效配置不生效：旧配置对象未被修改，即自动回滚
		ulog.Warnf("配置热重载被拒绝，无效配置未生效 (继续使用旧配置): %v", err)
		return
	}

	logConfigChanges(oldConfig, newConfig)

	swapGlobalConfig(newConfig)
	notifyConfigChange(oldConfig, newConfig)
	ulog.Infof("配置热重载完成，新配置已生效")
}

// logConfigChanges 对比新旧配置，记录所有变更项 (旧值 → 新值)
func logConfigChanges(old, new *Config) {
	logChange := func(name string, oldVal, newVal interface{}) {
		ulog.Infof("配置变更: %s: %v → %v", name, oldVal, newVal)
	}

	if old.Log.Level != new.Log.Level {
		logChange("log.level", old.Log.Level, new.Log.Level)
	}
	if old.Log.File != new.Log.File {
		logChange("log.file", old.Log.File, new.Log.File)
	}
	if old.Download.Timeout != new.Download.Timeout {
		logChange("download.timeout", old.Download.Timeout, new.Download.Timeout)
	}
	if old.Download.RetryCount != new.Download.RetryCount {
		logChange("download.retry_count", old.Download.RetryCount, new.Download.RetryCount)
	}
	if old.Download.RetryDelay != new.Download.RetryDelay {
		logChange("download.retry_delay", old.Download.RetryDelay, new.Download.RetryDelay)
	}
	if old.Download.Cache != new.Download.Cache {
		logChange("download.cache", old.Download.Cache, new.Download.Cache)
	}
	if old.Download.Engine != new.Download.Engine {
		logChange("download.engine", old.Download.Engine, new.Download.Engine)
	}

	// 镜像源模块级参数 (按 Registry 名称对齐)
	oldMirrors := make(map[string]MirrorConfig)
	for _, m := range old.Relay.Mirror {
		oldMirrors[m.Name] = m
	}
	for _, m := range new.Relay.Mirror {
		if om, ok := oldMirrors[m.Name]; ok && om != m {
			logChange("relay.mirror["+m.Name+"]", om, m)
		}
	}

	// 非热更新项变更提示 (需重启生效)
	if old.Server != new.Server {
		ulog.Warnf("配置变更: server (监听地址/域名/证书) 发生变更，需重启服务后生效: %+v → %+v", old.Server, new.Server)
	}
	if old.Relay.Source != new.Relay.Source {
		ulog.Warnf("配置变更: relay.source (镜像源文件) 发生变更，需重启服务后生效: %s → %s", old.Relay.Source, new.Relay.Source)
	}
}
