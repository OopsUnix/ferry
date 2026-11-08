package config

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	ulog "github.com/oopsunix/ferry/internal/utils"
)

// MirrorPool 镜源池结构体
type MirrorPool struct {
	mirrors   map[string][]string // registry -> mirrors
	mu        sync.RWMutex
	lastCheck time.Time
	config    RelayBlock
	source    string
	isRemote  bool
}

var (
	// GlobalMirrorPool 全局镜源池实例
	GlobalMirrorPool *MirrorPool
	poolOnce         sync.Once
)

// InitMirrorPool 初始化全局镜源池
func InitMirrorPool(cfg RelayBlock) error {

	var err error
	poolOnce.Do(func() {
		source := cfg.Source
		if source == "" {
			source = "https://raw.githubusercontent.com/oopsunix/script/refs/heads/main/mirrors/mirrors.json"
		}

		GlobalMirrorPool = &MirrorPool{
			mirrors:  make(map[string][]string),
			config:   cfg,
			source:   source,
			isRemote: strings.HasPrefix(source, "http://") || strings.HasPrefix(source, "https://"),
		}

		err = GlobalMirrorPool.Load()
		if err == nil {
			go GlobalMirrorPool.StartUpdateLoop()
		}
	})
	return err
}

// Load 根据源类型加载镜源
func (mp *MirrorPool) Load() error {
	if mp.isRemote {
		return mp.LoadFromRemote()
	}
	return mp.LoadFromFile()
}

// LoadFromFile 从本地文件加载镜源 (JSON 格式)
func (mp *MirrorPool) LoadFromFile() error {
	path := mp.source
	if !filepath.IsAbs(path) {
		cwd, _ := os.Getwd()
		path = filepath.Join(cwd, path)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			ulog.Warnf("镜源文件 %s 不存在，跳过本地加载", path)
			return nil
		}
		return fmt.Errorf("读取镜源文件失败: %w", err)
	}

	return mp.updateFromJSON(data)
}

// LoadFromRemote 从远端 URL 加载镜源
func (mp *MirrorPool) LoadFromRemote() error {
	ulog.Infof("正在从远端获取最新镜像源: %s", mp.source)

	client := &http.Client{Timeout: 15 * time.Second}
	resp, err := client.Get(mp.source)
	if err != nil {
		return fmt.Errorf("请求远端镜源失败: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("远端镜源返回异常状态码: %d", resp.StatusCode)
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("读取远端镜源内容失败: %w", err)
	}

	return mp.updateFromJSON(data)
}

// updateFromJSON 解析 JSON 并更新内存池，执行去重
func (mp *MirrorPool) updateFromJSON(data []byte) error {
	var newMirrors map[string][]string
	if err := json.Unmarshal(data, &newMirrors); err != nil {
		if !strings.HasPrefix(strings.TrimSpace(string(data)), "{") {
			ulog.Infof("尝试按旧版文本格式解析镜源...")
			return mp.updateFromText(data)
		}
		return fmt.Errorf("解析镜源 JSON 失败: %w", err)
	}

	mp.mu.Lock()
	defer mp.mu.Unlock()

	var details []string
	totalCount := 0
	for reg, urls := range newMirrors {
		uniqueURLs := make([]string, 0, len(urls))
		seen := make(map[string]struct{})
		dupCount := 0

		for _, u := range urls {
			u = strings.TrimRight(strings.TrimSpace(u), "/")
			if u == "" {
				continue
			}
			if _, exists := seen[u]; exists {
				dupCount++
				continue
			}
			seen[u] = struct{}{}
			uniqueURLs = append(uniqueURLs, u)
		}

		mp.mirrors[reg] = uniqueURLs
		totalCount += len(uniqueURLs)

		msg := fmt.Sprintf("%s: %d", reg, len(uniqueURLs))
		if dupCount > 0 {
			msg += fmt.Sprintf(" (跳过 %d 个重复项)", dupCount)
		}
		details = append(details, msg)
	}

	mp.lastCheck = time.Now()
	ulog.Infof("成功加载镜像源列表 (%d Registry, %d Mirrors)", len(mp.mirrors), totalCount)
	return nil
}

// updateFromText 兼容旧的按行读取格式 (仅支持映射到 docker.io)
func (mp *MirrorPool) updateFromText(data []byte) error {
	lines := strings.Split(string(data), "\n")
	var urls []string
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "http://") || strings.HasPrefix(line, "https://") {
			urls = append(urls, line)
		}
	}

	mp.mu.Lock()
	defer mp.mu.Unlock()
	mp.mirrors["docker.io"] = deduplicate(urls)
	mp.lastCheck = time.Now()
	return nil
}

// deduplicate 字符串切片去重
func deduplicate(input []string) []string {
	m := make(map[string]struct{})
	var result []string
	for _, s := range input {
		s = strings.TrimRight(strings.TrimSpace(s), "/")
		if s == "" {
			continue
		}
		if _, ok := m[s]; !ok {
			m[s] = struct{}{}
			result = append(result, s)
		}
	}
	return result
}

// StartUpdateLoop 启动监控与更新循环
func (mp *MirrorPool) StartUpdateLoop() {
	if mp.isRemote {
		interval := time.Duration(mp.config.UpdateInterval) * time.Hour
		if interval <= 0 {
			interval = 72 * time.Hour
		}

		ticker := time.NewTicker(interval)
		ulog.Infof("已启动远端镜源定时更新 (间隔: %v)", interval)
		for range ticker.C {
			if err := mp.LoadFromRemote(); err != nil {
				ulog.Warnf("定时更新远端镜源失败: %v", err)
			}
		}
	} else {
		// 本地文件监控 (简单轮询修改时间)
		path := mp.source
		if !filepath.IsAbs(path) {
			cwd, _ := os.Getwd()
			path = filepath.Join(cwd, path)
		}

		ulog.Infof("已启动本地镜源文件监控: %s", path)
		var lastMod time.Time
		if info, err := os.Stat(path); err == nil {
			lastMod = info.ModTime()
		}

		ticker := time.NewTicker(10 * time.Second)
		for range ticker.C {
			info, err := os.Stat(path)
			if err != nil {
				continue
			}
			if info.ModTime().After(lastMod) {
				ulog.Infof("检测到本地镜源文件变动，正在重新加载...")
				if err := mp.LoadFromFile(); err == nil {
					lastMod = info.ModTime()
				}
			}
		}
	}
}

// GetMirrors 获取指定 Registry 的可用镜源
func (mp *MirrorPool) GetMirrors(registry ...string) []string {
	reg := "docker.io"
	if len(registry) > 0 && registry[0] != "" {
		reg = registry[0]
	}

	mp.mu.RLock()
	defer mp.mu.RUnlock()

	urls, ok := mp.mirrors[reg]
	if !ok {
		return []string{}
	}

	// 复制切片以避免并发修改
	result := make([]string, len(urls))
	copy(result, urls)
	return result
}

// GetAllRegistries 获取所有已配置的 Registry 列表
func (mp *MirrorPool) GetAllRegistries() []string {
	mp.mu.RLock()
	defer mp.mu.RUnlock()

	regs := make([]string, 0, len(mp.mirrors))
	for r := range mp.mirrors {
		regs = append(regs, r)
	}
	return regs
}

// IsHealthy 检查指定 Registry 是否有可用镜源
func (mp *MirrorPool) IsHealthy(registry ...string) bool {
	return len(mp.GetMirrors(registry...)) > 0
}
