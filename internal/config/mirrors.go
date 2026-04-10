package config

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	ulog "docker-relay-service/internal/utils"
)

// MirrorPool 镜源池结构体
type MirrorPool struct {
	mirrors   []string
	mu        sync.RWMutex
	lastCheck time.Time
	config    *HubMirrorConfig
}

var (
	// GlobalMirrorPool 全局镜源池实例
	GlobalMirrorPool *MirrorPool
	poolOnce         sync.Once
)

// InitMirrorPool 初始化全局镜源池
func InitMirrorPool(config *HubMirrorConfig) error {
	var err error
	poolOnce.Do(func() {
		GlobalMirrorPool = &MirrorPool{
			config: config,
		}
		err = GlobalMirrorPool.LoadFromFile()
	})
	return err
}

// LoadFromFile 从当前运行目录下的mirrors.txt加载镜源
func (mp *MirrorPool) LoadFromFile() error {
	// 获取当前工作目录
	cwd, err := os.Getwd()
	if err != nil {
		return fmt.Errorf("获取当前工作目录失败: %w", err)
	}

	mirrorsFile := filepath.Join(cwd, "mirrors.txt")
	mirrors, err := LoadMirrors(mirrorsFile)
	if err != nil {
		// 如果文件不存在，使用默认镜源
		if os.IsNotExist(err) {
			ulog.Info(fmt.Sprintf("镜源文件 %s 不存在，使用默认镜源", mirrorsFile))
			mirrors = getDefaultMirrors()
		} else {
			return fmt.Errorf("加载镜源文件失败: %w", err)
		}
	}

	mp.mu.Lock()
	mp.mirrors = mirrors
	mp.lastCheck = time.Now()
	mp.mu.Unlock()

	return nil
}

// GetMirrors 获取所有可用镜源
func (mp *MirrorPool) GetMirrors() []string {
	mp.mu.RLock()
	defer mp.mu.RUnlock()

	// 复制切片以避免并发修改
	result := make([]string, len(mp.mirrors))
	copy(result, mp.mirrors)
	return result
}

// GetMirror 根据索引获取镜源
func (mp *MirrorPool) GetMirror(index int) string {
	mp.mu.RLock()
	defer mp.mu.RUnlock()

	if index < 0 || index >= len(mp.mirrors) {
		return ""
	}
	return mp.mirrors[index]
}

// Count 获取镜源数量
func (mp *MirrorPool) Count() int {
	mp.mu.RLock()
	defer mp.mu.RUnlock()
	return len(mp.mirrors)
}

// Reload 重新加载镜源
func (mp *MirrorPool) Reload() error {
	return mp.LoadFromFile()
}

// IsHealthy 检查镜源池是否健康（有可用镜源）
func (mp *MirrorPool) IsHealthy() bool {
	mp.mu.RLock()
	defer mp.mu.RUnlock()
	return len(mp.mirrors) > 0
}

// LoadMirrors 读取mirrors.txt文件并返回非空的镜像URL列表
func LoadMirrors(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var mirrors []string
	s := bufio.NewScanner(f)
	for s.Scan() {
		line := strings.TrimSpace(s.Text())
		// 跳过空行和注释行
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		// 验证URL格式
		if strings.HasPrefix(line, "http://") || strings.HasPrefix(line, "https://") {
			mirrors = append(mirrors, line)
		} else {
			ulog.Info(fmt.Sprintf("跳过无效的镜源URL: %s", line))
		}
	}

	if err := s.Err(); err != nil {
		return nil, err
	}

	return mirrors, nil
}

// getDefaultMirrors 获取默认镜源列表
// 从mirrors.txt文件读取，如果文件不存在则返回空列表
func getDefaultMirrors() []string {
	// 获取当前工作目录
	cwd, err := os.Getwd()
	if err != nil {
		ulog.Info(fmt.Sprintf("获取当前工作目录失败: %v", err))
		return []string{}
	}

	mirrorsFile := filepath.Join(cwd, "mirrors.txt")
	mirrors, err := LoadMirrors(mirrorsFile)
	if err != nil {
		ulog.Info(fmt.Sprintf("读取默认镜源文件失败: %v", err))
		return []string{}
	}

	return mirrors
}
