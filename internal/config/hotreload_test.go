// hotreload_test.go 验证配置热重载：1 秒内生效、变更日志 (旧值→新值)、
// 无效配置不生效 (回滚保留旧配置)、恢复后正常重载。

package config

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const hotReloadBaseConfig = `server:
    host: 0.0.0.0
    port: 18080
    domain: ""
    cert_dir: ./cert
    cert_file: server.crt
    key_file: server.key
log:
    level: info
    file: ""
download:
    timeout: 30
    retry_count: 3
    retry_delay: 1
    cache:
        enabled: true
        dir: ./cache
        max_size_gb: 10
        lru_enabled: true
    engine:
        max_concurrency: 20
        slice_size_kb: 4096
relay:
    source: ""
    update_interval: 72
    mirror:
      - name: docker.io
        enabled: true
        chunk_size: 0
        concurrency: 10
        sentinel_image: library/nginx:alpine
        initial_probe_disabled_duration: 24
`

type changeCapture struct {
	mu      sync.Mutex
	changes [][2]*Config
}

func (c *changeCapture) OnConfigChanged(oldConfig, newConfig *Config) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.changes = append(c.changes, [2]*Config{oldConfig, newConfig})
}

func (c *changeCapture) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.changes)
}

// waitFor 轮询等待条件成立，返回是否成功与耗时
func waitFor(t *testing.T, timeout time.Duration, cond func() bool) (bool, time.Duration) {
	t.Helper()
	start := time.Now()
	deadline := start.Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true, time.Since(start)
		}
		time.Sleep(30 * time.Millisecond)
	}
	return false, time.Since(start)
}

// TestConfigHotReload 覆盖热重载全部验收标准 (注意: StartConfigHotReload 进程内幂等，
// 所有场景合并在一个测试函数中)
func TestConfigHotReload(t *testing.T) {
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config.yaml")

	if err := os.WriteFile(configPath, []byte(hotReloadBaseConfig), 0644); err != nil {
		t.Fatalf("写入初始配置失败: %v", err)
	}
	initial, err := Load(configPath)
	if err != nil {
		t.Fatalf("初始配置加载失败: %v", err)
	}
	SetGlobalConfigForTest(initial)

	capture := &changeCapture{}
	SubscribeConfigChange(capture)

	if err := StartConfigHotReload(configPath); err != nil {
		t.Fatalf("启动热重载失败: %v", err)
	}
	defer StopConfigHotReload()

	// ---------- 场景1: 修改合法配置，1 秒内自动重载并记录变更 ----------
	changed := strings.ReplaceAll(hotReloadBaseConfig, "port: 18080", "port: 18081")
	changed = strings.ReplaceAll(changed, "level: info", "level: warn")
	changed = strings.ReplaceAll(changed, "retry_count: 3", "retry_count: 5")

	writeTime := time.Now()
	if err := os.WriteFile(configPath, []byte(changed), 0644); err != nil {
		t.Fatalf("写入变更配置失败: %v", err)
	}

	ok, elapsed := waitFor(t, 5*time.Second, func() bool {
		cfg := GetGlobalConfig()
		return cfg.Server.Port == 18081 && cfg.Log.Level == "warn" && cfg.Download.RetryCount == 5
	})
	if !ok {
		t.Fatalf("合法配置修改后未能自动重载 (等待 %.2f 秒)", elapsed.Seconds())
	}
	if elapsed > time.Second {
		t.Errorf("配置重载耗时 %.2f 秒，超出 1 秒验收标准", elapsed.Seconds())
	}
	t.Logf("配置热重载生效耗时: %.2f 秒", elapsed.Seconds())
	t.Logf("自写入到重载完成总耗时: %.2f 秒", time.Since(writeTime).Seconds())

	// 变更日志: 旧值 → 新值 (通过订阅者捕获验证)
	if n := capture.count(); n < 1 {
		t.Fatalf("变更通知未触发，捕获数量: %d", n)
	}
	capture.mu.Lock()
	oldCfg, newCfg := capture.changes[len(capture.changes)-1][0], capture.changes[len(capture.changes)-1][1]
	capture.mu.Unlock()
	if oldCfg.Server.Port != 18080 || newCfg.Server.Port != 18081 {
		t.Errorf("通知应携带旧值 18080 → 新值 18081, 实际: %d → %d", oldCfg.Server.Port, newCfg.Server.Port)
	}
	if oldCfg.Log.Level != "info" || newCfg.Log.Level != "warn" {
		t.Errorf("通知应携带旧值 info → 新值 warn, 实际: %s → %s", oldCfg.Log.Level, newCfg.Log.Level)
	}

	// ---------- 场景2: 无效配置 (端口越界) 不生效且有警告 ----------
	time.Sleep(600 * time.Millisecond) // 等待前一轮事件消费完
	countBefore := capture.count()

	invalidPort := strings.ReplaceAll(changed, "port: 18081", "port: 80")
	if err := os.WriteFile(configPath, []byte(invalidPort), 0644); err != nil {
		t.Fatalf("写入无效配置失败: %v", err)
	}
	time.Sleep(1500 * time.Millisecond) // 超过防抖窗口，确认未生效

	if cfg := GetGlobalConfig(); cfg.Server.Port != 18081 {
		t.Errorf("无效配置 (端口 80) 不应生效，当前端口: %d", cfg.Server.Port)
	}
	if n := capture.count(); n != countBefore {
		t.Errorf("无效配置不应触发变更通知, 通知数 %d → %d", countBefore, n)
	}

	// ---------- 场景3: 语法错误的配置同样不生效 ----------
	broken := "server: [this is: not valid yaml"
	if err := os.WriteFile(configPath, []byte(broken), 0644); err != nil {
		t.Fatalf("写入损坏配置失败: %v", err)
	}
	time.Sleep(1500 * time.Millisecond)

	if cfg := GetGlobalConfig(); cfg.Server.Port != 18081 {
		t.Errorf("损坏配置不应生效，当前端口: %d", cfg.Server.Port)
	}

	// ---------- 场景4: 恢复合法配置后重新生效 (回滚机制下持续可用) ----------
	recovered := strings.ReplaceAll(changed, "retry_count: 5", "retry_count: 7")
	if err := os.WriteFile(configPath, []byte(recovered), 0644); err != nil {
		t.Fatalf("写入恢复配置失败: %v", err)
	}
	ok, _ = waitFor(t, 5*time.Second, func() bool {
		return GetGlobalConfig().Download.RetryCount == 7
	})
	if !ok {
		t.Error("恢复合法配置后未能重新生效")
	}
}
