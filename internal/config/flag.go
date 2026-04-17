package config

import (
	"flag"
	"fmt"
	"os"
)

// AppFlags 存储解析后的命令行参数
type AppFlags struct {
	ConfigPath  string
	Domain      string
	ListenAddr  string
	MirrorsPath string
	Accelerate  bool
	Best        bool
	Workers     int
}

// ParseFlags 解析命令行参数
func ParseFlags() *AppFlags {
	f := &AppFlags{}
	flag.StringVar(&f.ConfigPath, "config", "config.yaml", "path to configuration file")
	flag.StringVar(&f.Domain, "domain", "", "service domain")
	flag.StringVar(&f.ListenAddr, "listen", "", "service listen address")
	flag.StringVar(&f.MirrorsPath, "mirrors", "", "path to mirrors.json (URL or local path)")
	flag.BoolVar(&f.Accelerate, "accelerate", true, "enable server-side acceleration")
	flag.BoolVar(&f.Best, "best", true, "check mirror availability on startup")
	flag.IntVar(&f.Workers, "workers", 6, "concurrency for initial health scan")
	flag.Parse()
	return f
}

// RunStartupCheck 运行启动检查
func RunStartupCheck(configPath string) error {
	if _, err := os.Stat(configPath); os.IsNotExist(err) {
		fmt.Println("检测到配置文件不存在，正在生成模板...")

		// 直接写入带注释的模板字符串
		err := os.WriteFile(configPath, []byte(DefaultConfigTemplate), 0644)
		if err != nil {
			return fmt.Errorf("[-] 生成配置文件失败: %w", err)
		}

		os.MkdirAll("./cert", 0755)
		fmt.Println("已生成 config.yaml 和 cert/ 目录，请配置域名和证书后重启。")
		os.Exit(0)
	}
	return nil
}
