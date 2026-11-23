package main

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/oopsunix/ferry/internal"
	"github.com/oopsunix/ferry/internal/config"
	"github.com/oopsunix/ferry/internal/server"
	ulog "github.com/oopsunix/ferry/internal/utils"
)

func main() {
	// 1. 命令行参数初始化
	flags := config.ParseFlags()

	// 2. 运行启动环境检查
	if err := config.RunStartupCheck(flags.ConfigPath); err != nil {
		fmt.Printf("启动检查失败: %v\n", err)
		os.Exit(1)
	}

	// 3. 全局配置初始化
	if err := config.InitGlobalConfig(flags.ConfigPath); err != nil {
		fmt.Printf("配置初始化失败: %v\n", err)
		os.Exit(1)
	}
	cfg := config.GetGlobalConfig()

	// 参数覆盖配置
	if flags.Domain != "" {
		cfg.Server.Domain = flags.Domain
	}
	listenAddr := flags.ListenAddr
	if listenAddr == "" {
		listenAddr = fmt.Sprintf("%s:%d", cfg.Server.Host, cfg.Server.Port)
	}

	// 4. 日志系统初始化
	ulog.InitLoggerWithConfig(ulog.LogConfig{Level: cfg.Log.Level, File: cfg.Log.File})
	ulog.Info("日志系统初始化完成")

	// 4.1 配置热重载: 日志级别订阅 + 启动文件监听
	config.OnConfigChange(func(oldCfg, newCfg *config.Config) {
		if oldCfg.Log.Level != newCfg.Log.Level {
			if err := ulog.SetLogLevel(newCfg.Log.Level); err != nil {
				ulog.Warnf("热更新日志级别失败: %v", err)
			} else {
				ulog.Infof("日志级别已热更新为: %s", newCfg.Log.Level)
			}
		}
	})
	if err := config.StartConfigHotReload(flags.ConfigPath); err != nil {
		ulog.Warnf("配置热重载启动失败: %v", err)
	}

	// 5. SSL 证书校验 (属于工具函数，保留在 utils)
	isHTTPS := false
	var certPath, keyPath string
	if cfg.Server.Domain != "" {
		certPath = filepath.Join(cfg.Server.CertDir, cfg.Server.CertFile)
		keyPath = filepath.Join(cfg.Server.CertDir, cfg.Server.KeyFile)
		if err := ulog.ValidateCert(cfg.Server.Domain, certPath, keyPath); err != nil {
			ulog.Warnf("SSL 证书校验失败 (%v)，将降级为 HTTP 模式运行", err)
		} else {
			isHTTPS = true
			ulog.Infof("SSL 校验成功，将以 HTTPS 模式启动 (域名: %s)", cfg.Server.Domain)
		}
	}

	// 6. 核心调度器初始化
	dispatcher := internal.NewCoreDispatcher(cfg)
	config.SubscribeConfigChange(dispatcher)
	if err := dispatcher.Init(flags.MirrorsPath, flags.Accelerate, isHTTPS, listenAddr); err != nil {
		ulog.Fatalf("调度器初始化失败: %v", err)
	}

	// 7. 注册路由并启动服务
	finalHandler := dispatcher.SetupAllRoutes()

	// 应用请求日志中间件
	finalHandler = server.LogRequests(finalHandler)

	if isHTTPS {
		ulog.Infof("HTTPS 服务已在 %s 就绪", listenAddr)
		// 可选: 额外开启明文 HTTP Web 端口, 供局域网机器免证书直接访问 Web 页面
		if cfg.Server.UIHTTPPort > 0 {
			uiAddr := fmt.Sprintf("%s:%d", cfg.Server.Host, cfg.Server.UIHTTPPort)
			go func() {
				ulog.Infof("HTTP UI 服务已在 %s 就绪 (局域网免证书访问入口)", uiAddr)
				if err := server.ServeHTTP(uiAddr, finalHandler); err != nil {
					ulog.Warnf("HTTP UI 服务退出: %v", err)
				}
			}()
		}
		if flags.Best {
			go dispatcher.ProbeMirrors()
		}
		if err := server.ServeTLS(listenAddr, finalHandler, certPath, keyPath, cfg.Server.Domain); err != nil {
			ulog.Fatalf("HTTPS 服务启动失败: %v", err)
		}
	} else {
		ulog.Infof("HTTP 服务已在 %s 就绪", listenAddr)
		if flags.Best {
			go dispatcher.ProbeMirrors()
		}
		if err := server.ServeHTTP(listenAddr, finalHandler); err != nil {
			ulog.Fatalf("HTTP 服务启动失败: %v", err)
		}
	}
}
