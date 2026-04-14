package main

import (
	"fmt"
	"os"
	"path/filepath"

	"docker-relay-service/internal"
	"docker-relay-service/internal/config"
	"docker-relay-service/internal/server"
	ulog "docker-relay-service/internal/utils"
)

func main() {
	// 1. 命令行参数初始化
	flags := ParseFlags()

	// 2. 运行启动环境检查
	if err := RunStartupCheck(flags.ConfigPath); err != nil {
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

	// 5. SSL 证书校验 (属于工具函数，保留在 utils)
	isHTTPS := false
	var certPath, keyPath string
	if cfg.Server.Domain != "" {
		certPath = filepath.Join(cfg.Server.CertDir, cfg.Server.CertFile)
		keyPath = filepath.Join(cfg.Server.CertDir, cfg.Server.KeyFile)
		if err := ulog.ValidateCert(cfg.Server.Domain, certPath, keyPath); err != nil {
			ulog.Errorf("SSL 证书校验失败: %v", err)
			os.Exit(1)
		}
		isHTTPS = true
		ulog.Infof("SSL 校验成功，将以 HTTPS 模式启动 (域名: %s)", cfg.Server.Domain)
	}

	// 6. 核心调度器初始化
	dispatcher := internal.NewCoreDispatcher(cfg)
	if err := dispatcher.Init(flags.MirrorsPath, flags.Accelerate, isHTTPS, listenAddr); err != nil {
		ulog.Fatalf("调度器初始化失败: %v", err)
	}

	if flags.Best {
		dispatcher.RegistryDispatcher.ProbeMirrors(flags.Workers)
	}

	// 7. 注册路由并启动服务
	finalHandler := dispatcher.SetupAllRoutes()
	
	// 应用请求日志中间件 (已移动到 internal/server)
	finalHandler = server.LogRequests(finalHandler)

	if isHTTPS {
		ulog.Infof("正在启动全协议混合服务 (HTTPS + HTTP 重定向) 于 %s", listenAddr)
		if err := server.StartHTTPSWithRedirect(listenAddr, finalHandler, certPath, keyPath, cfg.Server.Domain); err != nil {
			ulog.Fatalf("服务器启动失败: %v", err)
		}
	} else {
		ulog.Infof("正在启动 HTTP 服务于 %s", listenAddr)
		if err := server.ListenAndServe(listenAddr, finalHandler); err != nil {
			ulog.Fatalf("HTTP 服务出错: %v", err)
		}
	}
}
