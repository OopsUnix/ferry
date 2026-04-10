package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"docker-relay-service/internal/config"
	"docker-relay-service/internal/monitoring"
	"docker-relay-service/internal/registry"
	"docker-relay-service/internal/server/admin"
	"docker-relay-service/internal/server/service"
	ulog "docker-relay-service/internal/utils"
)

func main() {
	var (
		configPath  = flag.String("config", "", "path to configuration file")
		listenAddr  = flag.String("listen", "", "service listen address for /v2/ routes (overrides config)")
		adminAddr   = flag.String("admin", "", "admin UI listen address (overrides config)")
		mirrorsPath = flag.String("mirrors", "./mirrors.txt", "path to mirrors.txt")
		timeout     = flag.Duration("timeout", 0, "upstream request timeout (overrides config)")
		workers     = flag.Int("workers", 6, "concurrency for initial health scan")
		best        = flag.Bool("best", true, "check mirror availability on startup (for multi-mirror service)")
		mirror      = flag.String("mirror", "", "use specific base mirror if set")
		accel       = flag.Bool("accelerate", true, "enable server-side concurrent blob download when client does not request Range")
	)
	flag.Parse()

	// 初始化全局配置
	if err := config.InitGlobalConfig(*configPath); err != nil {
		fmt.Printf("配置初始化失败: %v\n", err)
		os.Exit(1)
	}

	cfg := config.GetGlobalConfig()

	// 命令行参数覆盖配置文件
	if *listenAddr == "" {
		*listenAddr = fmt.Sprintf("%s:%d", cfg.Server.Host, cfg.Server.Port)
	}
	if *adminAddr == "" {
		*adminAddr = fmt.Sprintf("%s:%d", cfg.Server.Host, cfg.Server.AdminPort)
	}
	if *timeout > 0 {
		cfg.Download.Timeout = int(timeout.Seconds())
	}

	// 初始化日志系统
	logConfig := ulog.LogConfig{
		Level: cfg.Log.Level,
		File:  cfg.Log.File,
	}
	if err := ulog.InitLoggerWithConfig(logConfig); err != nil {
		fmt.Printf("日志系统初始化失败: %v\n", err)
		os.Exit(1)
	}

	// 初始化镜源列表
	if cfg.HubMirror.Enabled {
		if err := config.InitMirrorPool(&cfg.HubMirror); err != nil {
			ulog.Fatal(fmt.Sprintf("镜源列表初始化失败: %v", err))
		}

		// 检查镜源池是否健康
		if !config.GlobalMirrorPool.IsHealthy() {
			ulog.Fatal("镜源列表不健康，没有可用的镜源")
		}

		ulog.Info(fmt.Sprintf("镜源列表初始化成功，成功加载 %d 个镜源",
			config.GlobalMirrorPool.Count()))
	}

	// 获取镜源列表
	var mirrors []string
	if cfg.HubMirror.Enabled && config.GlobalMirrorPool != nil {
		mirrors = config.GlobalMirrorPool.GetMirrors()
	} else {
		// 回退到传统方式加载镜源
		var err error
		mirrors, err = config.LoadMirrors(*mirrorsPath)
		if err != nil || len(mirrors) == 0 {
			ulog.Fatal(fmt.Sprintf("failed to load mirrors: %v", err))
		}
	}

	// 使用配置文件中的timeout值，如果命令行指定了则使用命令行的值
	timeoutDuration := time.Duration(cfg.Download.Timeout) * time.Second
	if *timeout > 0 {
		timeoutDuration = *timeout
	}

	client := registry.NewWithTimeout(timeoutDuration)
	ctx, cancel := context.WithTimeout(context.Background(), timeoutDuration)
	defer cancel()

	// 确定基础镜源（用于兼容性，实际多镜源服务会使用所有可用镜源）
	base := mirrors[0]
	if *mirror != "" {
		base = *mirror
		ulog.Info(fmt.Sprintf("使用指定的基础镜源: %s", base))
	} else {
		ulog.Info(fmt.Sprintf("使用默认基础镜源: %s", base))
	}

	// 执行镜源可用性检查与测速（用于多镜源服务初始化性能数据）
	type mirrorStats struct {
		mirror   string
		duration time.Duration
		success  bool
	}
	var initialStats []mirrorStats

	if *best && len(mirrors) > 1 {
		ulog.Info(fmt.Sprintf("开始检查 %d 个镜源的可用性与响应速度...", len(mirrors)))

		type result struct {
			mirror   string
			code     int
			duration time.Duration
			err      error
		}
		if *workers <= 0 {
			*workers = 1
		}
		sem := make(chan struct{}, *workers)
		results := make(chan result, len(mirrors))

		for _, m := range mirrors {
			m := m
			sem <- struct{}{}
			go func() {
				defer func() { <-sem }()
				start := time.Now()
				// 首先进行基础 Ping
				code, err := client.PingV2(ctx, m)
				if err != nil || (code != 200 && code != 401) {
					results <- result{mirror: m, code: code, err: err}
					return
				}

				// 如果 Ping 成功，尝试拉取一个常用的 Manifest 进行真实测速
				// 使用 library/alpine:latest 作为测试目标
				benchCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				resp, _, berr := client.GetManifest(benchCtx, m, "library/alpine", "latest")
				duration := time.Since(start)
				if berr == nil && resp != nil {
					resp.Body.Close()
					results <- result{mirror: m, code: code, duration: duration, err: nil}
				} else {
					// 即使测速失败，只要 Ping 成功，也认为可用，但记录为失败或长延时
					results <- result{mirror: m, code: code, duration: duration, err: berr}
				}
			}()
		}

		availableCount := 0
		for i := 0; i < len(mirrors); i++ {
			r := <-results
			available := r.err == nil && (r.code == 200 || r.code == 401)
			if available {
				availableCount++
				ulog.Info(fmt.Sprintf("镜源可用且测速完成: %s (状态码: %d, 延迟: %v)", r.mirror, r.code, r.duration))
				initialStats = append(initialStats, mirrorStats{
					mirror:   r.mirror,
					duration: r.duration,
					success:  true,
				})
			} else {
				ulog.Warn(fmt.Sprintf("镜源检测失败: %s (错误: %v)", r.mirror, r.err))
			}
		}

		ulog.Info(fmt.Sprintf("镜源初始化完成: %d/%d 个镜源可用", availableCount, len(mirrors)))
		if availableCount == 0 {
			ulog.Warn("警告: 没有检测到可用的镜源，服务可能无法正常工作")
		}
	}

	// Stats collector
	stats := monitoring.NewStatsCollector()

	// 创建处理器
	serviceHandler := service.NewHandler(client, base, stats, *accel, cfg.HubMirror.MaxConnPerMirror, cfg.GetChunkSizeInBytes())

	// 注入初始测速数据
	for _, s := range initialStats {
		serviceHandler.InjectMirrorStats(s.mirror, s.duration, s.success)
	}

	// 获取多镜源服务实例（如果已初始化）
	multiMirrorSvc := serviceHandler.GetMultiMirrorService()

	adminHandler := admin.NewHandler(stats, base, *listenAddr, multiMirrorSvc)

	// 设置服务路由
	svcMux := http.NewServeMux()

	// 添加主要服务路由（包含认证功能）
	serviceMux := serviceHandler.SetupRoutes()
	svcMux.Handle("/v2/", serviceMux)

	svc := &http.Server{Addr: *listenAddr, Handler: logRequests(svcMux)}

	// Admin server
	adminMux := adminHandler.SetupRoutes()

	// 添加健康检查路由
	adminMux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		code, err := client.PingV2(r.Context(), base)
		if err != nil {
			http.Error(w, fmt.Sprintf("upstream ping error: %v", err), http.StatusServiceUnavailable)
			return
		}
		if code == 200 || code == 401 { // registry typical
			stats.AddHealth(code)
			fmt.Fprintf(w, "ok upstream_status=%d base=%s", code, base)
			return
		}
		stats.AddHealth(code)
		http.Error(w, fmt.Sprintf("upstream status=%d base=%s", code, base), http.StatusServiceUnavailable)
	})

	admin := &http.Server{Addr: *adminAddr, Handler: logRequests(adminMux)}

	go func() {
		ulog.Info(fmt.Sprintf("service listen on %s, base=%s", *listenAddr, base))
		if err := svc.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			ulog.Fatal(fmt.Sprintf("service server error: %v", err))
		}
	}()
	ulog.Info(fmt.Sprintf("admin listen on %s", *adminAddr))
	if err := admin.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		ulog.Fatal(fmt.Sprintf("admin server error: %v", err))
	}
}

func clientDo(c *registry.Client, req *http.Request) (*http.Response, error) {
	// leverage existing client with timeout settings via exported methods
	// we can't access client.http directly; reuse higher-level flows when possible
	// For generic proxy, do a direct round-trip using a minimal helper via manifest GET for method mapping is not suitable.
	// Implement a tiny adapter through default http.Client; but to keep behavior consistent with registry client,
	// we create a new request and use a short-lived client with similar transport.
	// To avoid duplication, use HeadManifest/GetManifest when applicable; for generic paths, use internal http via a new temp client.
	// Here simplify by using http.DefaultTransport with context timeout set by req.Context().
	// Since registry.Client's Transport is tuned, we can expose a small helper here. For now, fall back to net/http default.
	return http.DefaultClient.Do(req)
}

func logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		dur := time.Since(start)
		ulog.Info(fmt.Sprintf("%s %s %s %.1fms", r.RemoteAddr, r.Method, r.URL.String(), float64(dur.Milliseconds())))
	})
}

// ---- token cache ----

func ioCopy(w http.ResponseWriter, body io.Reader) {
	// Stream response body efficiently
	buf := make([]byte, 32*1024)
	for {
		n, err := body.Read(buf)
		if n > 0 {
			_, _ = w.Write(buf[:n])
		}
		if err != nil {
			break
		}
	}
}

func absDuration(d time.Duration) time.Duration {
	if d < 0 {
		return -d
	}
	return d
}

// 获取上游Token URL
