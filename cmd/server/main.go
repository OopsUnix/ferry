package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"docker-relay-service/internal/config"
	"docker-relay-service/internal/monitoring"
	"docker-relay-service/internal/registry"
	"docker-relay-service/internal/server/admin"
	"docker-relay-service/internal/server/service"
	ulog "docker-relay-service/internal/utils"

	"gopkg.in/yaml.v3"
)

// runStartupCheck 运行启动检查
func runStartupCheck(configPath string) error {
	if _, err := os.Stat(configPath); os.IsNotExist(err) {
		fmt.Println("检测到配置文件不存在，正在生成模板...")
		defaultCfg := config.DefaultConfig()
		data, err := yaml.Marshal(defaultCfg)
		if err != nil {
			return err
		}
		os.WriteFile(configPath, data, 0644)
		os.MkdirAll("./cert", 0755)
		fmt.Println("已生成 config.yaml 和 cert/ 目录，请配置域名和证书后重启。")
		os.Exit(0)
	}
	return nil
}

// validateCert 校验 SSL 证书与域名是否匹配
func validateCert(domain, certPath, keyPath string) error {
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return err
	}
	x509Cert, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return err
	}
	return x509Cert.VerifyHostname(domain)
}

func main() {
	var (
		configPath  = flag.String("config", "config.yaml", "path to configuration file")
		domain      = flag.String("domain", "", "service domain")
		listenAddr  = flag.String("listen", "", "service listen address")
		mirrorsPath = flag.String("mirrors", "./mirrors.txt", "path to mirrors.txt")
		accel       = flag.Bool("accelerate", true, "enable server-side acceleration")
		best        = flag.Bool("best", true, "check mirror availability on startup")
		workers     = flag.Int("workers", 6, "concurrency for initial health scan")
	)
	flag.Parse()

	runStartupCheck(*configPath)

	if err := config.InitGlobalConfig(*configPath); err != nil {
		fmt.Printf("配置初始化失败: %v\n", err)
		os.Exit(1)
	}
	cfg := config.GetGlobalConfig()

	if *domain != "" {
		cfg.Server.Domain = *domain
	}
	if *listenAddr == "" {
		*listenAddr = fmt.Sprintf("%s:%d", cfg.Server.Host, cfg.Server.Port)
	}

	isHTTPS := false
	var certPath, keyPath string
	if cfg.Server.Domain != "" {
		certPath = filepath.Join(cfg.Server.CertDir, cfg.Server.CertFile)
		keyPath = filepath.Join(cfg.Server.CertDir, cfg.Server.KeyFile)
		if err := validateCert(cfg.Server.Domain, certPath, keyPath); err != nil {
			fmt.Printf("SSL 证书校验失败: %v\n", err)
			os.Exit(1)
		}
		isHTTPS = true
	}

	// 初始化日志
	ulog.InitLoggerWithConfig(ulog.LogConfig{Level: cfg.Log.Level, File: cfg.Log.File})
	ulog.Info("日志系统初始化完成")

	if isHTTPS {
		ulog.Infof("SSL 校验成功，以 HTTPS 模式启动 (域名: %s)", cfg.Server.Domain)
	}

	// 镜源初始化
	if cfg.HubMirror.Enabled {
		config.InitMirrorPool(&cfg.HubMirror)
	}
	mirrors, lerr := config.LoadMirrors(*mirrorsPath)
	if lerr != nil {
		ulog.Warnf("无法加载镜源文件 %s: %v, 将使用默认源", *mirrorsPath, lerr)
	}
	if len(mirrors) == 0 {
		mirrors = []string{"https://registry-1.docker.io"}
	}
	ulog.Infof("加载了 %d 个镜源进行测速基准评估", len(mirrors))

	base := mirrors[0]
	client := registry.NewWithTimeout(30 * time.Second)
	stats := monitoring.NewStatsCollector()

	// 处理器初始化
	serviceHandler := service.NewHandler(client, base, stats, *accel, cfg.HubMirror.MaxConnPerMirror, cfg.GetChunkSizeInBytes())
	serviceHandler.IsHTTPS = isHTTPS

	multiMirrorSvc := serviceHandler.GetMultiMirrorService()
	adminHandler := admin.NewHandler(stats, base, *listenAddr, multiMirrorSvc)

	// 启动镜像基准测试 (集成在 MultiMirrorService 中)
	if *best && multiMirrorSvc != nil {
		multiMirrorSvc.InitialProbe(context.Background(), *workers)
	}

	// 统一路由
	finalMux := http.NewServeMux()
	finalMux.Handle("/v2/", serviceHandler.SetupRoutes())
	finalMux.Handle("/", adminHandler.SetupRoutes())

	// 自定义请求日志包装
	handler := logRequests(finalMux)

	if isHTTPS {
		// 启动全协议 HTTPS 并支持重定向
		err := startHTTPSWithRedirect(*listenAddr, handler, certPath, keyPath, cfg.Server.Domain)
		if err != nil {
			ulog.Fatalf("服务器启动失败: %v", err)
		}
	} else {
		ulog.Infof("正在启动 HTTP 服务于 %s", *listenAddr)
		if err := http.ListenAndServe(*listenAddr, handler); err != nil {
			ulog.Fatalf("HTTP 服务出错: %v", err)
		}
	}
}

// startHTTPSWithRedirect 启动 HTTPS 服务，并在同一端口支持 HTTP 重定向
func startHTTPSWithRedirect(addr string, handler http.Handler, certFile, keyFile, domain string) error {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return err
	}

	tlsConfig := &tls.Config{
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"h2", "http/1.1"},
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}

	ulog.Infof("HTTPS 服务已在 %s 就绪，支持自动重定向", addr)

	// 创建一个用于分发 TLS 连接的 chan listener
	tlsListener := &chanListener{
		addr: ln.Addr(),
		ch:   make(chan net.Conn),
	}

	// 启动 HTTPS Server
	server := &http.Server{
		Handler:   handler,
		TLSConfig: tlsConfig,
	}
	go server.Serve(tls.NewListener(tlsListener, tlsConfig))

	// 主循环嗅探协议
	for {
		conn, err := ln.Accept()
		if err != nil {
			continue
		}
		go func(c net.Conn) {
			firstByte := make([]byte, 1)
			c.SetReadDeadline(time.Now().Add(3 * time.Second))
			n, err := c.Read(firstByte)
			c.SetReadDeadline(time.Time{})

			if err != nil || n == 0 {
				c.Close()
				return
			}

			if firstByte[0] == 0x16 {
				// TLS Handshake - 送入 HTTPS Server
				tlsListener.ch <- &prefixConn{Conn: c, firstByte: firstByte[0]}
			} else {
				// Plain HTTP - 执行重定向
				handleHTTPRedirect(c, domain)
			}
		}(conn)
	}
}

func handleHTTPRedirect(conn net.Conn, domain string) {
	ulog.Infof("检测到来自 %s 的纯 HTTP 请求，重定向到 HTTPS", conn.RemoteAddr())
	_, port, _ := net.SplitHostPort(conn.LocalAddr().String())
	location := fmt.Sprintf("https://%s:%s/", domain, port)
	if port == "443" {
		location = fmt.Sprintf("https://%s/", domain)
	}

	response := fmt.Sprintf("HTTP/1.1 301 Moved Permanently\r\n"+
		"Location: %s\r\n"+
		"Content-Length: 0\r\n"+
		"Connection: close\r\n\r\n", location)
	conn.Write([]byte(response))
	conn.Close()
}

// chanListener 实现 net.Listener，从 channel 中获取连接
type chanListener struct {
	addr net.Addr
	ch   chan net.Conn
}

func (l *chanListener) Accept() (net.Conn, error) {
	c, ok := <-l.ch
	if !ok {
		return nil, fmt.Errorf("listener closed")
	}
	return c, nil
}
func (l *chanListener) Close() error   { close(l.ch); return nil }
func (l *chanListener) Addr() net.Addr { return l.addr }

type prefixConn struct {
	net.Conn
	firstByte byte
	readDone  bool
}

func (c *prefixConn) Read(b []byte) (int, error) {
	if !c.readDone {
		b[0] = c.firstByte
		c.readDone = true
		n, err := c.Conn.Read(b[1:])
		return n + 1, err
	}
	return c.Conn.Read(b)
}

func logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 过滤高频管理接口日志
		path := r.URL.Path
		if path == "/stats" || path == "/healthz" || strings.HasPrefix(path, "/static/") {
			next.ServeHTTP(w, r)
			return
		}

		start := time.Now()
		next.ServeHTTP(w, r)

		// 提取来源 IP (去掉端口)
		ip, _, _ := net.SplitHostPort(r.RemoteAddr)
		if ip == "" {
			ip = r.RemoteAddr
		}

		ulog.Infof("[%s] %s %s %v", ip, r.Method, path, time.Since(start))
	})
}
