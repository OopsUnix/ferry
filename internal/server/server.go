package server

import (
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	ulog "docker-relay-service/internal/utils"
)

// StartHTTPSWithRedirect 启动 HTTPS 服务，并在同一端口支持 HTTP 重定向
func StartHTTPSWithRedirect(addr string, handler http.Handler, certFile, keyFile, domain string) error {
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

	// 创建一个用于分发 TLS 连接的 chan listener
	tlsListener := &ChanListener{
		AddrVal: ln.Addr(),
		Ch:      make(chan net.Conn),
	}

	// 启动 HTTPS Server
	server := &http.Server{
		Handler:   handler,
		TLSConfig: tlsConfig,
	}
	go server.Serve(tls.NewListener(tlsListener, tlsConfig))

	ulog.Infof("HTTPS 服务已在 %s 就绪，支持自动重定向", addr)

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
				tlsListener.Ch <- &PrefixConn{Conn: c, FirstByte: firstByte[0]}
			} else {
				// Plain HTTP - 执行重定向
				HandleHTTPRedirect(c, domain)
			}
		}(conn)
	}
}

// HandleHTTPRedirect 处理 HTTP 重定向到 HTTPS
func HandleHTTPRedirect(conn net.Conn, domain string) {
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

// ChanListener 实现 net.Listener，从 channel 中获取连接
type ChanListener struct {
	AddrVal net.Addr
	Ch      chan net.Conn
}

func (l *ChanListener) Accept() (net.Conn, error) {
	c, ok := <-l.Ch
	if !ok {
		return nil, fmt.Errorf("listener closed")
	}
	return c, nil
}
func (l *ChanListener) Close() error   { close(l.Ch); return nil }
func (l *ChanListener) Addr() net.Addr { return l.AddrVal }

// PrefixConn 包装连接以回放首字节
type PrefixConn struct {
	net.Conn
	FirstByte byte
	ReadDone  bool
}

func (c *PrefixConn) Read(b []byte) (int, error) {
	if !c.ReadDone {
		b[0] = c.FirstByte
		c.ReadDone = true
		n, err := c.Conn.Read(b[1:])
		return n + 1, err
	}
	return c.Conn.Read(b)
}

// ListenAndServe 简单的 http.ListenAndServe 封装
func ListenAndServe(addr string, handler http.Handler) error {
	return http.ListenAndServe(addr, handler)
}

// LogRequests HTTP 请求日志中间件
func LogRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 过滤高频管理接口日志
		path := r.URL.Path
		if path == "/stats" || path == "/healthz" || strings.HasPrefix(path, "/static/") {
			next.ServeHTTP(w, r)
			return
		}

		start := time.Now()
		next.ServeHTTP(w, r)
		latency := time.Since(start)

		// 提取来源 IP (去掉端口)
		ip, _, _ := net.SplitHostPort(r.RemoteAddr)
		if ip == "" {
			ip = r.RemoteAddr
		}

		// 格式: [IP] METHOD PATH LATENCY
		ulog.Infof("[%s] %s %s %v", ip, r.Method, path, latency)
	})
}
