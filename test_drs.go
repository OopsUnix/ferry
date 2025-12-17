package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"
)

// BlobInfoTestClient 专注于blob信息输出的测试客户端
type BlobInfoTestClient struct {
	baseURL    string
	httpClient *http.Client
	token      string
	// 并发控制
	maxConcurrency int
	semaphore      chan struct{}
}

// Token 响应结构
type TokenResponse struct {
	Token       string `json:"token"`
	AccessToken string `json:"access_token"`
	ExpiresIn   int    `json:"expires_in"`
	IssuedAt    string `json:"issued_at"`
}

// Manifest 结构
type Manifest struct {
	SchemaVersion int    `json:"schemaVersion"`
	MediaType     string `json:"mediaType"`
	Config        struct {
		MediaType string `json:"mediaType"`
		Size      int64  `json:"size"`
		Digest    string `json:"digest"`
	} `json:"config"`
	Layers []struct {
		MediaType string `json:"mediaType"`
		Size      int64  `json:"size"`
		Digest    string `json:"digest"`
	} `json:"layers"`
}

// ManifestList 结构 (用于多平台镜像)
type ManifestList struct {
	SchemaVersion int    `json:"schemaVersion"`
	MediaType     string `json:"mediaType"`
	Manifests     []struct {
		MediaType string `json:"mediaType"`
		Size      int64  `json:"size"`
		Digest    string `json:"digest"`
		Platform  struct {
			Architecture string `json:"architecture"`
			OS           string `json:"os"`
		} `json:"platform"`
	} `json:"manifests"`
}

// OCIImageIndex 结构 (用于OCI格式的多平台镜像)
type OCIImageIndex struct {
	SchemaVersion int    `json:"schemaVersion"`
	MediaType     string `json:"mediaType"`
	Manifests     []struct {
		MediaType string `json:"mediaType"`
		Size      int64  `json:"size"`
		Digest    string `json:"digest"`
		Platform  struct {
			Architecture string `json:"architecture"`
			OS           string `json:"os"`
		} `json:"platform"`
		Annotations map[string]string `json:"annotations,omitempty"`
	} `json:"manifests"`
}

// AuthInfo 认证信息结构
type AuthInfo struct {
	Realm   string
	Service string
	Scope   string
}

// BlobInfo 层文件信息结构
type BlobInfo struct {
	Index       int           `json:"index"`
	Digest      string        `json:"digest"`
	Size        int64         `json:"size"`
	MediaType   string        `json:"mediaType"`
	DownloadURL string        `json:"downloadUrl"`
	StartTime   time.Time     `json:"startTime"`
	EndTime     time.Time     `json:"endTime"`
	Duration    time.Duration `json:"duration"`
	ActualSize  int64         `json:"actualSize"`
	SHA256Hash  string        `json:"sha256Hash"`
	IsValid     bool          `json:"isValid"`
	Error       string        `json:"error,omitempty"`
	// 新增字段用于并发下载监控
	DownloadSpeed float64 `json:"downloadSpeed"` // bytes/second
	Progress      float64 `json:"progress"`      // 0-100
}

// DownloadProgress 下载进度信息
type DownloadProgress struct {
	LayerIndex    int
	Digest        string
	Downloaded    int64
	Total         int64
	Speed         float64 // bytes/second
	Progress      float64 // 0-100
	Status        string  // downloading, completed, failed
	Error         string
	StartTime     time.Time // 下载开始时间
	IsValid       bool      // 完整性校验结果
}

// ConcurrentDownloadStats 并发下载统计
type ConcurrentDownloadStats struct {
	TotalLayers      int
	CompletedLayers  int
	FailedLayers     int
	ActiveDownloads  int
	TotalSize        int64
	DownloadedSize   int64
	OverallProgress  float64
	AverageSpeed     float64
	StartTime        time.Time
	ElapsedTime      time.Duration
}

// StreamingHashWriter 流式哈希计算器
type StreamingHashWriter struct {
	hasher      hash.Hash
	totalBytes  int64
	onProgress  func(downloaded int64, total int64, speed float64)
	startTime   time.Time
	lastUpdate  time.Time
	lastBytes   int64
}

// NewStreamingHashWriter 创建流式哈希计算器
func NewStreamingHashWriter(onProgress func(int64, int64, float64)) *StreamingHashWriter {
	hasher := sha256.New()
	now := time.Now()
	return &StreamingHashWriter{
		hasher:     hasher,
		onProgress: onProgress,
		startTime:  now,
		lastUpdate: now,
	}
}

// Write 实现io.Writer接口，支持流式哈希计算和进度回调
func (w *StreamingHashWriter) Write(p []byte) (n int, err error) {
	n, err = w.hasher.Write(p)
	if err != nil {
		return n, err
	}
	
	w.totalBytes += int64(n)
	
	// 每100ms更新一次进度
	now := time.Now()
	if now.Sub(w.lastUpdate) >= 100*time.Millisecond {
		elapsed := now.Sub(w.startTime).Seconds()
		if elapsed > 0 {
			speed := float64(w.totalBytes-w.lastBytes) / now.Sub(w.lastUpdate).Seconds()
			if w.onProgress != nil {
				w.onProgress(w.totalBytes, 0, speed) // total在外部设置
			}
			w.lastUpdate = now
			w.lastBytes = w.totalBytes
		}
	}
	
	return n, nil
}

// Sum 获取最终哈希值
func (w *StreamingHashWriter) Sum() []byte {
	return w.hasher.Sum(nil)
}

// GetTotalBytes 获取总字节数
func (w *StreamingHashWriter) GetTotalBytes() int64 {
	return w.totalBytes
}

// NewBlobInfoTestClient 创建新的测试客户端
func NewBlobInfoTestClient(baseURL string) *BlobInfoTestClient {
	maxConcurrency := 4 // 模拟Docker客户端的典型并发数
	return &BlobInfoTestClient{
		baseURL: baseURL,
		httpClient: &http.Client{
			Timeout: 60 * time.Second, // 增加超时时间以支持大文件下载
		},
		maxConcurrency: maxConcurrency,
		semaphore:      make(chan struct{}, maxConcurrency),
	}
}

// FormatSize 格式化文件大小
func FormatSize(bytes int64) string {
	const unit = 1024
	if bytes < unit {
		return fmt.Sprintf("%d B", bytes)
	}
	div, exp := int64(unit), 0
	for n := bytes / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(bytes)/float64(div), "KMGTPE"[exp])
}

// FormatDuration 格式化持续时间
func FormatDuration(d time.Duration) string {
	if d < time.Millisecond {
		return fmt.Sprintf("%.2fμs", float64(d.Nanoseconds())/1000)
	} else if d < time.Second {
		return fmt.Sprintf("%.2fms", float64(d.Nanoseconds())/1000000)
	} else {
		return fmt.Sprintf("%.2fs", d.Seconds())
	}
}

// FormatSpeed 格式化下载速度
func FormatSpeed(bytesPerSecond float64) string {
	return FormatSize(int64(bytesPerSecond)) + "/s"
}

func main() {
	fmt.Println("🚀 Docker Relay Service 并发下载功能测试")
	fmt.Println(strings.Repeat("=", 80))

	client := NewBlobInfoTestClient("http://localhost:8080")
	ctx := context.Background()

	// 测试参数
	testRepo := "library/nginx"
	testTag := "alpine"
	testPlatform := "linux/amd64"

	// 步骤1: 测试 /v2/ 路由
	fmt.Println("\n📋 步骤1: 测试 /v2/ 路由...")
	v2Status, authInfo, err := client.testV2Endpoint(ctx)
	if err != nil {
		fmt.Printf("❌ /v2/ 路由测试失败: %v\n", err)
		return
	}
	
	if v2Status == 200 {
		fmt.Println("   响应状态码：200，无需认证")
		fmt.Println("✅ /v2/ 路由测试正常")
	} else if v2Status == 401 && authInfo != nil {
		fmt.Println("   响应状态码：401，需处理Bearer Token认证")
		fmt.Printf("   认证信息: realm=%s, service=%s\n", authInfo.Realm, authInfo.Service)
		
		// 尝试获取Token
		token, err := client.getToken(ctx, authInfo, testRepo)
		if err != nil {
			fmt.Printf("   Token获取失败: %v\n", err)
			fmt.Println("❌ /v2/ 路由测试失败")
			return
		} else {
			// 保存Token到客户端实例中，供后续请求使用
			client.token = token
			fmt.Printf("   Token获取成功: \n%s\n", token)
			fmt.Println("✅ /v2/ 路由测试正常")
		}
	} else {
		fmt.Printf("   响应状态码：%d，未知状态\n", v2Status)
		fmt.Println("❌ /v2/ 路由测试失败")
		return
	}

	// 步骤2: 获取Manifest
	fmt.Println("\n📋 步骤2: 获取镜像Manifest...")
	fmt.Printf("   仓库: %s\n", testRepo)
	fmt.Printf("   标签: %s\n", testTag)
	fmt.Printf("   平台: %s\n", testPlatform)
	
	manifest, err := client.getManifest(ctx, testRepo, testTag, testPlatform)
	if err != nil {
		fmt.Printf("❌ Manifest获取失败: %v\n", err)
		// 如果是认证问题，继续其他测试
		if !strings.Contains(err.Error(), "401") {
			return
		}
		fmt.Println("   由于认证问题，无法继续层文件分析测试")
		return
	}
	
	fmt.Printf("✅ Manifest获取成功\n")
	fmt.Printf("   Schema版本: %d\n", manifest.SchemaVersion)
	fmt.Printf("   媒体类型: %s\n", manifest.MediaType)
	fmt.Printf("   配置大小: %s\n", FormatSize(manifest.Config.Size))
	fmt.Printf("   层数量: %d\n", len(manifest.Layers))

	// 步骤3: 并发下载和分析各层文件
	fmt.Println("\n📋 步骤3: 并发下载和分析各层文件...")
	fmt.Printf("   并发数: %d\n", client.maxConcurrency)
	fmt.Printf("   层文件: %d\n", 
		len(manifest.Layers))
	fmt.Printf("   总大小: %s\n", 
		FormatSize(func() int64 {
			var total int64
			for _, layer := range manifest.Layers {
				total += layer.Size
			}
			return total
		}()))
	fmt.Println(strings.Repeat("-", 80))
	
	// 启动并发下载
	blobInfos, stats := client.downloadBlobsConcurrently(ctx, testRepo, manifest.Layers)
	
	fmt.Printf("\n🎯 并发下载完成！\n")
	fmt.Printf("📈 并发下载统计:\n")
	fmt.Printf("   • 总层数: %d\n", stats.TotalLayers)
	fmt.Printf("   • 成功: %d\n", stats.CompletedLayers)
	fmt.Printf("   • 失败: %d\n", stats.FailedLayers)
	fmt.Printf("   • 总大小: %s\n", FormatSize(stats.TotalSize))
	fmt.Printf("   • 已下载: %s\n", FormatSize(stats.DownloadedSize))
	fmt.Printf("   • 总耗时: %s\n", FormatDuration(stats.ElapsedTime))
	fmt.Printf("   • 平均速度: %s\n", FormatSpeed(stats.AverageSpeed))
	fmt.Printf("   • 整体进度: %.1f%%\n", stats.OverallProgress)
	
	// 并发效率分析
	if len(blobInfos) > 1 {
		serialTime := calculateSerialTime(blobInfos)
		efficiency := (serialTime.Seconds() / stats.ElapsedTime.Seconds()) * 100
		fmt.Printf("   • 并发效率: %.1f%% (相比串行下载)\n", efficiency)
	}

	fmt.Println("\n" + strings.Repeat("=", 80))

	fmt.Println("\n🎉 Docker Relay Service 并发下载功能测试完成!")
}

// testV2Endpoint 测试 /v2/ 端点
func (c *BlobInfoTestClient) testV2Endpoint(ctx context.Context) (int, *AuthInfo, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", c.baseURL+"/v2/", nil)
	if err != nil {
		return 0, nil, fmt.Errorf("创建请求失败: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("请求失败: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == 401 {
		authHeader := resp.Header.Get("Www-Authenticate")
		if authHeader != "" {
			authInfo := parseWwwAuthenticate(authHeader)
			return resp.StatusCode, authInfo, nil
		}
	}

	return resp.StatusCode, nil, nil
}

// parseWwwAuthenticate 解析 WWW-Authenticate 头
func parseWwwAuthenticate(header string) *AuthInfo {
	authInfo := &AuthInfo{}
	
	realmRegex := regexp.MustCompile(`realm="([^"]+)"`)
	serviceRegex := regexp.MustCompile(`service="([^"]+)"`)
	scopeRegex := regexp.MustCompile(`scope="([^"]+)"`)
	
	if matches := realmRegex.FindStringSubmatch(header); len(matches) > 1 {
		authInfo.Realm = matches[1]
	}
	if matches := serviceRegex.FindStringSubmatch(header); len(matches) > 1 {
		authInfo.Service = matches[1]
	}
	if matches := scopeRegex.FindStringSubmatch(header); len(matches) > 1 {
		authInfo.Scope = matches[1]
	}
	
	return authInfo
}

// getToken 获取Bearer Token
func (c *BlobInfoTestClient) getToken(ctx context.Context, authInfo *AuthInfo, repo string) (string, error) {
	tokenURL := authInfo.Realm
	params := url.Values{}
	params.Set("service", authInfo.Service)
	params.Set("scope", fmt.Sprintf("repository:%s:pull", repo))
	
	if strings.Contains(tokenURL, "?") {
		tokenURL += "&" + params.Encode()
	} else {
		tokenURL += "?" + params.Encode()
	}

	req, err := http.NewRequestWithContext(ctx, "GET", tokenURL, nil)
	if err != nil {
		return "", err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		body, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("Token请求失败，状态码: %d, 响应: %s", resp.StatusCode, string(body))
	}

	var tokenResp TokenResponse
	if err := json.NewDecoder(resp.Body).Decode(&tokenResp); err != nil {
		return "", err
	}

	// 优先使用token字段，如果没有则使用access_token
	if tokenResp.Token != "" {
		return tokenResp.Token, nil
	}
	return tokenResp.AccessToken, nil
}

// getManifest 获取镜像Manifest
func (c *BlobInfoTestClient) getManifest(ctx context.Context, repo, tag, platform string) (*Manifest, error) {
	manifestURL := fmt.Sprintf("%s/v2/%s/manifests/%s", c.baseURL, repo, tag)
	
	req, err := http.NewRequestWithContext(ctx, "GET", manifestURL, nil)
	if err != nil {
		return nil, fmt.Errorf("创建Manifest请求失败: %w", err)
	}

	// 设置Accept头以获取正确的manifest格式
	req.Header.Set("Accept", "application/vnd.docker.distribution.manifest.v2+json,application/vnd.docker.distribution.manifest.list.v2+json")
	
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("Manifest请求失败: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("Manifest请求失败，状态码: %d", resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("读取Manifest响应失败: %w", err)
	}

	// 首先尝试解析为ManifestList (Docker格式)
	var manifestList ManifestList
	if err := json.Unmarshal(body, &manifestList); err == nil && manifestList.SchemaVersion > 0 && 
		manifestList.MediaType == "application/vnd.docker.distribution.manifest.list.v2+json" {
		// 如果是Docker格式的ManifestList，查找指定平台的manifest
		for _, m := range manifestList.Manifests {
			if fmt.Sprintf("%s/%s", m.Platform.OS, m.Platform.Architecture) == platform {
				return c.getManifestByDigest(ctx, repo, m.Digest)
			}
		}
		return nil, fmt.Errorf("未找到平台 %s 的manifest", platform)
	}

	// 尝试解析为OCI Image Index
	var ociIndex OCIImageIndex
	if err := json.Unmarshal(body, &ociIndex); err == nil && ociIndex.SchemaVersion > 0 && 
		ociIndex.MediaType == "application/vnd.oci.image.index.v1+json" {
		// 如果是OCI格式的Image Index，查找指定平台的manifest
		for _, m := range ociIndex.Manifests {
			// 跳过attestation manifest（这些不是实际的镜像manifest）
			if m.Platform.Architecture == "unknown" && m.Platform.OS == "unknown" {
				continue
			}
			if fmt.Sprintf("%s/%s", m.Platform.OS, m.Platform.Architecture) == platform {
				return c.getManifestByDigest(ctx, repo, m.Digest)
			}
		}
		return nil, fmt.Errorf("未找到平台 %s 的manifest", platform)
	}

	// 直接解析为Manifest
	var manifest Manifest
	if err := json.Unmarshal(body, &manifest); err != nil {
		return nil, fmt.Errorf("解析Manifest失败: %w", err)
	}

	return &manifest, nil
}

// getManifestByDigest 通过摘要获取Manifest
func (c *BlobInfoTestClient) getManifestByDigest(ctx context.Context, repo, digest string) (*Manifest, error) {
	manifestURL := fmt.Sprintf("%s/v2/%s/manifests/%s", c.baseURL, repo, digest)
	fmt.Printf("   正在请求digest manifest: %s\n", manifestURL)
	
	req, err := http.NewRequestWithContext(ctx, "GET", manifestURL, nil)
	if err != nil {
		return nil, fmt.Errorf("创建Manifest请求失败: %w", err)
	}

	req.Header.Set("Accept", "application/vnd.docker.distribution.manifest.v2+json,application/vnd.oci.image.manifest.v1+json")
	
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("Manifest请求失败: %w", err)
	}
	defer resp.Body.Close()

	fmt.Printf("   Digest manifest响应状态码: %d\n", resp.StatusCode)
	if resp.StatusCode != 200 {
		// 读取响应体以获取更多错误信息
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("Manifest请求失败，状态码: %d, 响应: %s", resp.StatusCode, string(body))
	}

	var manifest Manifest
	if err := json.NewDecoder(resp.Body).Decode(&manifest); err != nil {
		return nil, fmt.Errorf("解析Manifest失败: %w", err)
	}

	return &manifest, nil
}

// downloadBlobsConcurrently 并发下载所有blob文件
func (c *BlobInfoTestClient) downloadBlobsConcurrently(ctx context.Context, repo string, layers []struct {
	MediaType string `json:"mediaType"`
	Size      int64  `json:"size"`
	Digest    string `json:"digest"`
}) ([]BlobInfo, ConcurrentDownloadStats) {
	
	stats := ConcurrentDownloadStats{
		TotalLayers: len(layers),
		StartTime:   time.Now(),
	}
	
	// 计算总大小
	for _, layer := range layers {
		stats.TotalSize += layer.Size
	}
	
	// 创建结果通道和进度通道
	resultChan := make(chan BlobInfo, len(layers))
	progressChan := make(chan DownloadProgress, len(layers)*10) // 缓冲更多进度更新
	
	// 启动进度监控goroutine
	var progressWg sync.WaitGroup
	progressWg.Add(1)
	go c.monitorProgress(progressChan, &stats, &progressWg)
	
	// 启动并发下载
	var downloadWg sync.WaitGroup
	for i, layer := range layers {
		downloadWg.Add(1)
		go func(index int, layer struct {
			MediaType string `json:"mediaType"`
			Size      int64  `json:"size"`
			Digest    string `json:"digest"`
		}) {
			defer downloadWg.Done()
			
			// 获取信号量
			c.semaphore <- struct{}{}
			defer func() { <-c.semaphore }()
			
			// 下载blob文件
			blobInfo := c.downloadAndAnalyzeBlobStreaming(ctx, repo, layer.Digest, layer.Size, index+1, layer.MediaType, progressChan)
			resultChan <- blobInfo
			
		}(i, layer)
	}
	
	// 等待所有下载完成
	downloadWg.Wait()
	close(resultChan)
	close(progressChan)
	
	// 等待进度监控完成
	progressWg.Wait()
	
	// 收集结果
	blobInfos := make([]BlobInfo, 0, len(layers))
	for blobInfo := range resultChan {
		blobInfos = append(blobInfos, blobInfo)
		
		if blobInfo.Error == "" {
			stats.CompletedLayers++
			stats.DownloadedSize += blobInfo.ActualSize
		} else {
			stats.FailedLayers++
		}
	}
	
	// 按索引排序结果
	for i := 0; i < len(blobInfos)-1; i++ {
		for j := i + 1; j < len(blobInfos); j++ {
			if blobInfos[i].Index > blobInfos[j].Index {
				blobInfos[i], blobInfos[j] = blobInfos[j], blobInfos[i]
			}
		}
	}
	
	// 计算最终统计
	stats.ElapsedTime = time.Since(stats.StartTime)
	if stats.ElapsedTime.Seconds() > 0 {
		stats.AverageSpeed = float64(stats.DownloadedSize) / stats.ElapsedTime.Seconds()
	}
	stats.OverallProgress = float64(stats.DownloadedSize) / float64(stats.TotalSize) * 100
	
	return blobInfos, stats
}

// downloadAndAnalyzeBlobStreaming 流式下载并分析blob文件
func (c *BlobInfoTestClient) downloadAndAnalyzeBlobStreaming(ctx context.Context, repo, digest string, expectedSize int64, index int, mediaType string, progressChan chan<- DownloadProgress) BlobInfo {
	blobInfo := BlobInfo{
		Index:     index,
		Digest:    digest,
		Size:      expectedSize,
		MediaType: mediaType,
		StartTime: time.Now(),
	}

	// 构建下载URL
	blobURL := fmt.Sprintf("%s/v2/%s/blobs/%s", c.baseURL, repo, digest)
	blobInfo.DownloadURL = blobURL

	// 发送开始下载的进度更新
	startTime := time.Now()
	progressChan <- DownloadProgress{
		LayerIndex: index,
		Digest:     digest,
		Downloaded: 0,
		Total:      expectedSize,
		Progress:   0,
		Status:     "downloading",
		StartTime:  startTime,
	}

	// 创建HTTP请求
	req, err := http.NewRequestWithContext(ctx, "GET", blobURL, nil)
	if err != nil {
		blobInfo.Error = fmt.Sprintf("创建请求失败: %v", err)
		blobInfo.EndTime = time.Now()
		blobInfo.Duration = blobInfo.EndTime.Sub(blobInfo.StartTime)
		
		progressChan <- DownloadProgress{
			LayerIndex: index,
			Digest:     digest,
			Status:     "failed",
			Error:      blobInfo.Error,
		}
		return blobInfo
	}

	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}

	// 发送请求
	resp, err := c.httpClient.Do(req)
	if err != nil {
		blobInfo.Error = fmt.Sprintf("请求失败: %v", err)
		blobInfo.EndTime = time.Now()
		blobInfo.Duration = blobInfo.EndTime.Sub(blobInfo.StartTime)
		
		progressChan <- DownloadProgress{
			LayerIndex: index,
			Digest:     digest,
			Status:     "failed",
			Error:      blobInfo.Error,
		}
		return blobInfo
	}
	defer resp.Body.Close()

	// 检查状态码
	if resp.StatusCode != http.StatusOK {
		blobInfo.Error = fmt.Sprintf("下载失败，状态码: %d", resp.StatusCode)
		blobInfo.EndTime = time.Now()
		blobInfo.Duration = blobInfo.EndTime.Sub(blobInfo.StartTime)
		
		progressChan <- DownloadProgress{
			LayerIndex: index,
			Digest:     digest,
			Status:     "failed",
			Error:      blobInfo.Error,
		}
		return blobInfo
	}

	// 创建流式哈希写入器
	streamWriter := NewStreamingHashWriter(func(downloaded, total int64, speed float64) {
		progressChan <- DownloadProgress{
			LayerIndex: index,
			Digest:     digest,
			Downloaded: downloaded,
			Total:      total,
			Speed:      speed,
			Progress:   float64(downloaded) / float64(total) * 100,
			Status:     "downloading",
			StartTime:  startTime,
		}
	})

	// 读取并计算哈希
	actualSize, err := io.Copy(streamWriter, resp.Body)
	if err != nil {
		blobInfo.Error = fmt.Sprintf("读取数据失败: %v", err)
		blobInfo.EndTime = time.Now()
		blobInfo.Duration = blobInfo.EndTime.Sub(blobInfo.StartTime)
		
		progressChan <- DownloadProgress{
			LayerIndex: index,
			Digest:     digest,
			Status:     "failed",
			Error:      blobInfo.Error,
		}
		return blobInfo
	}

	blobInfo.EndTime = time.Now()
	blobInfo.Duration = blobInfo.EndTime.Sub(blobInfo.StartTime)
	blobInfo.ActualSize = actualSize
	blobInfo.SHA256Hash = hex.EncodeToString(streamWriter.Sum())

	// 计算下载速度
	if blobInfo.Duration.Seconds() > 0 {
		blobInfo.DownloadSpeed = float64(blobInfo.ActualSize) / blobInfo.Duration.Seconds()
	}

	// 验证完整性
	expectedHash := strings.TrimPrefix(digest, "sha256:")
	blobInfo.IsValid = (blobInfo.SHA256Hash == expectedHash) && (blobInfo.ActualSize == expectedSize)
	blobInfo.Progress = 100.0

	// 如果校验失败，设置错误信息
	if !blobInfo.IsValid {
		if blobInfo.SHA256Hash != expectedHash {
			blobInfo.Error = "完整性校验失败"
		}
	}

	// 发送最终进度更新
	progressChan <- DownloadProgress{
		LayerIndex: index,
		Digest:     digest,
		Downloaded: actualSize,
		Total:      expectedSize,
		Speed:      blobInfo.DownloadSpeed,
		Progress:   100.0,
		Status:     "completed",
		Error:      blobInfo.Error,
		StartTime:  startTime,
		IsValid:    blobInfo.IsValid,
	}

	return blobInfo
}

// monitorProgress 监控下载进度
func (c *BlobInfoTestClient) monitorProgress(progressChan <-chan DownloadProgress, stats *ConcurrentDownloadStats, wg *sync.WaitGroup) {
	defer wg.Done()
	
	activeDownloads := make(map[int]*DownloadProgress)
	threadCounter := 1
	threadMap := make(map[int]int) // layerIndex -> threadId
	
	for progress := range progressChan {
		layerIndex := progress.LayerIndex
		
		// 为新的下载分配线程ID
		if _, exists := threadMap[layerIndex]; !exists {
			threadMap[layerIndex] = threadCounter
			threadCounter++
		}
		
		threadId := threadMap[layerIndex]
		
		// 处理不同状态的进度更新
		switch progress.Status {
		case "downloading":
			if progress.Downloaded == 0 {
				// 开始下载
				fmt.Printf("   [线程 %d] 开始下载：层文件 %d，摘要：%s，大小：%s\n", 
					threadId, layerIndex, progress.Digest, FormatSize(progress.Total))
			}
			
		case "completed":
			// 下载完成
			duration := time.Since(activeDownloads[layerIndex].StartTime)
			verificationStatus := "通过"
			if !progress.IsValid {
				verificationStatus = "失败"
			}
			fmt.Printf("   [线程 %d] 下载完成：层文件 %d，校验：%s | 大小：%s | 速度: %s | 耗时: %s\n", 
				threadId, layerIndex, verificationStatus, FormatSize(progress.Downloaded), 
				FormatSpeed(progress.Speed), FormatDuration(duration))
			
		case "failed":
			// 下载失败
			fmt.Printf("   [线程 %d] 下载失败：层文件 %d，错误：%s\n", 
				threadId, layerIndex, progress.Error)
		}
		
		// 更新进度记录，添加开始时间
		if progress.Downloaded == 0 && progress.Status == "downloading" {
			progress.StartTime = time.Now()
		}
		activeDownloads[layerIndex] = &progress
	}
}

// printOverallProgress 打印整体进度
func (c *BlobInfoTestClient) printOverallProgress(activeDownloads map[int]*DownloadProgress, stats *ConcurrentDownloadStats) {
	var totalDownloaded int64
	var totalSpeed float64
	activeCount := 0
	
	for _, progress := range activeDownloads {
		if progress.Status == "downloading" {
			activeCount++
			totalSpeed += progress.Speed
		}
		totalDownloaded += progress.Downloaded
	}
	
	overallProgress := float64(totalDownloaded) / float64(stats.TotalSize) * 100
	
	fmt.Printf("\r📊 整体进度: %.1f%% | 活跃下载: %d | 总速度: %s | 已下载: %s/%s",
		overallProgress,
		activeCount,
		FormatSpeed(totalSpeed),
		FormatSize(totalDownloaded),
		FormatSize(stats.TotalSize))
	
	if overallProgress >= 100.0 {
		fmt.Println() // 完成时换行
	}
}

// calculateSerialTime 计算串行下载所需时间
func calculateSerialTime(blobInfos []BlobInfo) time.Duration {
	var totalTime time.Duration
	for _, info := range blobInfos {
		if info.Error == "" {
			totalTime += info.Duration
		}
	}
	return totalTime
}

// countSuccessfulDownloads 统计成功下载的层数
func countSuccessfulDownloads(blobInfos []BlobInfo) int {
	count := 0
	for _, info := range blobInfos {
		if info.Error == "" {
			count++
		}
	}
	return count
}

// countFailedDownloads 统计失败下载的层数
func countFailedDownloads(blobInfos []BlobInfo) int {
	count := 0
	for _, info := range blobInfos {
		if info.Error != "" {
			count++
		}
	}
	return count
}

// calculateIntegrityPassRate 计算完整性校验通过率
func calculateIntegrityPassRate(blobInfos []BlobInfo) float64 {
	if len(blobInfos) == 0 {
		return 0
	}
	
	passCount := 0
	for _, info := range blobInfos {
		if info.Error == "" && info.IsValid {
			passCount++
		}
	}
	
	return float64(passCount) / float64(len(blobInfos)) * 100
}