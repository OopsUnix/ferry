// engine_test.go 通过模拟上游镜像源对下载引擎进行端到端验证：
// 分片大小日志正确性、日志分级规范 (分片级细节仅 Trace 输出)、流式合并与哈希校验。

package core

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/oopsunix/ferry/internal/config"
	"github.com/oopsunix/ferry/internal/engine/model"
	"github.com/sirupsen/logrus"
)

// fakeProvider 模拟业务模块的资源提供者
type fakeProvider struct {
	meta  *model.ResourceMetadata
	nodes []string
}

func (f *fakeProvider) GetModule() string { return "test" }

func (f *fakeProvider) GetMetadata(ctx context.Context, id string) (*model.ResourceMetadata, error) {
	return f.meta, nil
}

func (f *fakeProvider) GetNodes(ctx context.Context, id string) ([]string, error) {
	return f.nodes, nil
}

func (f *fakeProvider) PrepareRequest(ctx context.Context, req *http.Request, node string, resourceID string) error {
	return nil
}

func (f *fakeProvider) OnCompleted(ctx context.Context, id string, localPath string) error {
	return nil
}

// newRangeServer 启动一个支持 Range 请求的模拟上游，返回服务器与完整内容
func newRangeServer(t *testing.T, size int64) (*httptest.Server, []byte, string) {
	t.Helper()
	content := make([]byte, size)
	if _, err := rand.Read(content); err != nil {
		t.Fatalf("生成测试数据失败: %v", err)
	}
	sum := fmt.Sprintf("sha256:%x", sha256.Sum256(content))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rangeHeader := r.Header.Get("Range")
		if rangeHeader == "" {
			w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
			w.Write(content)
			return
		}
		parts := strings.SplitN(strings.TrimPrefix(rangeHeader, "bytes="), "-", 2)
		start, _ := strconv.ParseInt(parts[0], 10, 64)
		end, _ := strconv.ParseInt(parts[1], 10, 64)
		if end >= size {
			end = size - 1
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, size))
		w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
		w.WriteHeader(http.StatusPartialContent)
		w.Write(content[start : end+1])
	}))
	t.Cleanup(srv.Close)
	return srv, content, sum
}

// captureLogs 重定向 logrus 输出到缓冲区并设置级别，返回恢复函数与缓冲区
func captureLogs(t *testing.T, level logrus.Level) (*bytes.Buffer, func()) {
	t.Helper()
	var buf bytes.Buffer
	oldOut := logrus.StandardLogger().Out
	oldLevel := logrus.GetLevel()
	logrus.SetOutput(&buf)
	logrus.SetLevel(level)
	return &buf, func() {
		logrus.SetOutput(oldOut)
		logrus.SetLevel(oldLevel)
	}
}

// tempCacheDir 创建缓存临时目录。信誉库关闭时的最后一次异步落盘可能与
// Windows 目录删除竞态，因此容忍清理失败 (仅测试环境)。
func tempCacheDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "engine-cache-*")
	if err != nil {
		t.Fatalf("创建临时目录失败: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

const blobSize = 64 << 20 // 64MB → 自适应分片为最小片 4MB，共 16 片

// TestEngineDownloadLogLevelsAndChunkLog 验证:
// 1. Info 级别日志正确显示自适应分片大小与分片数 (任务1.2)
// 2. 分片级细节 (分片分配/分片下载成功) 仅在 Trace 级别输出, Info 级别日志量显著降低 (任务2.2)
// 3. 下载结果哈希校验正确
func TestEngineDownloadLogLevelsAndChunkLog(t *testing.T) {
	srv, _, sum := newRangeServer(t, blobSize)

	// ---------- 第一遍: Info 级别 ----------
	cacheDir1 := tempCacheDir(t)
	engine1, err := NewDownloadEngine(cacheDir1, 64, config.EngineConfig{MaxConcurrency: 8, SliceSizeKB: 4096})
	if err != nil {
		t.Fatalf("创建引擎失败: %v", err)
	}
	defer engine1.Close()

	buf1, restore1 := captureLogs(t, logrus.InfoLevel)
	prov := &fakeProvider{
		meta:  &model.ResourceMetadata{ID: "test-blob-0001", Size: blobSize, Checksum: sum, SupportRange: true},
		nodes: []string{srv.URL},
	}
	err = engine1.DownloadAndStream(context.Background(), prov, "test-blob-0001", io.Discard)
	restore1()
	if err != nil {
		t.Fatalf("Info 级别下载失败: %v", err)
	}

	infoLogs := buf1.String()
	// 验证分片大小日志: 64MB/32=2MB → 向上取整 2MB? 64MB > 4MB*32=128MB? 否 → MinSlice 4MB, 16 片
	if !strings.Contains(infoLogs, "开始下载 Blob 分片") {
		t.Errorf("Info 级别应输出 Blob 下载开始日志 (含分片大小), 实际: %s", infoLogs)
	}
	if !strings.Contains(infoLogs, "4.0 MB") || !strings.Contains(infoLogs, "共 16 片") {
		t.Errorf("分片大小日志应显示 4.0 MB 与共 16 片, 实际: %s", infoLogs)
	}
	// 分片级细节不得在 Info 级别出现
	for _, forbidden := range []string{"分片分配", "分片下载成功", "Blob Partitioning Strategy"} {
		if strings.Contains(infoLogs, forbidden) {
			t.Errorf("Info 级别不应输出分片级细节 %q", forbidden)
		}
	}
	infoLineCount := strings.Count(infoLogs, "\n")

	// ---------- 第二遍: Trace 级别 ----------
	cacheDir2 := tempCacheDir(t)
	engine2, err := NewDownloadEngine(cacheDir2, 64, config.EngineConfig{MaxConcurrency: 8, SliceSizeKB: 4096})
	if err != nil {
		t.Fatalf("创建引擎失败: %v", err)
	}
	defer engine2.Close()

	buf2, restore2 := captureLogs(t, logrus.TraceLevel)
	prov2 := &fakeProvider{
		meta:  &model.ResourceMetadata{ID: "test-blob-0002", Size: blobSize, Checksum: sum, SupportRange: true},
		nodes: []string{srv.URL},
	}
	err = engine2.DownloadAndStream(context.Background(), prov2, "test-blob-0002", io.Discard)
	restore2()
	if err != nil {
		t.Fatalf("Trace 级别下载失败: %v", err)
	}

	traceLogs := buf2.String()
	if !strings.Contains(traceLogs, "分片分配") || !strings.Contains(traceLogs, "分片下载成功") {
		t.Errorf("Trace 级别应可查看分片级详细信息, 实际日志行数: %d", strings.Count(traceLogs, "\n"))
	}
	traceLineCount := strings.Count(traceLogs, "\n")

	// Info 级别相对 Trace 级别的日志量削减率 (任务2.2: 分片细节全部下沉后削减 >80%)
	reduction := 1.0 - float64(infoLineCount)/float64(traceLineCount)
	if reduction < 0.8 {
		t.Errorf("Info 级别日志量削减率应 >= 80%%, 实际: Info %d 行 / Trace %d 行 = 削减 %.1f%%",
			infoLineCount, traceLineCount, reduction*100)
	}
	t.Logf("日志量对比: Info %d 行, Trace %d 行, 削减 %.1f%%", infoLineCount, traceLineCount, reduction*100)
}

// TestEngineCacheHit 验证缓存命中路径 (重复下载同一资源走 CAS 命中)
func TestEngineCacheHit(t *testing.T) {
	srv, _, sum := newRangeServer(t, 4<<20)
	cacheDir := tempCacheDir(t)
	engine, err := NewDownloadEngine(cacheDir, 64, config.EngineConfig{MaxConcurrency: 4, SliceSizeKB: 4096})
	if err != nil {
		t.Fatalf("创建引擎失败: %v", err)
	}
	defer engine.Close()

	prov := &fakeProvider{
		meta:  &model.ResourceMetadata{ID: "cache-blob-00001", Size: 4 << 20, Checksum: sum, SupportRange: true},
		nodes: []string{srv.URL},
	}
	if err := engine.DownloadAndStream(context.Background(), prov, "cache-blob-00001", io.Discard); err != nil {
		t.Fatalf("首次下载失败: %v", err)
	}

	var buf bytes.Buffer
	oldOut := logrus.StandardLogger().Out
	logrus.SetOutput(&buf)
	defer logrus.SetOutput(oldOut)

	if err := engine.DownloadAndStream(context.Background(), prov, "cache-blob-00001", io.Discard); err != nil {
		t.Fatalf("二次下载失败: %v", err)
	}
	if !strings.Contains(buf.String(), "命中全局 CAS 缓存") {
		t.Errorf("第二次下载应命中 CAS 缓存, 实际: %s", buf.String())
	}
	t.Log("缓存目录:", cacheDir)
}

// TestEngineUpdatePolicy 验证引擎策略热更新接口
func TestEngineUpdatePolicy(t *testing.T) {
	cacheDir := tempCacheDir(t)
	engine, err := NewDownloadEngine(cacheDir, 64, config.EngineConfig{MaxConcurrency: 4, SliceSizeKB: 4096})
	if err != nil {
		t.Fatalf("创建引擎失败: %v", err)
	}
	defer engine.Close()

	newPolicy := config.NewEnginePolicy(config.EngineConfig{MaxConcurrency: 33, SliceSizeKB: 8192})
	engine.UpdatePolicy(newPolicy)

	if got := engine.policy.Load().Transport.MaxConcurrency; got != 33 {
		t.Errorf("策略热更新后 MaxConcurrency 应为 33, 实际: %d", got)
	}
}
