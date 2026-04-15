package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"

	"docker-relay-service/internal/engine/model"
)

// MockProvider 模拟资源提供者
type MockProvider struct {
	nodes    []string
	data     []byte
	hash     string
	callback func(string)
}

func (p *MockProvider) GetMetadata(ctx context.Context, id string) (*model.ResourceMetadata, error) {
	return &model.ResourceMetadata{
		ID:           id,
		Size:         int64(len(p.data)),
		Checksum:     p.hash,
		SupportRange: true,
	}, nil
}

func (p *MockProvider) GetNodes(ctx context.Context, id string) ([]string, error) {
	return p.nodes, nil
}

func (p *MockProvider) PrepareRequest(ctx context.Context, req *http.Request, node string, resourceID string) error {
	return nil
}

func (p *MockProvider) OnCompleted(ctx context.Context, id string, localPath string) error {
	if p.callback != nil {
		p.callback(id)
	}
	return nil
}

func TestEngineIntegration(t *testing.T) {
	// 1. 准备测试数据 (8MB)
	testData := make([]byte, 8*1024*1024)
	for i := range testData {
		testData[i] = byte(i % 256)
	}
	h := sha256.New()
	h.Write(testData)
	testHash := fmt.Sprintf("sha256:%x", h.Sum(nil))

	// 2. 启动 Mock Server
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rangeHeader := r.Header.Get("Range")
		if !strings.HasPrefix(rangeHeader, "bytes=") {
			w.WriteHeader(http.StatusOK)
			w.Write(testData)
			return
		}

		// 解析 Range
		parts := strings.Split(strings.TrimPrefix(rangeHeader, "bytes="), "-")
		start, _ := strconv.ParseInt(parts[0], 10, 64)
		end := int64(len(testData) - 1)
		if parts[1] != "" {
			end, _ = strconv.ParseInt(parts[1], 10, 64)
		}

		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(testData)))
		w.WriteHeader(http.StatusPartialContent)
		w.Write(testData[start : end+1])
	}))
	defer ts.Close()

	// 3. 初始化引擎
	tempCache := "test_engine_cache"
	defer os.RemoveAll(tempCache)
	engine, err := NewDownloadEngine(tempCache, 100, 4)
	if err != nil {
		t.Fatalf("Failed to create engine: %v", err)
	}

	// 4. 执行全流程下载
	mp := &MockProvider{
		nodes: []string{ts.URL},
		data:  testData,
		hash:  testHash,
	}

	outBuf := new(bytes.Buffer)
	err = engine.DownloadAndStream(context.Background(), mp, "test-resource-id", outBuf)
	if err != nil {
		t.Fatalf("DownloadAndStream failed: %v", err)
	}

	// 5. 校验结果
	if !bytes.Equal(outBuf.Bytes(), testData) {
		t.Errorf("Downloaded data mismatch")
	}

	// 6. 再次执行（应触发缓存命中）
	outBuf2 := new(bytes.Buffer)
	err = engine.DownloadAndStream(context.Background(), mp, "test-resource-id", outBuf2)
	if err != nil {
		t.Fatalf("Cached DownloadAndStream failed: %v", err)
	}
	if !bytes.Equal(outBuf2.Bytes(), testData) {
		t.Errorf("Cached data mismatch")
	}
}
