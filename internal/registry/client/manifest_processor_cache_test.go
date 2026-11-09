package client

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestManifestAcceptable(t *testing.T) {
	const ociIndex = "application/vnd.oci.image.index.v1+json"
	cases := []struct {
		accept      string
		contentType string
		want        bool
	}{
		{"", ociIndex, true},                                                      // 空 Accept 视为全接受
		{ociIndex, ociIndex + "; charset=utf-8", true},                            // 忽略 Content-Type 参数
		{ociIndex + ";q=0.9, application/json", ociIndex, true},                   // 忽略 q 值
		{"*/*", ociIndex, true},                                                   // 通配
		{"application/vnd.docker.distribution.manifest.v2+json", ociIndex, false}, // 不匹配
		{"APPLICATION/VND.OCI.IMAGE.INDEX.V1+JSON", ociIndex, true},               // 大小写不敏感
	}
	for _, c := range cases {
		if got := manifestAcceptable(c.accept, c.contentType); got != c.want {
			t.Errorf("manifestAcceptable(%q, %q) = %v, want %v", c.accept, c.contentType, got, c.want)
		}
	}
}

func TestManifestCacheTTL(t *testing.T) {
	if got := manifestCacheTTL("sha256:abc"); got != manifestDigestCacheTTL {
		t.Errorf("digest 引用 TTL = %v, want %v", got, manifestDigestCacheTTL)
	}
	if got := manifestCacheTTL("latest"); got != manifestTagCacheTTL {
		t.Errorf("tag 引用 TTL = %v, want %v", got, manifestTagCacheTTL)
	}
}

func TestManifestCacheStoreLookupExpiry(t *testing.T) {
	mp := NewManifestProcessor(t.TempDir(), nil, nil)
	key := "library/alpine|latest"
	res := &ManifestResult{Body: []byte("data"), ContentType: "application/vnd.oci.image.index.v1+json"}

	mp.storeManifestCache(key, time.Hour, res)
	if got := mp.lookupManifestCache(key, ""); got != res {
		t.Fatalf("缓存未命中: %v", got)
	}

	// Accept 不兼容视为未命中
	if got := mp.lookupManifestCache(key, "application/vnd.docker.distribution.manifest.v2+json"); got != nil {
		t.Errorf("Accept 不兼容时应未命中, got %v", got)
	}

	// 过期后未命中
	mp.mu.Lock()
	mp.manifestCache[key].expiry = time.Now().Add(-time.Second)
	mp.mu.Unlock()
	if got := mp.lookupManifestCache(key, ""); got != nil {
		t.Error("过期缓存应未命中")
	}
}

func TestManifestCacheCapEviction(t *testing.T) {
	mp := NewManifestProcessor(t.TempDir(), nil, nil)
	for i := 0; i < manifestCacheMax+88; i++ {
		mp.storeManifestCache(fmt.Sprintf("repo%d|latest", i), time.Hour, &ManifestResult{Body: []byte("x")})
	}
	if len(mp.manifestCache) != manifestCacheMax {
		t.Fatalf("缓存条目数 = %d, want %d", len(mp.manifestCache), manifestCacheMax)
	}
	if _, ok := mp.manifestCache["repo0|latest"]; ok {
		t.Error("最早写入的条目应被驱逐")
	}
	if _, ok := mp.manifestCache[fmt.Sprintf("repo%d|latest", manifestCacheMax+87)]; !ok {
		t.Error("最新写入的条目应保留")
	}
}

func TestGetManifestContentCacheAndSingleflight(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		time.Sleep(250 * time.Millisecond) // 放大窗口，让并发请求全部进入 singleflight
		w.Header().Set("Content-Type", "application/vnd.oci.image.index.v1+json")
		w.Header().Set("Docker-Content-Digest", "sha256:abc")
		w.Write([]byte(`{"manifests":[]}`))
	}))
	defer srv.Close()

	mp := NewManifestProcessor(t.TempDir(), []string{srv.URL}, nil)
	ctx := context.Background()

	// 并发 6 个相同 key 请求：应合并为 1 次镜像源拉取
	const n = 6
	results := make([]*ManifestResult, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res, err := mp.GetManifestContent(ctx, "library/alpine", "latest", "")
			results[i], errs[i] = res, err
		}(i)
	}
	wg.Wait()

	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("请求 %d 失败: %v", i, errs[i])
		}
		if results[i] == nil || results[i].Digest != "sha256:abc" {
			t.Fatalf("请求 %d 结果异常: %+v", i, results[i])
		}
	}
	if got := atomic.LoadInt32(&hits); got != 1 {
		t.Fatalf("镜像源被请求 %d 次, want 1 (singleflight 未合并)", got)
	}

	// 第二次请求应命中缓存，不再访问镜像源
	res, err := mp.GetManifestContent(ctx, "library/alpine", "latest", "")
	if err != nil {
		t.Fatalf("缓存请求失败: %v", err)
	}
	if !res.Cached {
		t.Error("第二次请求应标记 Cached")
	}
	if got := atomic.LoadInt32(&hits); got != 1 {
		t.Fatalf("缓存命中后镜像源被请求 %d 次, want 1", got)
	}

	// tag 过期后重新拉取
	mp.mu.Lock()
	mp.manifestCache["library/alpine|latest"].expiry = time.Now().Add(-time.Second)
	mp.mu.Unlock()
	if _, err := mp.GetManifestContent(ctx, "library/alpine", "latest", ""); err != nil {
		t.Fatalf("过期后重取失败: %v", err)
	}
	if got := atomic.LoadInt32(&hits); got != 2 {
		t.Fatalf("过期后镜像源被请求 %d 次, want 2", got)
	}
}
