// model.go 定义了 registry 模块内部共享的数据结构和基础类型。
// 该包作为叶子节点，不依赖任何其他业务包，以彻底避免循环依赖。

package model

import (
	"encoding/json"
)

type Descriptor struct {
	MediaType string   `json:"mediaType,omitempty"`
	Digest    string   `json:"digest,omitempty"`
	Size      int64    `json:"size,omitempty"`
	Platform  *Platform `json:"platform,omitempty"`
}

type Platform struct {
	Architecture string `json:"architecture,omitempty"`
	OS           string `json:"os,omitempty"`
	Variant      string `json:"variant,omitempty"`
}

type Index struct {
	SchemaVersion int         `json:"schemaVersion,omitempty"`
	MediaType     string      `json:"mediaType,omitempty"`
	Manifests     []Descriptor `json:"manifests,omitempty"`
}

type Manifest struct {
	SchemaVersion int          `json:"schemaVersion,omitempty"`
	MediaType     string       `json:"mediaType,omitempty"`
	Config        Descriptor   `json:"config,omitempty"`
	Layers        []Descriptor `json:"layers,omitempty"`   // Schema 2 / OCI
	FSLayers      []FSLayer    `json:"fsLayers,omitempty"` // Schema 1
}

type FSLayer struct {
	BlobSum string `json:"blobSum,omitempty"`
}

// DecodeIndex 解码JSON数据为Index结构体
func DecodeIndex(b []byte) (*Index, error) {
	var idx Index
	if err := json.Unmarshal(b, &idx); err != nil {
		return nil, err
	}
	return &idx, nil
}

// DecodeManifest 解码JSON数据为Manifest结构体，并自动处理 Schema 1 到 Schema 2 的平滑转换
func DecodeManifest(b []byte) (*Manifest, error) {
	var m Manifest
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}

	// 兼容性处理：如果 Layers 为空但 FSLayers 有值（Schema 1），则进行转换
	if len(m.Layers) == 0 && len(m.FSLayers) > 0 {
		m.Layers = make([]Descriptor, len(m.FSLayers))
		for i, fs := range m.FSLayers {
			m.Layers[i] = Descriptor{
				Digest: fs.BlobSum,
			}
		}
	}

	return &m, nil
}

// BlobInfo Blob信息结构体
type BlobInfo struct {
	Digest    string `json:"digest"`    // sha256:abc123...
	Size      int64  `json:"size"`      // Blob大小
	MediaType string `json:"mediaType"` // 媒体类型
	CachePath string `json:"cachePath"` // 本地缓存路径
	Exists    bool   `json:"exists"`    // 是否已缓存
	Index     int    `json:"index"`     // Blob序号（从1开始）
}

// ImageManifestInfo 镜像Manifest信息结构体
type ImageManifestInfo struct {
	Repository   string     `json:"repository"`   // 仓库名
	Tag          string     `json:"tag"`          // 标签
	Digest       string     `json:"digest"`       // Manifest digest
	Platform     string     `json:"platform"`     // 平台 (linux)
	Architecture string     `json:"architecture"` // 架构 (amd64)
	Blobs        []BlobInfo `json:"blobs"`        // Blob列表
	TotalSize    int64      `json:"totalSize"`    // 总大小
	CachedSize   int64      `json:"cachedSize"`   // 已缓存大小
}

// DownloadRequest 下载请求
type DownloadRequest struct {
	Repository string
	Digest     string
}
