package registry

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
    SchemaVersion int        `json:"schemaVersion,omitempty"`
    MediaType     string     `json:"mediaType,omitempty"`
    Config        Descriptor `json:"config,omitempty"`
    Layers        []Descriptor `json:"layers,omitempty"`
}

// decodeIndex 解码JSON数据为Index结构体
func decodeIndex(b []byte) (*Index, error) {
    var idx Index
    if err := json.Unmarshal(b, &idx); err != nil {
        return nil, err
    }
    return &idx, nil
}

// decodeManifest 解码JSON数据为Manifest结构体
func decodeManifest(b []byte) (*Manifest, error) {
    var m Manifest
    if err := json.Unmarshal(b, &m); err != nil {
        return nil, err
    }
    return &m, nil
}