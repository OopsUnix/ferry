package utils

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// GetSafeCachePath 将 Digest 安全地转换为缓存路径。
// 遵循要求：在 cache 目录下创建以层哈希值为名称的目录，并在其中存储对应的层文件。
// 例如：sha256:abc... -> cache/abc.../abc...
func GetSafeCachePath(cacheDir, digest string) string {
	hashPart := digest
	if idx := strings.Index(digest, ":"); idx != -1 {
		hashPart = digest[idx+1:]
	}
	// 返回 cache/hash/hash
	return filepath.Join(cacheDir, hashPart, hashPart)
}

// VerifyFileSHA256 验证文件的SHA256摘要
func VerifyFileSHA256(path string, expected string) error {
	want := expected
	if idx := indexRune(expected, ':'); idx != -1 {
		want = expected[idx+1:]
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return err
	}
	got := hex.EncodeToString(h.Sum(nil))
	if got != want {
		return fmt.Errorf("sha256 mismatch: got %s want %s", got, want)
	}
	return nil
}

// indexRune 查找字符串中指定字节的位置
func indexRune(s string, r byte) int {
	for i := 0; i < len(s); i++ {
		if s[i] == r {
			return i
		}
	}
	return -1
}

// ValidateCert 校验 SSL 证书与域名是否匹配
func ValidateCert(domain, certPath, keyPath string) error {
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

// ParseFromHeader 使用正则表达式从 Header 字符串中提取信息
func ParseFromHeader(header, pattern string) string {
	re := regexp.MustCompile(pattern)
	matches := re.FindStringSubmatch(header)
	if len(matches) > 1 {
		return matches[1]
	}
	return ""
}

// FormatBytes 格式化字节数为人类可读格式（公共工具函数）
func FormatBytes(bytes int64) string {
	v, u := FormatBytesParts(bytes)
	return fmt.Sprintf("%s %s", v, u)
}

// FormatBytesParts 将字节数分解为数值字符串和单位字符串，用于对齐输出
func FormatBytesParts(bytes int64) (string, string) {
	if bytes <= 0 {
		return "0", "B"
	}
	const unit = 1024
	if bytes < unit {
		return fmt.Sprintf("%d", bytes), "B"
	}
	units := []string{"B", "KB", "MB", "GB", "TB"}
	fBytes := float64(bytes)
	exp := 0
	for fBytes >= unit && exp < len(units)-1 {
		fBytes /= unit
		exp++
	}

	// 保持一位小数，如果小数为0则不显示（可选，这里统一用 %.1f 以保证数值位宽接近）
	valStr := ""
	if fBytes < 10 {
		valStr = fmt.Sprintf("%.2f", fBytes)
	} else if fBytes < 100 {
		valStr = fmt.Sprintf("%.1f", fBytes)
	} else {
		valStr = fmt.Sprintf("%.0f", fBytes)
	}
	return valStr, units[exp]
}

// EstimateDownloadTime 估算下载所需时间（返回人类可读字符串）
func EstimateDownloadTime(totalSize int64, chunkCount int) string {
	if totalSize <= 0 {
		return "0s"
	}
	// 假设平均下载速度为 10MB/s (可调优)
	// 额外为每个分片增加 0.2s 的建立连接和管理开销
	const avgSpeed = 10 * 1024 * 1024 // 10 MB/s
	seconds := float64(totalSize)/float64(avgSpeed) + float64(chunkCount)*0.2

	if seconds < 60 {
		return fmt.Sprintf("%.1fs", seconds)
	}
	return fmt.Sprintf("%.1fm", seconds/60)
}
