package utils

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
)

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