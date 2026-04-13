package utils

import (
	"fmt"
	"os"
	"strings"

	"github.com/sirupsen/logrus"
)

// CustomFormatter 极简日志格式化器：仅负责时间、等级和消息的排版
type CustomFormatter struct {
	EnableColor bool
}

func NewCustomFormatter() *CustomFormatter {
	return &CustomFormatter{EnableColor: true}
}

func (f *CustomFormatter) Format(entry *logrus.Entry) ([]byte, error) {
	timestamp := entry.Time.Format("2006-01-02 15:04:05.000")
	
	// 等级对齐并截断为4位（如 INFO, DEBU, WARN）
	level := strings.ToUpper(entry.Level.String())
	if len(level) > 4 {
		level = level[:4]
	}
	
	var levelText string
	if f.EnableColor {
		color := 32 // Info Green
		switch entry.Level {
		case logrus.DebugLevel: color = 36 // Cyan
		case logrus.WarnLevel:  color = 33 // Yellow
		case logrus.ErrorLevel: color = 31 // Red
		case logrus.FatalLevel: color = 35 // Magenta
		}
		levelText = fmt.Sprintf("\033[%dm%s\033[0m", color, level)
	} else {
		levelText = level
	}

	// 最终格式: 2026-04-13 21:29:30.051 [INFO] 消息内容 {field1=val1, field2=val2}
	var fieldsStr string
	if len(entry.Data) > 0 {
		var parts []string
		for k, v := range entry.Data {
			parts = append(parts, fmt.Sprintf("%s=%v", k, v))
		}
		fieldsStr = " {" + strings.Join(parts, ", ") + "}"
	}

	line := fmt.Sprintf("%s [%s] %s%s\n", timestamp, levelText, entry.Message, fieldsStr)
	return []byte(line), nil
}

// FormatBytes 格式化字节数为人类可读格式（公共工具函数）
func FormatBytes(bytes int64) string {
	if bytes <= 0 {
		return "0 B"
	}
	const unit = 1024
	if bytes < unit {
		return fmt.Sprintf("%d B", bytes)
	}
	units := []string{"B", "KB", "MB", "GB", "TB"}
	fBytes := float64(bytes)
	exp := 0
	for fBytes >= unit && exp < len(units)-1 {
		fBytes /= unit
		exp++
	}
	if fBytes < 10 {
		return fmt.Sprintf("%.2f %s", fBytes, units[exp])
	}
	return fmt.Sprintf("%.1f %s", fBytes, units[exp])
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

// InitLoggerWithConfig 初始化日志配置
func InitLoggerWithConfig(config LogConfig) error {
	level, err := logrus.ParseLevel(config.Level)
	if err != nil {
		return err
	}
	logrus.SetLevel(level)
	logrus.SetFormatter(NewCustomFormatter())
	logrus.SetOutput(os.Stdout)
	return nil
}

type LogConfig struct {
	Level string
	File  string
}

// 直接操作字符串的日志接口
func Debug(msg string, fields ...logrus.Fields) {
	if len(fields) > 0 {
		logrus.WithFields(fields[0]).Debug(msg)
	} else {
		logrus.Debug(msg)
	}
}

func Info(msg string, fields ...logrus.Fields) {
	if len(fields) > 0 {
		logrus.WithFields(fields[0]).Info(msg)
	} else {
		logrus.Info(msg)
	}
}

func Warn(msg string, fields ...logrus.Fields) {
	if len(fields) > 0 {
		logrus.WithFields(fields[0]).Warn(msg)
	} else {
		logrus.Warn(msg)
	}
}

func Error(msg string, fields ...logrus.Fields) {
	if len(fields) > 0 {
		logrus.WithFields(fields[0]).Error(msg)
	} else {
		logrus.Error(msg)
	}
}

func Fatal(msg string, fields ...logrus.Fields) {
	if len(fields) > 0 {
		logrus.WithFields(fields[0]).Fatal(msg)
	} else {
		logrus.Fatal(msg)
	}
}

// Infof 等带格式化的接口
func Debugf(f string, a ...interface{}) { logrus.Debugf(f, a...) }
func Infof(f string, a ...interface{})  { logrus.Infof(f, a...) }
func Warnf(f string, a ...interface{})  { logrus.Warnf(f, a...) }
func Errorf(f string, a ...interface{}) { logrus.Errorf(f, a...) }
func Fatalf(f string, a ...interface{}) { logrus.Fatalf(f, a...) }
