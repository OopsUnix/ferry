package utils

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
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
		case logrus.TraceLevel: color = 90 // Gray
		case logrus.DebugLevel: color = 36 // Cyan
		case logrus.WarnLevel:  color = 33 // Yellow
		case logrus.ErrorLevel: color = 31 // Red
		case logrus.FatalLevel: color = 35 // Magenta
		}
		levelText = fmt.Sprintf("\033[%dm%s\033[0m", color, level)
	} else {
		levelText = level
	}

	// 最终格式: 2026-04-13 21:29:30.051 [INFO] 消息内容
	line := fmt.Sprintf("%s [%s] %s\n", timestamp, levelText, entry.Message)
	return []byte(line), nil
}

// InitLoggerWithConfig 初始化日志配置
func InitLoggerWithConfig(config LogConfig) error {
	level, err := logrus.ParseLevel(config.Level)
	if err != nil {
		return err
	}
	logrus.SetLevel(level)
	logrus.SetFormatter(NewCustomFormatter())

	if config.File != "" {
		// 确保日志目录存在
		logDir := filepath.Dir(config.File)
		if _, err := os.Stat(logDir); os.IsNotExist(err) {
			os.MkdirAll(logDir, 0755)
		}

		f, err := os.OpenFile(config.File, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0666)
		if err == nil {
			// 同时输出到控制台和文件
			logrus.SetOutput(io.MultiWriter(os.Stdout, f))
		} else {
			fmt.Printf("无法打开日志文件 %s: %v, 将仅输出到控制台\n", config.File, err)
			logrus.SetOutput(os.Stdout)
		}
	} else {
		logrus.SetOutput(os.Stdout)
	}

	return nil
}

type LogConfig struct {
	Level string
	File  string
}

// SetLogLevel 运行时动态调整日志级别 (供配置热重载调用)
func SetLogLevel(level string) error {
	parsed, err := logrus.ParseLevel(level)
	if err != nil {
		return fmt.Errorf("无效的日志级别 %q: %w", level, err)
	}
	logrus.SetLevel(parsed)
	return nil
}

// GetLogLevel 获取当前日志级别字符串
func GetLogLevel() string {
	return logrus.GetLevel().String()
}

// 直接操作字符串的日志接口
func Trace(msg string) { logrus.Trace(msg) }
func Debug(msg string) { logrus.Debug(msg) }
func Info(msg string)  { logrus.Info(msg) }
func Warn(msg string)  { logrus.Warn(msg) }
func Error(msg string) { logrus.Error(msg) }
func Fatal(msg string) { logrus.Fatal(msg) }

// Infof 等带格式化的接口
func Tracef(f string, a ...interface{}) { logrus.Tracef(f, a...) }
func Debugf(f string, a ...interface{}) { logrus.Debugf(f, a...) }
func Infof(f string, a ...interface{})  { logrus.Infof(f, a...) }
func Warnf(f string, a ...interface{})  { logrus.Warnf(f, a...) }
func Errorf(f string, a ...interface{}) { logrus.Errorf(f, a...) }
func Fatalf(f string, a ...interface{}) { logrus.Fatalf(f, a...) }
