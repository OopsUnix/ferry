package utils

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/sirupsen/logrus"
)

// CustomFormatter 自定义日志格式化器
type CustomFormatter struct {
	EnableColor bool
}

// NewCustomFormatter 创建一个新的CustomFormatter实例
func NewCustomFormatter() *CustomFormatter {
	return &CustomFormatter{EnableColor: true}
}

// NewCustomFormatterWithColor 创建一个指定颜色设置的CustomFormatter实例
func NewCustomFormatterWithColor(enableColor bool) *CustomFormatter {
	return &CustomFormatter{EnableColor: enableColor}
}

// Format 实现logrus.Formatter接口
func (f *CustomFormatter) Format(entry *logrus.Entry) ([]byte, error) {
	timestamp := entry.Time.Format("2006-01-02 15:04:05.000")

	var levelColor int
	switch entry.Level {
	case logrus.DebugLevel:
		levelColor = 36
	case logrus.InfoLevel:
		levelColor = 32
	case logrus.WarnLevel:
		levelColor = 33
	case logrus.ErrorLevel:
		levelColor = 31
	case logrus.FatalLevel, logrus.PanicLevel:
		levelColor = 35
	}

	levelShort := strings.ToUpper(entry.Level.String()[:4])

	var levelText string
	if f.EnableColor {
		levelText = fmt.Sprintf("\033[%dm%s\033[0m", levelColor, levelShort)
	} else {
		levelText = levelShort
	}

	var fieldsText string
	if len(entry.Data) > 0 {
		var fieldPairs []string
		
		// 定义关键字段的优先级顺序
		priorityFields := []string{
			"layerDigest", "repository", "mirrorURL", "chunkID", 
			"chunkIndex", "totalChunks", "progress", "error",
		}
		
		// 首先处理优先级字段
		processedKeys := make(map[string]bool)
		for _, key := range priorityFields {
			if value, exists := entry.Data[key]; exists && key != "source" {
				formattedValue := formatFieldValue(key, value)
				fieldPairs = append(fieldPairs, fmt.Sprintf("%s=%s", key, formattedValue))
				processedKeys[key] = true
			}
		}
		
		// 然后处理其他字段
		for key, value := range entry.Data {
			if key != "source" && !processedKeys[key] {
				formattedValue := formatFieldValue(key, value)
				fieldPairs = append(fieldPairs, fmt.Sprintf("%s=%s", key, formattedValue))
			}
		}
		
		if len(fieldPairs) > 0 {
			fieldsText = fmt.Sprintf(" [%s]", strings.Join(fieldPairs, ", "))
		}
	}

	message := fmt.Sprintf("[%s] %s %s%s\n",
		timestamp,
		levelText,
		entry.Message,
		fieldsText)

	return []byte(message), nil
}

// formatFieldValue 格式化字段值，对特定字段进行标准化处理
// 支持Layer Digest、Blob Digest等各种字段的格式化
func formatFieldValue(key string, value interface{}) string {
	switch key {
	case "layerDigest":
		// Layer Digest 只显示前12位
		if str, ok := value.(string); ok && len(str) > 12 {
			return str[:12]
		}
	case "repository":
		// 仓库名称保持原样，但限制长度
		if str, ok := value.(string); ok && len(str) > 50 {
			return str[:47] + "..."
		}
	case "mirrorURL":
		// 镜像URL只显示域名部分
		if str, ok := value.(string); ok {
			if strings.Contains(str, "://") {
				parts := strings.Split(str, "://")
				if len(parts) > 1 {
					domain := strings.Split(parts[1], "/")[0]
					return domain
				}
			}
		}
	case "chunkID", "chunkIndex", "totalChunks":
		// 数字字段格式化
		return fmt.Sprintf("%v", value)
	case "progress":
		// 进度字段保持百分比格式
		if str, ok := value.(string); ok && strings.Contains(str, "%") {
			return str
		}
		return fmt.Sprintf("%.1f%%", value)
	case "error":
		// 错误信息截断过长的内容
		if str, ok := value.(string); ok && len(str) > 100 {
			return str[:97] + "..."
		}
	case "duration", "elapsed":
		// 时间字段标准化
		if str, ok := value.(string); ok {
			return str
		}
		return fmt.Sprintf("%v", value)
	case "speed", "avgSpeed", "writeSpeed":
		// 速度字段保持MB/s格式
		if str, ok := value.(string); ok && strings.Contains(str, "MB/s") {
			return str
		}
		return fmt.Sprintf("%.2f MB/s", value)
	case "size", "chunkSize", "totalSize", "downloadedBytes", "mergedBytes":
		// 大小字段使用人类可读格式
		if str, ok := value.(string); ok && (strings.Contains(str, "B") || strings.Contains(str, "KB") || strings.Contains(str, "MB") || strings.Contains(str, "GB")) {
			return str
		}
		if size, ok := value.(int64); ok {
			return formatBytesForLog(size)
		}
		if size, ok := value.(int); ok {
			return formatBytesForLog(int64(size))
		}
	case "startTime", "completedTime", "failureTime", "assignTime", "taskTime":
		// 时间戳字段标准化
		if str, ok := value.(string); ok {
			return str
		}
		return fmt.Sprintf("%v", value)
	}
	
	// 默认格式化
	return fmt.Sprintf("%v", value)
}

// formatBytesForLog 格式化字节数为日志友好的格式
func formatBytesForLog(bytes int64) string {
	const unit = 1024
	if bytes < unit {
		return fmt.Sprintf("%dB", bytes)
	}
	div, exp := int64(unit), 0
	for n := bytes / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f%cB", float64(bytes)/float64(div), "KMGTPE"[exp])
}

// FormatBytes 格式化字节数为人类可读格式（公共函数）
func FormatBytes(bytes int64) string {
	if bytes == 0 {
		return "0 B"
	}
	
	const unit = 1024
	if bytes < unit {
		return fmt.Sprintf("%d B", bytes)
	}
	
	div, exp := int64(unit), 0
	for n := bytes / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	
	units := []string{"B", "KB", "MB", "GB", "TB", "PB"}
	return fmt.Sprintf("%.1f %s", float64(bytes)/float64(div), units[exp])
}

// EstimateDownloadTime 估算下载时间（公共函数）
func EstimateDownloadTime(size int64, chunks int) string {
	// 假设平均速度为 5MB/s，并发效率为 80%
	avgSpeedMBps := 5.0
	concurrencyEff := 0.8
	
	estimatedSeconds := float64(size) / (1024 * 1024) / avgSpeedMBps / concurrencyEff
	
	if estimatedSeconds < 1 {
		return "< 1s"
	} else if estimatedSeconds < 60 {
		return fmt.Sprintf("~%.0fs", estimatedSeconds)
	} else {
		return fmt.Sprintf("~%.1fm", estimatedSeconds/60)
	}
}

// InitLogger 初始化日志系统（使用默认配置）
func InitLogger() {
	logrus.SetOutput(os.Stdout)
	logrus.SetReportCaller(true)
	logrus.SetFormatter(NewCustomFormatter())
	logrus.SetLevel(logrus.InfoLevel)
}

// LogConfig 日志配置结构体
type LogConfig struct {
	Level  string
	Format string
	File   string
}

// InitLoggerWithConfig 使用配置初始化日志系统
func InitLoggerWithConfig(config LogConfig) error {
	// 设置日志等级
	level, err := logrus.ParseLevel(config.Level)
	if err != nil {
		return fmt.Errorf("无效的日志等级 %s: %w", config.Level, err)
	}
	logrus.SetLevel(level)
	
	// 设置日志格式
	var formatter logrus.Formatter
	switch config.Format {
	case "json":
		formatter = &logrus.JSONFormatter{
			TimestampFormat: "2006-01-02 15:04:05.000",
		}
	case "text":
		fallthrough
	default:
		formatter = NewCustomFormatter()
	}
	
	// 如果指定了日志文件，配置文件输出
	if config.File != "" {
		return ConfigureLogger(config.Level, config.File, 100, 5) // 100MB, 5个文件
	} else {
		logrus.SetFormatter(formatter)
		logrus.SetOutput(os.Stdout)
	}
	
	return nil
}

// RotatingFileWriter 实现日志文件轮转的写入器
type RotatingFileWriter struct {
	filename    string
	maxSize     int64
	maxFiles    int
	currentFile *os.File
	currentSize int64
	mutex       sync.Mutex
}

// NewRotatingFileWriter 创建新的轮转文件写入器
func NewRotatingFileWriter(filename string, maxSizeMB, maxFiles int) (*RotatingFileWriter, error) {
	logDir := filepath.Dir(filename)
	if err := os.MkdirAll(logDir, 0755); err != nil {
		return nil, fmt.Errorf("创建日志目录失败: %v", err)
	}

	writer := &RotatingFileWriter{
		filename: filename,
		maxSize:  int64(maxSizeMB) * 1024 * 1024,
		maxFiles: maxFiles,
	}

	if err := writer.openCurrentFile(); err != nil {
		return nil, err
	}

	return writer, nil
}

// Write 实现io.Writer接口
func (w *RotatingFileWriter) Write(p []byte) (n int, err error) {
	w.mutex.Lock()
	defer w.mutex.Unlock()

	if w.currentSize+int64(len(p)) > w.maxSize {
		if err := w.rotate(); err != nil {
			return 0, err
		}
	}

	n, err = w.currentFile.Write(p)
	if err == nil {
		w.currentSize += int64(n)
	}
	return n, err
}

// openCurrentFile 打开当前日志文件
func (w *RotatingFileWriter) openCurrentFile() error {
	file, err := os.OpenFile(w.filename, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0666)
	if err != nil {
		return fmt.Errorf("打开日志文件失败: %v", err)
	}

	stat, err := file.Stat()
	if err != nil {
		file.Close()
		return fmt.Errorf("获取文件信息失败: %v", err)
	}

	w.currentFile = file
	w.currentSize = stat.Size()
	return nil
}

// rotate 执行日志文件轮转
func (w *RotatingFileWriter) rotate() error {
	if w.currentFile != nil {
		w.currentFile.Close()
	}

	for i := w.maxFiles - 1; i > 0; i-- {
		oldName := fmt.Sprintf("%s.%d", w.filename, i)
		newName := fmt.Sprintf("%s.%d", w.filename, i+1)

		if i == w.maxFiles-1 {
			os.Remove(newName)
		}

		if _, err := os.Stat(oldName); err == nil {
			os.Rename(oldName, newName)
		}
	}

	if _, err := os.Stat(w.filename); err == nil {
		os.Rename(w.filename, w.filename+".1")
	}

	return w.openCurrentFile()
}

// Close 关闭文件写入器
func (w *RotatingFileWriter) Close() error {
	w.mutex.Lock()
	defer w.mutex.Unlock()

	if w.currentFile != nil {
		return w.currentFile.Close()
	}
	return nil
}

// FileFormatterWriter 包装文件写入器，使用无颜色格式化器
type FileFormatterWriter struct {
	writer    io.Writer
	formatter logrus.Formatter
}

// Write 实现io.Writer接口，使用无颜色格式化器
func (w *FileFormatterWriter) Write(p []byte) (n int, err error) {
	return w.writer.Write(p)
}

// MultiFormatterWriter 支持不同输出目标使用不同格式化器的写入器
type MultiFormatterWriter struct {
	consoleWriter    io.Writer
	fileWriter       io.Writer
	consoleFormatter logrus.Formatter
	fileFormatter    logrus.Formatter
}

// Write 实现io.Writer接口
func (w *MultiFormatterWriter) Write(p []byte) (n int, err error) {
	var totalN int
	var lastErr error

	if w.consoleWriter != nil {
		n, err = w.consoleWriter.Write(p)
		totalN += n
		if err != nil {
			lastErr = err
		}
	}

	if w.fileWriter != nil {
		cleanData := removeANSIColors(p)
		n, err = w.fileWriter.Write(cleanData)
		if err != nil {
			lastErr = err
		}
	}

	return totalN, lastErr
}

// removeANSIColors 去除字节数组中的ANSI颜色代码
func removeANSIColors(data []byte) []byte {
	str := string(data)
	result := ""
	i := 0
	for i < len(str) {
		if i < len(str)-1 && str[i] == '\033' && str[i+1] == '[' {
			j := i + 2
			for j < len(str) && str[j] != 'm' {
				j++
			}
			if j < len(str) {
				i = j + 1
				continue
			}
		}
		result += string(str[i])
		i++
	}
	return []byte(result)
}

// ConfigureLogger 根据配置重新设置日志系统
func ConfigureLogger(logLevel, logFile string, maxSizeMB, maxFiles int) error {
	if logLevel != "" {
		level, err := logrus.ParseLevel(logLevel)
		if err != nil {
			return fmt.Errorf("无效的日志级别 '%s': %v", logLevel, err)
		}
		logrus.SetLevel(level)
	}

	if logFile != "" {
		fileWriter, err := NewRotatingFileWriter(logFile, maxSizeMB, maxFiles)
		if err != nil {
			return err
		}

		multiWriter := &MultiFormatterWriter{
			consoleWriter: os.Stdout,
			fileWriter:    fileWriter,
		}
		logrus.SetOutput(multiWriter)

		logrus.SetFormatter(NewCustomFormatterWithColor(true))
	} else {
		logrus.SetOutput(os.Stdout)
		logrus.SetFormatter(NewCustomFormatterWithColor(true))
	}

	return nil
}

// mergeFields 合并用户字段
func mergeFields(userFields ...logrus.Fields) logrus.Fields {
	var fields logrus.Fields
	if len(userFields) > 0 {
		fields = make(logrus.Fields)
		for k, v := range userFields[0] {
			fields[k] = v
		}
	} else {
		fields = make(logrus.Fields)
	}

	return fields
}

// Debug 记录调试级别日志
func Debug(msg string, fields ...logrus.Fields) {
	mergedFields := mergeFields(fields...)
	logrus.WithFields(mergedFields).Debug(msg)
}

// Info 记录信息级别日志
func Info(msg string, fields ...logrus.Fields) {
	mergedFields := mergeFields(fields...)
	logrus.WithFields(mergedFields).Info(msg)
}

// Warn 记录警告级别日志
func Warn(msg string, fields ...logrus.Fields) {
	mergedFields := mergeFields(fields...)
	logrus.WithFields(mergedFields).Warn(msg)
}

// Error 记录错误级别日志
func Error(msg string, fields ...logrus.Fields) {
	mergedFields := mergeFields(fields...)
	logrus.WithFields(mergedFields).Error(msg)
}

// Fatal 记录致命错误级别日志
func Fatal(msg string, fields ...logrus.Fields) {
	mergedFields := mergeFields(fields...)
	logrus.WithFields(mergedFields).Fatal(msg)
}