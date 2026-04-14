// stream_merger.go 实现了流式数据合并功能，将并发下载的多个分片按顺序合并为完整的镜像文件或直接流式输出。

package service

import (
	"bufio"
	"context"
	ulog "docker-relay-service/internal/utils"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// StreamMerger 流式合并器
type StreamMerger struct {
	cacheDir   string
	tempDir    string
	bufferSize int
	maxMemory  int64
	mu         sync.RWMutex
	activeJobs map[string]*MergeJob
	stats      *MergerStats
}

type MergeJob struct {
	LayerDigest  string
	TotalSize    int64
	Chunks       []*BlobChunk
	OutputPath   string
	TempPath     string
	Progress     int64
	Status       MergeStatus
	StartTime    time.Time
	EndTime      time.Time
	Error        error
	mu           sync.RWMutex
	chunkMap     map[int]*BlobChunk
	completedMap map[int]bool
	chunkData    map[int][]byte
}

type MergeStatus int

const (
	MergeStatusPending MergeStatus = iota
	MergeStatusRunning
	MergeStatusCompleted
	MergeStatusFailed
)

type MergerStats struct {
	TotalJobs     int64
	CompletedJobs int64
	FailedJobs    int64
	TotalBytes    int64
	MergedBytes   int64
	AverageSpeed  float64
	ActiveJobs    int
	mu            sync.RWMutex
}

func NewStreamMerger(cacheDir string, bufferSize int, maxMemory int64) (*StreamMerger, error) {
	tempDir := filepath.Join(cacheDir, "temp")
	if err := os.MkdirAll(tempDir, 0755); err != nil { return nil, err }
	return &StreamMerger{
		cacheDir:   cacheDir,
		tempDir:    tempDir,
		bufferSize: bufferSize,
		maxMemory:  maxMemory,
		activeJobs: make(map[string]*MergeJob),
		stats:      &MergerStats{},
	}, nil
}

func (sm *StreamMerger) StartMergeJob(ctx context.Context, layerDigest string, totalSize int64, chunks []*BlobChunk) (*MergeJob, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if job, exists := sm.activeJobs[layerDigest]; exists { return job, nil }
	job := &MergeJob{
		LayerDigest:  layerDigest,
		TotalSize:    totalSize,
		Chunks:       chunks,
		OutputPath:   filepath.Join(sm.cacheDir, layerDigest),
		TempPath:     filepath.Join(sm.tempDir, layerDigest+".tmp"),
		Status:       MergeStatusPending,
		StartTime:    time.Now(),
		chunkMap:     make(map[int]*BlobChunk),
		completedMap: make(map[int]bool),
	}
	sm.activeJobs[layerDigest] = job
	return job, nil
}

func (sm *StreamMerger) MergeAndStreamToWriter(ctx context.Context, layerDigest string, totalSize int64, totalChunks int, chunkCh <-chan ChunkResult, writer io.Writer, cacheFile *os.File) error {
	multiWriter := io.MultiWriter(writer, cacheFile)
	chunkBuffer := make(map[int][]byte)
	nextChunkID := 0
	var totalWritten int64

	ulog.Debugf("Stream Merger: Starting merge for %s... (Total: %d chunks, %s)", 
		layerDigest[:12], totalChunks, ulog.FormatBytes(totalSize))

	for result := range chunkCh {
		if result.Error != nil {
			ulog.Errorf("Stream Merger: Chunk [%02d] download failed: %v", result.ChunkID, result.Error)
			return result.Error
		}
		
		chunkBuffer[result.ChunkID] = result.Data
		ulog.Debugf("Stream Merger: Received Chunk [%02d] from %s", result.ChunkID, result.MirrorURL)

		// 按序写入
		for {
			data, exists := chunkBuffer[nextChunkID]
			if !exists {
				break
			}
			
			ulog.Debugf("Stream Merger: Writing Chunk [%02d] to stream", nextChunkID)
			n, err := multiWriter.Write(data)
			if err != nil {
				return err
			}
			totalWritten += int64(n)
			if flusher, ok := writer.(http.Flusher); ok {
				flusher.Flush()
			}
			delete(chunkBuffer, nextChunkID)
			nextChunkID++
		}
	}

	if nextChunkID != totalChunks {
		return fmt.Errorf("合并不完整: 得到 %d 分片, 期待 %d 分片", nextChunkID, totalChunks)
	}

	if totalWritten != totalSize {
		return fmt.Errorf("总长度不匹配: 写入 %d 字节, 期待 %d 字节", totalWritten, totalSize)
	}

	ulog.Debugf("Stream Merger: Completed merge for %s. Total written: %s", 
		layerDigest[:12], ulog.FormatBytes(totalWritten))

	return nil
}

func (sm *StreamMerger) StartMergeJobWithData(ctx context.Context, layerDigest string, totalSize int64, chunkResults []ChunkResult) (*MergeJob, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if job, exists := sm.activeJobs[layerDigest]; exists { return job, nil }
	
	ulog.Debugf("Stream Merger: Starting background merge job for %s... (Total size: %s)", 
		layerDigest[:12], ulog.FormatBytes(totalSize))
		
	job := &MergeJob{
		LayerDigest: layerDigest,
		TotalSize:   totalSize,
		OutputPath:  filepath.Join(sm.cacheDir, layerDigest),
		TempPath:    filepath.Join(sm.tempDir, layerDigest+".tmp"),
		Status:      MergeStatusPending,
		StartTime:   time.Now(),
		chunkData:   make(map[int][]byte),
	}
	for _, r := range chunkResults { job.chunkData[r.ChunkID] = r.Data }
	sm.activeJobs[layerDigest] = job
	go sm.mergeChunksWithData(ctx, job)
	return job, nil
}

func (sm *StreamMerger) mergeChunksWithData(ctx context.Context, job *MergeJob) {
	defer func() {
		sm.mu.Lock()
		delete(sm.activeJobs, job.LayerDigest)
		sm.mu.Unlock()
	}()
	
	tempFile, err := os.Create(job.TempPath)
	if err != nil { 
		ulog.Errorf("Stream Merger: Failed to create temp file %s: %v", job.TempPath, err)
		sm.setJobError(job, err); 
		return 
	}
	defer tempFile.Close()
	
	writer := bufio.NewWriterSize(tempFile, sm.bufferSize)
	ids := make([]int, 0, len(job.chunkData))
	for id := range job.chunkData { ids = append(ids, id) }
	sort.Ints(ids)
	
	for _, id := range ids {
		ulog.Debugf("Stream Merger (Job): Writing Chunk [%02d] to file", id)
		if _, err := writer.Write(job.chunkData[id]); err != nil { 
			ulog.Errorf("Stream Merger (Job): Failed to write chunk [%02d]: %v", id, err)
			sm.setJobError(job, err); 
			return 
		}
	}
	writer.Flush()
	tempFile.Close()
	
	if err := sm.verifyFileIntegrity(job); err != nil { 
		ulog.Errorf("Stream Merger (Job): Integrity check failed for %s: %v", job.LayerDigest[:12], err)
		sm.setJobError(job, err); 
		return 
	}
	
	os.Rename(job.TempPath, job.OutputPath)
	job.mu.Lock()
	job.Status = MergeStatusCompleted
	job.mu.Unlock()
	
	ulog.Debugf("Stream Merger (Job): Completed background merge for %s", job.LayerDigest[:12])
}

func (sm *StreamMerger) verifyFileIntegrity(job *MergeJob) error {
	stat, err := os.Stat(job.TempPath)
	if err != nil { return err }
	if stat.Size() != job.TotalSize { return fmt.Errorf("大小不匹配") }
	return nil
}

func (sm *StreamMerger) setJobError(job *MergeJob, err error) {
	job.mu.Lock()
	job.Status = MergeStatusFailed
	job.Error = err
	job.mu.Unlock()
	os.Remove(job.TempPath)
}

func (sm *StreamMerger) GetJobStatus(layerDigest string) (*MergeJob, bool) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	job, exists := sm.activeJobs[layerDigest]
	return job, exists
}

func (sm *StreamMerger) WaitForJob(ctx context.Context, layerDigest string) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done(): return ctx.Err()
		case <-ticker.C:
			job, exists := sm.GetJobStatus(layerDigest)
			if !exists {
				if _, err := os.Stat(filepath.Join(sm.cacheDir, layerDigest)); err == nil { return nil }
				return fmt.Errorf("任务不存在")
			}
			job.mu.RLock()
			status, err := job.Status, job.Error
			job.mu.RUnlock()
			if status == MergeStatusCompleted { return nil }
			if status == MergeStatusFailed { return err }
		}
	}
}

func (sm *StreamMerger) GetStats() *MergerStats {
	sm.stats.mu.RLock()
	defer sm.stats.mu.RUnlock()
	return sm.stats
}
func (sm *StreamMerger) updateStats(f func(*MergerStats)) {
	sm.stats.mu.Lock()
	defer sm.stats.mu.Unlock()
	f(sm.stats)
}
func (sm *StreamMerger) Close() error { return os.RemoveAll(sm.tempDir) }
