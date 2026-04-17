// pool.go 实现了下载 Worker 池、全局并发控制及基于 P95 的对冲 (Hedging) 逻辑。

package transport

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"docker-relay-service/internal/config"
	"docker-relay-service/internal/engine/model"
	"docker-relay-service/internal/engine/provider"
	"docker-relay-service/internal/engine/scheduler"
	ulog "docker-relay-service/internal/utils"
)

// ActiveTask 描述一个正在进行的下载任务
type ActiveTask struct {
	Range     *model.DownloadRange
	StartTime time.Time
	MirrorURL string
	IsHedged  bool
}

// WorkerPool 任务执行池
type WorkerPool struct {
	maxConcurrency int
	policy         config.TransportPolicy
	client         *http.Client
	balancer       *scheduler.WeightBalancer
	scheduler      *scheduler.AdaptiveScheduler
	provider       provider.ResourceProvider
	resourceID     string
	destFile       *os.File
	onChunkDone    func(index int, size int64)
	onWorkerCount  func(delta int32)
	sliceSize      int64

	// 状态管理
	mu          sync.Mutex
	activeTasks map[int64]*ActiveTask // Key: Start Offset
	completed   map[int64]bool        // Key: Start Offset
	rangeLocks  map[int64]*sync.Mutex // Key: Start Offset (分片级写锁)
	hedgeCount  int32
}

func NewWorkerPool(
	maxConcurrency int,
	policy config.TransportPolicy,
	client *http.Client,
	balancer *scheduler.WeightBalancer,
	sch *scheduler.AdaptiveScheduler,
	rp provider.ResourceProvider,
	resID string,
	file *os.File,
	cb func(int, int64),
	onWorkerCount func(int32),
) *WorkerPool {
	return &WorkerPool{
		maxConcurrency: maxConcurrency,
		policy:         policy,
		client:         client,
		balancer:       balancer,
		scheduler:      sch,
		provider:       rp,
		resourceID:     resID,
		destFile:       file,
		onChunkDone:    cb,
		onWorkerCount:  onWorkerCount,
		activeTasks:    make(map[int64]*ActiveTask),
		completed:      make(map[int64]bool),
		rangeLocks:     make(map[int64]*sync.Mutex),
	}
}

func (p *WorkerPool) GetStats() map[string]interface{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	return map[string]interface{}{
		"active_tasks": len(p.activeTasks),
		"hedge_count":  atomic.LoadInt32(&p.hedgeCount),
	}
}

func (p *WorkerPool) getRangeLock(offset int64) *sync.Mutex {
	p.mu.Lock()
	defer p.mu.Unlock()
	if l, ok := p.rangeLocks[offset]; ok {
		return l
	}
	l := &sync.Mutex{}
	p.rangeLocks[offset] = l
	return l
}

func (p *WorkerPool) SetSliceSize(size int64) {
	p.sliceSize = size
}

func (p *WorkerPool) Start(ctx context.Context) error {
	var wg sync.WaitGroup
	errCh := make(chan error, p.maxConcurrency+1)
	
	ctxChild, cancel := context.WithCancel(ctx)
	defer cancel()
	
	go p.monitorHedging(ctxChild)

	for i := 0; i < p.maxConcurrency; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			if p.onWorkerCount != nil {
				p.onWorkerCount(1)
				defer p.onWorkerCount(-1)
			}
			worker := NewDownloadWorker(workerID, p.client, p.provider, p.resourceID, p.destFile, p.policy)

			for {
				select {
				case <-ctxChild.Done():
					return
				default:
					bestNode := p.balancer.SelectNodeForTask(p.scheduler.TotalSize())
					perf := p.balancer.GetNodePerf(bestNode)
					
					dr, ok := p.scheduler.GetNextRange(perf, p.sliceSize)
					if !ok {
						return
					}

					p.mu.Lock()
					p.activeTasks[dr.Start] = &ActiveTask{
						Range: dr, StartTime: time.Now(), MirrorURL: bestNode,
					}
					p.mu.Unlock()

					err := p.executeWithRetry(ctxChild, worker, bestNode, dr)
					
					p.mu.Lock()
					delete(p.activeTasks, dr.Start)
					p.mu.Unlock()

					if err != nil {
						p.mu.Lock()
						done := p.completed[dr.Start]
						p.mu.Unlock()
						
						if done {
							continue
						}

						ulog.Errorf("分片下载失败 [%d-%d]: %v", dr.Start, dr.End, err)
						errCh <- err
						cancel()
						return
					}
				}
			}
		}(i)
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		if err != nil {
			return err
		}
	}
	return nil
}

func (p *WorkerPool) monitorHedging(ctx context.Context) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p95 := p.balancer.GetP95Latency()
			threshold := time.Duration(float64(p95) * p.policy.HedgeThresholdMult)
			if threshold < p.policy.MinHedgeDelay {
				threshold = p.policy.MinHedgeDelay
			}

			p.mu.Lock()
			var toHedge []*ActiveTask
			for offset, task := range p.activeTasks {
				if !task.IsHedged && !p.completed[offset] && time.Since(task.StartTime) > threshold {
					task.IsHedged = true
					toHedge = append(toHedge, task)
				}
			}
			p.mu.Unlock()

			for _, task := range toHedge {
				fastest := p.balancer.SelectNodeForTask(p.scheduler.TotalSize())
				if fastest == task.MirrorURL {
					continue 
				}
				
				atomic.AddInt32(&p.hedgeCount, 1)
				ulog.Debugf("🚀 Hedging Triggered: Range [%d-%d] is slow on %s, hedging with %s (P95: %v)", 
					task.Range.Start, task.Range.End, task.MirrorURL, fastest, p95.Truncate(time.Millisecond))
				
				go func(t *ActiveTask, node string) {
					if p.onWorkerCount != nil {
						p.onWorkerCount(1)
						defer p.onWorkerCount(-1)
					}
					worker := NewDownloadWorker(-1, p.client, p.provider, p.resourceID, p.destFile, p.policy)
					_ = p.executeWithRetry(ctx, worker, node, t.Range)
				}(task, fastest)
			}
		}
	}
}

func (p *WorkerPool) executeWithRetry(ctx context.Context, w *DownloadWorker, node string, r *model.DownloadRange) error {
	maxRetries := p.policy.MaxRetries
	rangeLock := p.getRangeLock(r.Start)

	for i := 0; i <= maxRetries; i++ {
		p.mu.Lock()
		if p.completed[r.Start] {
			p.mu.Unlock()
			return nil
		}
		p.mu.Unlock()

		currentNode := node
		if i > 0 {
			currentNode = p.balancer.SelectNodeForTask(p.scheduler.TotalSize())
			delay := time.Duration(math.Pow(p.policy.BackoffBase, float64(i-1))) * p.policy.RetryDelay
			
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay):
			}
		}

		res, err := w.Execute(ctx, currentNode, r)
		
		if err == nil {
			rangeLock.Lock()
			p.mu.Lock()
			alreadyDone := p.completed[r.Start]
			if !alreadyDone {
				p.completed[r.Start] = true
			}
			p.mu.Unlock()

			if !alreadyDone {
				p.balancer.UpdateStats(currentNode, res.Duration, res.Size, true, scheduler.ReasonNone)
				if p.onChunkDone != nil {
					p.onChunkDone(int(r.Start), res.Size)
				}
			}
			rangeLock.Unlock()
			return nil
		}

		reason := scheduler.ReasonNone
		errStr := err.Error()
		if strings.Contains(errStr, scheduler.ReasonRangeUnsupported) || strings.Contains(errStr, "400") {
			reason = scheduler.ReasonRangeUnsupported
		} else if strings.Contains(errStr, scheduler.ReasonRateLimit) || strings.Contains(errStr, "429") {
			reason = scheduler.ReasonRateLimit
		} else if strings.Contains(errStr, scheduler.ReasonAuthDenied) || strings.Contains(errStr, "401") || strings.Contains(errStr, "403") {
			reason = scheduler.ReasonAuthDenied
		} else if strings.Contains(errStr, "timeout") || strings.Contains(errStr, "deadline") || strings.Contains(errStr, "canceled") {
			reason = scheduler.ReasonTimeout
		}

		p.balancer.UpdateStats(currentNode, 0, 0, false, reason)

		p.mu.Lock()
		doneByOthers := p.completed[r.Start]
		p.mu.Unlock()

		if !doneByOthers {
			ulog.Warnf("Range [%d-%d] failed on %s (Attempt %d): %v", r.Start, r.End, currentNode, i+1, err)
		} else {
			return nil
		}
	}

	return fmt.Errorf("range [%d-%d] failed after %d retries", r.Start, r.End, maxRetries)
}
