// pool.go 实现了下载 Worker 池、全局并发控制及基于 P95 的对冲 (Hedging) 逻辑。

package transport

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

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
	client         *http.Client
	balancer       *scheduler.WeightBalancer
	scheduler      *scheduler.AdaptiveScheduler
	provider       provider.ResourceProvider
	resourceID     string
	destFile       *os.File
	onChunkDone    func(index int, size int64)

	// 对冲监控
	mu          sync.Mutex
	activeTasks map[int]*ActiveTask // Key: Start Offset
	completed   map[int]bool
	hedgeCount  int32
}

func (p *WorkerPool) GetStats() map[string]interface{} {
	return map[string]interface{}{
		"active_tasks": len(p.activeTasks),
		"hedge_count":  atomic.LoadInt32(&p.hedgeCount),
	}
}

func NewWorkerPool(
	maxConcurrency int,
	client *http.Client,
	balancer *scheduler.WeightBalancer,
	sch *scheduler.AdaptiveScheduler,
	rp provider.ResourceProvider,
	resID string,
	file *os.File,
	cb func(int, int64),
) *WorkerPool {
	return &WorkerPool{
		maxConcurrency: maxConcurrency,
		client:         client,
		balancer:       balancer,
		scheduler:      sch,
		provider:       rp,
		resourceID:     resID,
		destFile:       file,
		onChunkDone:    cb,
		activeTasks:    make(map[int]*ActiveTask),
		completed:      make(map[int]bool),
	}
}

func (p *WorkerPool) Start(ctx context.Context) error {
	var wg sync.WaitGroup
	errCh := make(chan error, p.maxConcurrency+1)
	
	// 启动对冲监控协程
	ctxChild, cancel := context.WithCancel(ctx)
	defer cancel()
	
	go p.monitorHedging(ctxChild)

	for i := 0; i < p.maxConcurrency; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			worker := NewDownloadWorker(workerID, p.client, p.provider, p.resourceID, p.destFile)

			for {
				select {
				case <-ctxChild.Done():
					return
				default:
					bestNode := p.balancer.SelectBestNode()
					perf := p.balancer.GetNodePerf(bestNode)
					
					dr, ok := p.scheduler.GetNextRange(perf)
					if !ok {
						return
					}

					// 注册为活动任务
					p.mu.Lock()
					p.activeTasks[int(dr.Start)] = &ActiveTask{
						Range: dr, StartTime: time.Now(), MirrorURL: bestNode,
					}
					p.mu.Unlock()

					err := p.executeWithRetry(ctxChild, worker, bestNode, dr)
					
					// 清理活动任务
					p.mu.Lock()
					delete(p.activeTasks, int(dr.Start))
					p.completed[int(dr.Start)] = true
					p.mu.Unlock()

					if err != nil {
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

// monitorHedging 监控长尾任务并触发对冲
func (p *WorkerPool) monitorHedging(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p95 := p.balancer.GetP95Latency()
			threshold := time.Duration(float64(p95) * 1.5)
			if threshold < 5*time.Second {
				threshold = 5 * time.Second
			}

			p.mu.Lock()
			var toHedge []*ActiveTask
			for _, task := range p.activeTasks {
				if !task.IsHedged && time.Since(task.StartTime) > threshold {
					task.IsHedged = true
					toHedge = append(toHedge, task)
				}
			}
			p.mu.Unlock()

			for _, task := range toHedge {
				fastest := p.balancer.SelectBestNode()
				ulog.Debugf("🚀 Hedging Triggered: Range [%d-%d] is slow on %s, hedging with %s (P95: %v)", 
					task.Range.Start, task.Range.End, task.MirrorURL, fastest, p95.Truncate(time.Millisecond))
				
				// 启动一个临时的对冲 Worker
				go func(t *ActiveTask, node string) {
					worker := NewDownloadWorker(-1, p.client, p.provider, p.resourceID, p.destFile)
					p.executeWithRetry(ctx, worker, node, t.Range)
					
					p.mu.Lock()
					p.completed[int(t.Range.Start)] = true
					p.mu.Unlock()
				}(task, fastest)
			}
		}
	}
}

func (p *WorkerPool) executeWithRetry(ctx context.Context, w *DownloadWorker, node string, r *model.DownloadRange) error {
	maxRetries := 3
	for i := 0; i <= maxRetries; i++ {
		// 检查任务是否已由其他对冲 Worker 完成
		p.mu.Lock()
		if p.completed[int(r.Start)] && i > 0 {
			p.mu.Unlock()
			return nil
		}
		p.mu.Unlock()

		currentNode := node
		if i > 0 {
			currentNode = p.balancer.SelectBestNode()
			delay := time.Duration(math.Pow(2, float64(i))) * time.Second
			
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}

		res, err := w.Execute(ctx, currentNode, r)
		if err == nil {
			// 再次检查是否已经有人完成，防止重复标记位图
			p.mu.Lock()
			alreadyDone := p.completed[int(r.Start)]
			p.completed[int(r.Start)] = true
			p.mu.Unlock()

			if !alreadyDone {
				p.balancer.UpdateStats(currentNode, res.Duration, res.Size, true)
				if p.onChunkDone != nil {
					p.onChunkDone(int(r.Start), res.Size)
				}
			}
			return nil
		}

		p.balancer.UpdateStats(currentNode, 0, 0, false)
		ulog.Warnf("Range [%d-%d] failed on %s: %v", r.Start, r.End, currentNode, err)
	}

	return fmt.Errorf("range [%d-%d] failed after %d retries", r.Start, r.End, maxRetries)
}
