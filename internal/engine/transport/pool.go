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

	"github.com/oopsunix/ferry/internal/config"
	"github.com/oopsunix/ferry/internal/engine/model"
	"github.com/oopsunix/ferry/internal/engine/provider"
	"github.com/oopsunix/ferry/internal/engine/scheduler"
	"github.com/oopsunix/ferry/internal/monitoring"
	ulog "github.com/oopsunix/ferry/internal/utils"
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
	onWorkerCount  func(delta int32) // 活跃传输连接数增减回调 (由 executeWithRetry 在真实传输期间调用)
	onProgress     func(int64)       // 分片传输字节进度回调 (实时, 供上游速率统计)
	sliceSize      int64

	// 状态管理
	mu            sync.Mutex
	activeTasks   map[int64]*ActiveTask // Key: Start Offset
	completed     map[int64]bool        // Key: Start Offset
	rangeLocks    map[int64]*sync.Mutex // Key: Start Offset (分片级写锁)
	failedRounds  map[int64]int         // Key: Start Offset (分片全量重试轮数)
	hedgeCount    int32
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
	onProgress func(int64),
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
		onProgress:     onProgress,
		activeTasks:   make(map[int64]*ActiveTask),
		completed:     make(map[int64]bool),
		rangeLocks:    make(map[int64]*sync.Mutex),
		failedRounds:  make(map[int64]int),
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
			// 活跃连接计数不在此处维护: worker goroutine 在空转领任务/重试退避/
			// 等待慢源超时时并无数据流动, 若按存活期计数会与吞吐速率长期不一致
			// (速率已归零而并发数仍高挂)。真实计数见 executeWithRetry。
			worker := NewDownloadWorker(workerID, p.client, p.provider, p.resourceID, p.destFile, p.policy, p.onProgress)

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

					ulog.Tracef("分片分配 [%d-%d] → %s (Worker #%d)", dr.Start, dr.End, bestNode, workerID)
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

						// 分片失败不立即终止全局下载: 慢/坏源环境下一个坑源
						// 连败 3 次不应作废其余已完成的分片。该分片插回复用队列
						// 由空闲 worker 换节点重试 (executeWithRetry 内部已尝试 3 个节点)。
						// 仅当同一分片多轮彻底穷尽后才判定失败终止全局。
						p.mu.Lock()
						p.failedRounds[dr.Start]++
						rounds := p.failedRounds[dr.Start]
						p.mu.Unlock()

						ulog.Errorf("分片下载失败 [%d-%d] (第 %d 轮): %v", dr.Start, dr.End, rounds, err)
						if rounds >= 3 {
							errCh <- err
							cancel()
							return
						}
						p.scheduler.RetryFailedRange(dr)
						continue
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
					worker := NewDownloadWorker(-1, p.client, p.provider, p.resourceID, p.destFile, p.policy, p.onProgress)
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

		// 活跃连接计数: 仅在真实执行分片传输期间生效 (Execute 前后)。
		// 这保证统计口径与吞吐速率一致: 无数据流动的重试退避/超时等待不计入,
		// 速率归零后计数随当前连接超时/结束同步回落, 不会长期虚高。
		if p.onWorkerCount != nil {
			p.onWorkerCount(1)
		}
		res, err := w.Execute(ctx, currentNode, r)
		if p.onWorkerCount != nil {
			p.onWorkerCount(-1)
		}

		if err == nil {
			monitoring.ObserveMirrorRequest(currentNode, true, res.Duration)
			ulog.Tracef("分片下载成功 [%d-%d] via %s (%s, 耗时 %v)",
				r.Start, r.End, currentNode, ulog.FormatBytes(res.Size), res.Duration.Truncate(time.Millisecond))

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
		} else if strings.Contains(errStr, "no such host") || strings.Contains(errStr, "x509") ||
			strings.Contains(errStr, "certificate") || strings.Contains(errStr, "connection refused") {
			// DNS 不存在 / 证书错误 / 端口拒绝: 硬性不可达, 调度器将立即隔离该节点
			reason = scheduler.ReasonUnavailable
		} else if strings.Contains(errStr, "timeout") || strings.Contains(errStr, "deadline") || strings.Contains(errStr, "canceled") {
			reason = scheduler.ReasonTimeout
		}

		p.balancer.UpdateStats(currentNode, 0, 0, false, reason)
		monitoring.ObserveMirrorRequest(currentNode, false, 0)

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
