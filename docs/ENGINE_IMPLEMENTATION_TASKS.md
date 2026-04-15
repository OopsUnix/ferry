# 通用并发分片下载引擎开发事项清单 (Implementation Tasks)

## Phase 1: 核心模型与接口定义 (Core Models & Interfaces)
- [x] 1.1 定义通用分片模型 (`Range`, `Chunk`, `ChunkResult`) - `internal/engine/model`
- [x] 1.2 定义资源提供者接口 (`ResourceProvider`) - `internal/engine/provider`
- [x] 1.3 定义内核引擎接口 (`DownloadEngine`) - `internal/engine/core`

## Phase 2: 存储与状态持久化 (Storage & Persistence)
- [x] 2.1 实现磁盘空间预分配 (`fallocate/truncate`)
- [x] 2.2 实现基于 `.meta` 的位图状态记录器 (Bitmap Persistence)
- [x] 2.3 实现内容寻址缓存管理 (CAS - Content Addressable Storage)

## Phase 3: 调度算法与负载均衡 (Scheduling & Balancing)
- [x] 3.1 实现固定分片策略 (Fixed Slicing)
- [x] 3.2 实现拉取式自适应分片调度器 (Adaptive Pull-based Scheduler)
- [x] 3.3 实现多源加权评分算法与画像系统 (Weight Balancer)
- [x] 3.4 升级调度器为基于 Thompson Sampling 的概率采样算法
- [x] 3.5 实现持久化节点信誉画像库 (Reputation Store)

## Phase 4: 传输与并发控制 (Transport & Concurrency)
- [x] 4.1 实现全局并发连接池与信号量控制
- [x] 4.2 实现基于 HTTP/2/3 的分片下载 Worker
- [x] 4.3 实现指数退避重试与跨源切换逻辑
- [x] 4.4 实现基于 P95+2σ 的自适应对冲触发机制 (Hedging)

## Phase 5: 流式合并与乱序重组 (Streaming & Reassembly)
- [x] 5.1 实现滑动窗口乱序重组器 (Sliding Window Merger)
- [x] 5.2 实现背压控制机制 (Backpressure Control)
- [x] 5.3 集成流式哈希校验 (In-flight Integrity Check)
- [x] 5.4 优化 IO 架构为稀疏直写 (Sparse Write) + 进度巡检读取模式

## Phase 6: 测试验证与性能调优 (Validation)
- [x] 6.1 编写单元测试 (Unit Tests)
- [x] 6.2 编写端到端集成测试 (E2E Tests)
- [x] 6.3 模拟慢速源/抖动源进行对冲机制验证 (Hedging Test)

## Phase 7: 模块迁移与集成 (Migration)
- [x] 7.1 将 Docker Registry 模块适配至新引擎
- [x] 7.2 清理并移除旧版 `layer_downloader.go` 和 `stream_merger.go`
