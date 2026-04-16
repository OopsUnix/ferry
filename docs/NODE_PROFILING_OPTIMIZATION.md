# 并发下载引擎：节点画像归因与“不分片高并发”调度优化方案

## 1. 背景与目标

目前引擎对镜像源节点的评估模型较为单一。当节点不支持 HTTP Range 请求（返回 400 或强制 200）时，会被引擎误判为下载错误，最终导致连续失败并被 `Banned`。

**目标：**
1. **精准归因**：持久化记录节点异常的具体原因（不支持分片、限流、认证失败等）。
2. **资源最大化利用**：针对“不支持分片但可用”的节点，实施“不分片高并发”策略，使其专注于小文件全量下载，发挥其带宽潜力。

## 2. 节点画像增强 (Reputation Module)

升级 `NodeReputation` 结构，从“信用分”转向“特征画像”。

### 2.1 新增字段
- `supports_range (bool)`: 标识节点是否具备分片下载能力。
- `reason (string)`: 记录节点受限的具体原因（如 `ERR_RANGE_UNSUPPORTED`, `ERR_RATE_LIMIT`）。
- `max_full_file_size (int64)`: 允许该节点进行全量下载的最大文件阈值（动态自适应）。

### 2.2 状态归因逻辑
- **ERR_RANGE_UNSUPPORTED**: Range 请求返回 400 或非 206 状态，但全量请求成功。
- **ERR_RATE_LIMIT**: 接口返回 429 状态码。
- **ERR_AUTH_DENIED**: 认证环节报错或 Token 刷新失败。
- **ERR_TIMEOUT**: 基础网络连接超时。

## 3. 调度算法重构 (Scheduler Module)

让调度器具备“能力感知”能力，实现因材施教。

### 3.1 任务分发准则
- **分片下载 (Large Files)**: 严格过滤掉 `supports_range = false` 的节点。
- **全量下载 (Small Files)**: 
    - 资源总大小 $\le$ `max_full_file_size` 的任务进入全量下载路径。
    - `No-Range` 节点作为此类任务的首选节点。
    - 支持多个小文件同时通过多个连接在同一节点下载，实现“不分片高并发”。

### 3.2 自适应阈值 (`MaxFullFileSize`)
- **初始值**: 默认 1MB (对应默认 `SliceSize`)。
- **动态提升**: 若节点在全量下载 1MB 文件时速率表现优异，自动按阶梯提升阈值（2MB -> 5MB -> 10MB）。
- **动态降级**: 若大文件全量下载出现超时或高频失败，回退阈值。

## 4. 探测与上报机制 (Service Module)

### 4.1 精准探测
- 初始探测时增加“能力判定”环节。若 Range 请求失败，立即追加一次全量 HEAD 探测，以区分是“节点失效”还是“不支持分片”。

### 4.2 错误反馈
- 传输层 Worker 在捕获到 400 Bad Request 后，不再单纯上报失败，而是上报具体原因给信誉库。

## 5. UI 与 API 适配

- **API**: `/stats` 接口增加 `reason`、`supports_range`、`max_full_file_size` 字段输出。
- **UI**: 
    - 状态列细化展示：`Limited (No-Range)` / `Limited (Throttled)`。
    - 鼠标悬停显示详细的错误描述。

## 6. 实施路线图

1. **Phase 1**: 升级 `reputation.go` 数据模型与持久化。
2. **Phase 2**: 升级 `docker_service.go` 探测与归因上报逻辑。
3. **Phase 3**: 重构 `WeightBalancer` 与调度逻辑，实现能力过滤与阈值分配。
4. **Phase 4**: 前端可视化适配。
