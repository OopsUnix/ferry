# docker-relay-service

## 项目概述

本项目旨在开发一个高性能的Go语言容器镜像下载工具，实现从多个镜像源对Docker 镜像层的并发分片下载，具备动态负载均衡和断点续传功能。项目结合 Docker 镜像的分层存储机制（基于 OCI 规范）和 HTTP 协议的断点续传能力，基于Docker Registry v2 API规范，充分利用镜像源列表实现高速下载。

### 核心功能
- **多镜像并发下载**: 同时从多个镜像源进行分片下载，大幅提升下载速度
- **动态负载均衡**: 实时监测各镜像源速度，自动分配下载任务
- **断点续传支持**: 网络中断后可从中断处继续下载，节省时间和带宽

### 性能目标
- 下载速度提升3-5倍（相比单源下载）
- 支持1000+并发连接
- 99.9%的下载成功率
- 内存占用 < 100MB，CPU使用率 < 30%

## 实现目标与使用说明

### 应用目标
- 提供单一二进制程序或 Docker 镜像的运行形态。
- 程序启动后同时监听两个端口：
  - `8080`（服务端口）：处理来自 Docker 客户端的镜像拉取请求（兼容 Docker Registry v2 API 的 `/v2/...` 拉取流程），作为多镜像并发的“代理/镜像加速入口”。
  - `8081`（Web 管理端口）：提供健康检查、监控指标与基础管理界面（用于查看镜源状态、负载与错误统计）。
- 通过智能负载均衡与并发分片策略，将拉取请求自动路由到最优镜像源，支持断点续传、重定向处理与速率限制策略。

### 使用说明（Docker 客户端配置）
- 在 Docker 守护进程配置文件 `daemon.json` 中，设置 `registry-mirrors` 指向本程序的服务地址：
```json
{
  "registry-mirrors": [
    "http://<server-host>:8080"
    // 如启用 TLS，则使用 https："https://<server-host>:8080"
  ]
}
```
- 保存后重启 Docker 守护进程使配置生效（不同系统重启命令有所差异）。
- 部署与启动示例：
  - 二进制：`./downloader --listen :8080 --admin :8081 --mirrors ./mirrors.txt`
  - Docker：`docker run -p 8080:8080 -p 8081:8081 <image>`
- 管理界面访问：`http://<server-host>:8081` 可查看健康状态与镜源监控（随后里程碑逐步完善）。

### 开发阶段调试手段（保留 CLI）
- 在开发与测试阶段，保留当前 CLI 参数作为调试工具，不影响最终服务模式：
  - `--all --best --head --get --image --timeout --workers --mirrors --mirror` 等，用于镜源探测、选择与 manifest 流程验证。
- 正式部署时，推荐以“服务模式”运行并通过 Docker 客户端的 `registry-mirrors` 使用本程序。

## 技术架构

### 核心技术栈
- **编程语言**: Go 1.21+
- **网络库**: 优先使用标准`net/http`并调优`Transport`（减少复杂度与兼容性问题）
- **并发模型**: Worker Pool模式 + 生产者消费者模式，结合`context`与`errgroup`实现取消与错误传播
- **数据存储**: BoltDB（状态存储，事务化写入，单写入者模型）
- **配置管理**: Viper（支持环境变量与文件配置）
- **同步工具**: `x/sync/semaphore`用于有界并发控制

### 架构设计
```
+----------------+     +----------------+     +----------------+
|   API客户端    |     |  并发控制器    |     |  负载均衡器    |
+----------------+     +----------------+     +----------------+
        |                     |                     |
        v                     v                     v
+----------------+     +----------------+     +----------------+
| 认证Token管理  |     |  分片下载器    |     | 速度监测模块   |
+----------------+     +----------------+     +----------------+
        |                     |                     |
        v                     v                     v
+----------------+     +----------------+     +----------------+
| Manifest解析   |     | 断点续传管理    |     | 任务分配算法   |
+----------------+     +----------------+     +----------------+
```

## 功能模块

### 1. 认证模块 (Auth Module)
- Bearer Token获取与管理
- Basic认证支持
- Token缓存与刷新机制

### 2. 镜像发现模块 (Discovery Module)
- Manifest解析（v2和OCI格式）
- Layer信息提取
- 镜像标签解析

### 3. 并发下载模块 (Concurrent Download Module)
- 分片下载策略（Range请求）
- 连接池管理
- 流量控制与限速

### 4. 负载均衡模块 (Load Balancer Module)
- 实时速度监测（滑动窗口吞吐量与失败率）
- 健康检查机制（超时、429速率限制、5xx失败）
- 智能任务分配算法（加权轮询/最少连接为起步，逐步引入动态权重）
- 降级策略：源不支持Range或频繁失败时临时降权或移除

### 5. 断点续传模块 (Resume Module)
- 下载状态持久化
- Digest验证机制
- 块级完整性校验

### 6. 监控统计模块 (Monitoring Module)
- 实时下载进度显示
- 性能指标收集
- 日志记录与分析

## 项目结构

```
docker-relay-service/
├── cmd/
│   └── server/              # 主程序入口（轻量入口）
├── internal/
│   ├── server/              # 服务层
│   │   ├── service/         # /v2 路由与加速代理
│   │   ├── auth/            # Token代理、缓存与认证
│   │   └── admin/           # 管理端 /health /stats
│   ├── registry/            # Docker Registry 客户端
│   ├── downloader/          # Range分片下载器与性能监控
│   ├── concurrent/          # 并发控制模块
│   ├── resume/              # 断点续传管理
│   ├── balancer/            # 动态负载均衡
│   ├── monitoring/          # 监控指标、进度与统计输出
│   ├── config/              # 配置管理
│   └── utils/               # 通用工具与日志
├── pkg/
│   ├── types/               # 公共类型定义
│   └── storage/             # 存储接口与BoltDB实现
├── test/                    # 单元/集成/性能测试
├── README.md
├── mirrors.txt              # 镜像源文件
├── config.yaml              # 配置文件
├── go.mod
├── go.sum
└── docs/
    ├── 多镜像并发下载器开发方案.md
    └── 容器镜像拉取API接口请求过程解析.md
```

## 开发流程

### 阶段一：核心API实现 (2周)
1. **Docker Registry v2客户端开发**
   - Token获取接口实现
   - Manifest获取与解析
   - Blob下载接口实现

2. **基础下载功能**
   - 单镜像源下载
   - 基本错误处理
   - 进度显示

### 阶段二：并发与负载均衡 (3周)
1. **多镜像源并发下载**
   - Worker池实现
   - 分片策略设计
   - 结果合并机制

2. **动态负载均衡**
   - 速度监测算法
   - 任务分配策略
   - 故障转移机制

### 阶段三：高级功能实现 (2周)
1. **断点续传功能**
   - 状态存储设计
   - 完整性验证
   - 恢复机制

2. **性能优化**
   - 连接复用
   - 内存管理
   - 缓存策略

### 阶段四：测试与优化 (1周)
1. **单元测试覆盖**
2. **性能基准测试**
3. **稳定性测试**

## API接口流程

基于Docker Registry v2规范，下载流程如下：

### 1. 获取Bearer Token
```
GET /v2/ → 401 → Www-Authenticate头
GET /service/token?service=xxx&scope=repository:ns/repo:pull
```

### 2. 获取Manifest
```
HEAD /v2/ns/repo/manifests/tag → Docker-Content-Digest
GET /v2/ns/repo/manifests/tag → Manifest内容
```

### 3. 并发下载Blobs
```
GET /v2/ns/repo/blobs/sha256:digest → 分层下载
```
### 4. 多架构支持（Manifest List）
```
GET /v2/ns/repo/manifests/<digest|tag>（manifest list）
→ 选择匹配的平台(os/arch/variant)的子manifest
→ 继续按manifest流程下载对应layers
```

### 5. 重定向与Range能力探测
- 307/308重定向到对象存储时，自动跟随并保留方法与关键头；缓存重定向目标减少握手
- 探测`Accept-Ranges`或206响应，不支持Range则降级为整块下载或单源策略

## 镜像源配置

当前可用镜像源（来自mirrors.txt）：
- https://docker.1ms.run
- https://docker.xuanyuan.me
- https://dockerproxy.net
- https://hub.rat.dev
- https://docker.m.ixdev.cn
- https://docker.amingg.com

## 测试策略

### 单元测试
- API客户端功能测试
- 并发控制器测试
- 负载均衡算法验证

### 集成测试
- 多镜像源下载场景测试
- 断点续传功能测试
- 错误恢复测试

### 性能测试
- 并发连接数压力测试
- 下载速度基准测试
- 内存使用分析

### 稳定性测试
- 长时间运行测试
- 网络异常模拟测试
- 资源泄漏检测

## 关键技术挑战与解决方案

### 1. 并发控制
**挑战**: 管理大量goroutine，避免资源竞争
**解决方案**: 使用Go的goroutine和channel，实现Worker Pool模式

### 2. 负载均衡
**挑战**: 实时监测镜像源性能并动态分配任务
**解决方案**: 基于加权轮询算法，结合实时速度数据

### 3. 断点续传
**挑战**: 确保下载中断后能够正确恢复
**解决方案**: 基于BoltDB存储下载状态，digest验证完整性

### 4. 错误处理
**挑战**: 处理网络异常和镜像源故障
**解决方案**: 完善的错误恢复和重试机制

## 依赖管理

### 主要依赖
```go
require (
    github.com/spf13/viper v1.16.0
    go.etcd.io/bbolt v1.3.7
    github.com/stretchr/testify v1.8.4
    golang.org/x/sync v0.7.0
)
```

### 开发工具
- Go 1.21+
- Git
- Makefile（构建自动化）
- Docker（容器化测试）

## 部署方案

### 二进制部署
```bash
# 构建
make build

# 运行
./downloader -config config.yaml
```

### Docker部署
```dockerfile
FROM golang:1.21-alpine AS builder
WORKDIR /app
COPY . .
RUN go build -trimpath -ldflags "-s -w" -o downloader ./cmd/downloader

FROM alpine:latest
COPY --from=builder /app/downloader /usr/local/bin/
ENTRYPOINT ["downloader"]
```

## 监控与日志

### 监控指标
- 下载速度（MB/s）
- 并发连接数
- 各镜像源成功率
- 内存使用情况
- 失败率与HTTP状态分布（含429/5xx）
- 每源平均响应时间与吞吐
- Range能力支持比率与降级次数

### 日志格式
```json
{
    "timestamp": "2024-01-01T12:00:00Z",
    "level": "info",
    "module": "downloader",
    "message": "Download completed",
    "image": "nginx:latest",
    "size": "132MB",
    "duration": "45.2s",
    "avg_speed": "2.92MB/s"
}
```

## 风险评估与应对

### 技术风险
1. **镜像源稳定性**: 多个镜像源可能同时不可用
   - 应对：实现故障转移和备用源机制

2. **网络波动**: 影响下载速度和稳定性
   - 应对：智能重试和速度适应算法

3. **API变更**: Docker Registry API可能更新
   - 应对：模块化设计，易于扩展

### 进度风险
1. **并发控制复杂度**: 可能影响开发进度
   - 应对：分阶段开发，优先实现核心功能

2. **测试覆盖率**: 确保各种场景都被覆盖
   - 应对：自动化测试和持续集成

## 实施挑战与优化建议

尽管方案整体可行性高，但在具体实施中仍存在挑战，建议如下：

### 1. 负载均衡算法的复杂度
- **挑战**: “智能任务分配算法”的实现比预想的要复杂，实时测速本身会消耗网络资源，且需要处理速度抖动问题。
- **建议**: 开发初期可采用**加权轮询**或**最少连接数**等相对简单的算法保证核心功能稳定，后续再迭代为更高级的动态测速算法。

### 2. 断点续传的原子性与一致性
- **挑战**: 高并发下更新下载状态时，需保证数据写入的原子性，防止状态文件损坏。
- **建议**: 实现断点续传模块时，必须使用BoltDB的**事务（Transaction）**来保证每次状态更新的完整性。同时，建议在程序启动时增加对状态文件的完整性校验机制。

### 3. API速率限制（Rate Limiting）
- **挑战**: 公共镜像仓库普遍存在API速率限制，高并发请求极易触发限制（HTTP 429），导致IP被临时封禁。
- **建议**: 在API客户端中必须加入对`HTTP 429 (Too Many Requests)`响应码的处理逻辑，并实现**指数退避（Exponential Backoff）**的重试策略，避免对服务器造成过大压力。
  - 引入每源速率限制器（令牌桶）与全局并发上限，防止过载

### 4. 测试的复杂性与稳定性
- **挑战**: 依赖外部网络和服务的集成测试通常不稳定且耗时。
- **建议**: 强烈建议在项目初期就搭建一个**Mock Server**来模拟Docker Registry的行为。这使得在离线环境下也能对API客户端、并发下载、错误处理等核心逻辑进行稳定、快速的自动化测试。
  - 使用本地`registry:2`作为受控环境，模拟重定向与速率限制

### 5. Range不支持与源不一致
- **挑战**: 部分源不支持Range或返回的`Docker-Content-Digest`与manifest不一致。
- **建议**: 启动期对各源进行`HEAD`探测与能力标注；不支持Range则标记降级路径；digest不一致的源直接剔除。

### 6. 资源控制与性能调优
- **建议**: 配置`MaxIdleConns`、`MaxIdleConnsPerHost`、`MaxConnsPerHost`、`IdleConnTimeout`，并禁用自动解压（`DisableCompression`）；使用缓冲池与有界队列避免内存暴涨。

## 后续扩展

### 短期扩展
- 支持更多镜像格式（OCI、Singularity等）
- 添加GUI界面
- 支持插件系统

### 长期规划
- 集群部署支持
- 分布式缓存
- 智能预取功能

## 里程碑与优先级规划

- 里程碑1（基础可用）：`net/http`客户端、token获取、manifest/blob单源下载、完整性校验、基础日志
- 里程碑2（多源并发）：分片模型、调度与队列、初级负载均衡（加权轮询/最少连接）、片级重试
- 里程碑3（续传与健壮性）：BoltDB状态持久化、启动恢复、指数退避、健康检查、故障转移
- 里程碑4（平台与优化）：manifest list选择、重定向优化、连接池调优、性能基准与压测报告
- 里程碑5（生产就绪）：配置管理、监控指标、详细日志/审计、Docker镜像发布与部署文档

---

*本方案基于Docker Registry v2 API规范设计，充分利用Go语言的高并发特性，旨在提供高效稳定的容器镜像下载解决方案。*