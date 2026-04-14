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
- 支持用户自定义服务域名和对应SSL证书
- 程序启动时有两种检测机制：
  - 首先检测是否存在config配置文件和cert目录，如不存在则生成config配置文件模板和创建cert目录，提醒用户更改配置文件和复制证书到cert目录并重启程序。
  - 如果存在config配置文件和cert目录，则会：校验配置文件各项是否正常，校验cert目录下的SSL证书是否和配置文件中设置的域名是否匹配。配置文件异常或证书不匹配，则报错对应异常，提醒用户检查并结束程序。

- 通过智能负载均衡与并发分片策略，将拉取请求负载到多个镜像源实现带宽叠加，支持断点续传、重定向处理与速率限制策略。
- 部署与启动示例：
  - 二进制：`./docker-relay-service --domain proxy.example.com`
  - Docker：`docker run -p 8443:443 -e DOAMIN=proxy.example.com <image>`
- 界面访问：`https://proxy.example.com:8443` 可查看健康状态与镜源监控。

### 使用说明

#### 测试拉取

```bash
docker pull proxy.example.com:8443/library/alpine:latest
```

#### Docker 客户端配置

- 在 Docker 守护进程配置文件 `daemon.json` 中，设置 `registry-mirrors` 指向本程序的服务地址：
```json
{
  "registry-mirrors": [
    "https://proxy.example.com:8443"
  ]
}
```
- 保存后重启 Docker 守护进程使配置生效（不同系统重启命令有所差异）。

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
│   └── server/              # 程序启动入口（轻量化，负责基础初始化）
│       ├── main.go          # 启动流程编排
│       └── flag.go          # 命令行参数与环境预检
├── internal/
│   ├── dispatcher.go        # 核心调度器（一级调度）：统筹全局加速模块与管理模块
│   ├── registry/            # Docker 镜像加速模块（二级调度）
│   │   ├── dispatcher.go    # Registry 模块调度：协调 API、Client 和 Service
│   │   ├── types.go         # 跨包共享的数据结构定义（中立地带）
│   │   ├── api/             # API 接入层：处理 Docker V2 协议与认证路由
│   │   │   ├── handler.go   # Docker V2 API 处理器
│   │   │   └── token_cache.go # 认证令牌缓存管理
│   │   ├── client/          # 客户端层：封装与上游 Registry 的交互逻辑
│   │   │   ├── client.go    # 上游交互 HTTP 客户端
│   │   │   └── manifest_processor.go # 镜像清单解析与缓存检查
│   │   └── service/         # 核心服务层：实现并发下载与流式合并引擎
│   │       ├── multi_mirror_service.go # Service 包主入口，提供完整下载服务
│   │       ├── layer_downloader.go # 分片并发下载逻辑与负载均衡
│   │       ├── connection_pool.go # 镜源持久连接池管理
│   │       └── stream_merger.go   # 流式数据合并逻辑
│   ├── server/              # 基础设施层：负责通讯协议与全局路由
│   │   ├── server.go        # 网络监听、HTTPS 自动重定向与协议嗅探
│   │   └── admin_handler.go # 全局监控 UI 与管理 API 处理器
│   ├── monitoring/          # 监控指标收集与统计
│   ├── config/              # 全局配置管理
│   └── utils/               # 通用工具集（文件校验、证书验证等）
├── frontend/                # 前端管理界面资源 (Vue/React)
├── mirrors.txt              # 镜像源文件列表
├── config.yaml              # 配置文件
└── docs/                    # 技术方案与架构说明文档
```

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

