# hubps-downloader (Server Mode)

最小可运行版本：
- 读取 `../mirrors.txt`
- 使用调优的 `net/http` 客户端
- 对首个镜像源执行 `/v2/` Ping 并打印状态码

运行（CLI 探测模式）：
```
cd cmd/downloader
go run .
```

命令行参数：
- `--all` 扫描所有镜源并打印状态码与耗时
- `--mirror <URL>` 指定单个镜源进行 Ping
- `--timeout <duration>` 请求超时（默认 10s）
- `--mirrors <path>` 指定 mirrors.txt 路径（默认 `../mirrors.txt`）
- `--workers <n>` 并发扫描的 worker 数（默认 4）
- `--best` 自动选择最快可用镜源（并发探测，优先低延迟与200状态）

示例：
```
# 默认使用 mirrors.txt 的首个镜源
go run .

# 并发扫描全部镜源
go run . --all --workers 6

# 指定镜源与超时
go run . --mirror https://dockerproxy.net --timeout 5s

# 自动选择最快镜源
go run . --best --workers 6
```

服务模式：
```
cd cmd/server
go run . --listen :5443 --admin :5003 --mirrors ../mirrors.txt --workers 6
```

说明：
- `:5443` 提供 `/v2/` 路由代理（Docker Registry v2 拉取路径）。
- `:5003` 提供管理页面与健康检查：`/` 与 `/healthz`。
- 生产环境下，将 Docker `daemon.json` 的 `registry-mirrors` 指向该服务地址。

平台选择透明原则：
- 平台选择（Manifest List 中的具体 `os/arch[/variant]`）由 Docker 客户端决定，例如 `docker pull --platform linux/amd64 library/alpine:latest`。
- 服务模式仅做透明代理：不覆盖客户端的 `Accept` 头、不主动进行 tag→digest 替换，也不在服务端“替用户”选择平台。
- 加速策略聚焦 Blob 路径（`/v2/<repo>/blobs/<digest>`），在不改变 API 语义的前提下进行并发与负载均衡优化。

加速与下载策略（当前与计划）：
- 当前：保留原始 `/v2/` 语义，透传认证与头部；在 CLI 中提供平台解析与基础 Blob 下载验证。
- 下一步：在服务端对 Blob 下载进行并发 Range 分片与可选断点续传（客户端显式 Range 时保持透传；未显式 Range 时启用整文件并发拼接）。
- Token 缓存与刷新：减少重复 401 获取；对同一仓库 `scope=repository:<repo>:pull` 复用 token，并在过期时自动刷新。
- 管理端口统计：增加镜源健康（200/401）、时延、错误计数与最近下载记录的展示接口。