# syntax=docker/dockerfile:1

# ---------- 构建阶段 ----------
FROM golang:1.23-alpine AS builder

WORKDIR /src

# 先拷贝依赖清单，利用层缓存加速重复构建
COPY go.mod go.sum ./
RUN go mod download

COPY . .

# 静态编译，便于在 alpine/distroless 运行时中直接运行
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags "-s -w" -o /out/ferry ./cmd/server

# ---------- 运行阶段 ----------
FROM alpine:3.20

# 出站访问 Docker Registry / 镜像源需要 CA 证书；tzdata 供日志时区使用；su-exec 用于降权
RUN apk add --no-cache ca-certificates tzdata su-exec \
    && adduser -D -H -u 10001 ferry \
    && mkdir -p /data/cert /data/cache

COPY --from=builder /out/ferry /usr/local/bin/ferry
COPY docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh
RUN chmod +x /usr/local/bin/docker-entrypoint.sh

# 配置、证书、缓存目录建议通过卷挂载到 /data 下：
#   /data/config.yaml   服务配置（首次无配置时程序会生成模板并退出提醒）
#   /data/cert/         TLS 证书与私钥
#   /data/cache/        分片下载缓存
#   /data/mirrors.json  镜像源列表（也可用 -mirrors 指向 URL）
WORKDIR /data

# 以 root 启动，由 docker-entrypoint.sh 修正挂载点属主后降权为 ferry(10001) 运行；
# 因此用户无需在宿主机上预先 chown 挂载目录
EXPOSE 443 6443

ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
# 默认读取 /data/config.yaml；监听地址/端口由配置文件的 server.host/server.port 决定
CMD ["-config", "/data/config.yaml"]
