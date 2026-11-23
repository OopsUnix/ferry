#!/bin/sh
set -e

# 1) 尽量把 /data 及可写挂载修正为 ferry(10001:10001) 属主
#    （只读挂载上 chown 会失败，静默忽略——这类挂载的读取问题由第 3 步的副本机制解决）
chown ferry:ferry /data 2>/dev/null || true
for p in /data/cache /data/cert; do
    if [ -e "$p" ]; then
        chown -R ferry:ferry "$p" 2>/dev/null || true
    fi
done

# 2) 参数整理：丢弃外部传入的 -config / -mirrors，由本脚本统一指向自愈副本
ARGS=""
while [ $# -gt 0 ]; do
    case "$1" in
        -config|--config|-mirrors|--mirrors)
            shift
            [ $# -gt 0 ] && shift
            ;;
        -config=*|--config=*|-mirrors=*|--mirrors=*)
            shift
            ;;
        *)
            ARGS="$ARGS $1"
            shift
            ;;
    esac
done

# 3) 权限自愈：root 读取挂载原件（root 不受 others-read 限制），
#    复制到 /run 并放宽为 644，保证 ferry(10001) 一定可读。
#    这是只读挂载无法 chown 时唯一可靠的手段。
CFG="/data/config.yaml"
if [ -f "$CFG" ]; then
    cp "$CFG" /run/config.yaml
    chmod 644 /run/config.yaml
    # 证书目录同样可能不可读：复制副本并改写配置中的 cert_dir 指向副本
    if [ -d /data/cert ]; then
        cp -r /data/cert /run/cert
        chmod -R a+rX /run/cert
        sed -i -e 's#cert_dir:[[:space:]]*"\?\./cert"\?#cert_dir: /run/cert#' \
               -e 's#cert_dir:[[:space:]]*"/data/cert"#cert_dir: /run/cert#' /run/config.yaml
    fi
    CFG="/run/config.yaml"
fi

MIR="/data/mirrors.json"
if [ -f "$MIR" ]; then
    cp "$MIR" /run/mirrors.json
    chmod 644 /run/mirrors.json
    ARGS="$ARGS -mirrors /run/mirrors.json"
fi

# 4) 降权执行主程序
exec su-exec ferry:ferry /usr/local/bin/ferry $ARGS -config "$CFG"
