#!/bin/bash

# 流式传输功能测试脚本
# 用于快速验证流式传输是否正常工作

set -e

echo "========================================="
echo "  docker-relay-service 流式传输功能测试"
echo "========================================="
echo ""

# 颜色定义
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# 测试计数
TOTAL_TESTS=0
PASSED_TESTS=0
FAILED_TESTS=0

# 测试函数
test_case() {
    local test_name=$1
    TOTAL_TESTS=$((TOTAL_TESTS + 1))
    echo -e "${YELLOW}测试 $TOTAL_TESTS: $test_name${NC}"
}

test_pass() {
    PASSED_TESTS=$((PASSED_TESTS + 1))
    echo -e "${GREEN}✅ 通过${NC}"
    echo ""
}

test_fail() {
    local reason=$1
    FAILED_TESTS=$((FAILED_TESTS + 1))
    echo -e "${RED}❌ 失败: $reason${NC}"
    echo ""
}

# 检查docker-relay-service二进制文件
test_case "检查docker-relay-service可执行文件"
if [ -f "./docker-relay-service" ]; then
    echo "  文件存在: ./docker-relay-service"
    FILE_SIZE=$(ls -lh ./docker-relay-service | awk '{print $5}')
    echo "  文件大小: $FILE_SIZE"
    test_pass
else
    test_fail "docker-relay-service可执行文件不存在，请先编译"
    echo "  运行: go build -o docker-relay-service ./cmd/server/main.go"
    exit 1
fi

# 检查配置文件
test_case "检查配置文件chunk大小"
if [ -f "./config.yaml" ]; then
    CHUNK_SIZE=$(grep -A 5 "^download:" config.yaml | grep "chunk:" | awk '{print $2}')
    if [ "$CHUNK_SIZE" = "4" ]; then
        echo "  配置文件chunk大小: ${CHUNK_SIZE}MB ✅"
        test_pass
    else
        test_fail "配置文件chunk大小为${CHUNK_SIZE}MB，期望4MB"
    fi
else
    test_fail "config.yaml不存在"
fi

# 检查代码中是否包含流式传输方法
test_case "验证流式传输代码存在"
STREAMING_METHODS=(
    "DownloadBlobChunksStreaming"
    "MergeAndStreamToWriter"
    "DownloadBlobStreaming"
)

ALL_FOUND=true
for method in "${STREAMING_METHODS[@]}"; do
    if grep -r "$method" internal/ > /dev/null; then
        echo "  ✅ 找到方法: $method"
    else
        echo "  ❌ 未找到方法: $method"
        ALL_FOUND=false
    fi
done

if [ "$ALL_FOUND" = true ]; then
    test_pass
else
    test_fail "部分流式传输方法未找到"
fi

# 检查日志中是否有流式模式标记
test_case "验证流式模式标记存在"
if grep -r "streamingMode" internal/ > /dev/null; then
    STREAMING_LOGS=$(grep -r "streamingMode" internal/ | wc -l)
    echo "  找到 $STREAMING_LOGS 处流式模式日志标记"
    test_pass
else
    test_fail "未找到streamingMode日志标记"
fi

# 检查MultiWriter使用
test_case "验证MultiWriter实现"
if grep -r "io.MultiWriter" internal/registry/stream_merger.go > /dev/null; then
    echo "  ✅ stream_merger.go使用了io.MultiWriter"
    test_pass
else
    test_fail "stream_merger.go未使用io.MultiWriter"
fi

# 检查http.Flusher使用
test_case "验证http.Flusher实现"
if grep -r "http.Flusher" internal/registry/stream_merger.go > /dev/null; then
    echo "  ✅ stream_merger.go使用了http.Flusher"
    test_pass
else
    test_fail "stream_merger.go未使用http.Flusher"
fi

# 检查乱序chunk处理
test_case "验证乱序chunk处理逻辑"
if grep -r "chunkBuffer" internal/registry/stream_merger.go > /dev/null; then
    echo "  ✅ 找到chunkBuffer（乱序chunk缓冲）"
    if grep -r "nextChunkID" internal/registry/stream_merger.go > /dev/null; then
        echo "  ✅ 找到nextChunkID（顺序写入逻辑）"
        test_pass
    else
        test_fail "未找到nextChunkID变量"
    fi
else
    test_fail "未找到chunkBuffer变量"
fi

# 检查handler是否使用流式传输
test_case "验证handler集成流式传输"
if grep -r "DownloadBlobStreaming" internal/server/service/handler.go > /dev/null; then
    echo "  ✅ handler.go调用了DownloadBlobStreaming"
    test_pass
else
    test_fail "handler.go未调用DownloadBlobStreaming"
fi

# 编译测试
test_case "编译测试"
echo "  正在编译..."
if go build -o docker-relay-service_test ./cmd/server/main.go 2>&1; then
    echo "  ✅ 编译成功"
    rm -f docker-relay-service_test
    test_pass
else
    test_fail "编译失败"
fi

# 显示测试结果摘要
echo "========================================="
echo "  测试结果摘要"
echo "========================================="
echo ""
echo "总测试数: $TOTAL_TESTS"
echo -e "${GREEN}通过: $PASSED_TESTS${NC}"
if [ $FAILED_TESTS -gt 0 ]; then
    echo -e "${RED}失败: $FAILED_TESTS${NC}"
else
    echo "失败: $FAILED_TESTS"
fi
echo ""

# 计算成功率
SUCCESS_RATE=$((PASSED_TESTS * 100 / TOTAL_TESTS))
echo "成功率: ${SUCCESS_RATE}%"
echo ""

# 最终结果
if [ $FAILED_TESTS -eq 0 ]; then
    echo -e "${GREEN}========================================="
    echo "  ✅ 所有代码级测试通过！"
    echo "=========================================${NC}"
    echo ""
    echo "下一步："
    echo "1. 启动服务测试："
    echo "   ./docker-relay-service --listen :5443 --admin :5003 --mirrors mirrors.txt"
    echo ""
    echo "2. 配置Docker并测试下载："
    echo "   docker pull alpine:latest"
    echo ""
    echo "3. 观察日志中的关键信息："
    echo "   - '开始流式下载blob'"
    echo "   - 'streamingMode: true'"
    echo "   - '流式合并完成'"
    echo ""
    exit 0
else
    echo -e "${RED}========================================="
    echo "  ❌ 部分测试失败"
    echo "=========================================${NC}"
    echo ""
    echo "请检查失败的测试项并修复问题"
    exit 1
fi
