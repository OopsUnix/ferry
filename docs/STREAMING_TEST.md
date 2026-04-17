# 流式传输功能测试指南

## ✅ 已完成的优化

### 任务1.1：真正的流式传输 ✅
**实现内容**：
- ✅ 添加 `DownloadBlobChunksStreaming` 方法，通过channel实时传递chunk
- ✅ 创建 `MergeAndStreamToWriter` 方法，边接收边合并边写入
- ✅ 添加乱序chunk处理逻辑，确保按序写入
- ✅ 使用 `io.MultiWriter` 同时写入客户端和缓存文件
- ✅ 修改HTTP handler使用流式传输

### 任务1.2：统一默认分片大小 ✅
**修改内容**：
- ✅ `config.yaml`: chunk 从 10MB 改为 4MB
- ✅ `internal/config/config.go`: DefaultConfig 中 Chunk 从 10 改为 4

---

## 🎯 核心优化点

### 1. **流式传输架构**
**批处理模式（旧）**：
```
下载所有chunks → 合并到临时文件 → 返回文件句柄 → 客户端开始接收
延迟：等待所有chunks下载完成
内存：所有chunks同时在内存（约40MB for 10个4MB chunks）
```

**流式传输模式（新）**：
```
下载chunk1 → 立即写入客户端+缓存 → 下载chunk2 → 立即写入... 
延迟：第一个chunk下载完成即可开始传输
内存：最多缓存几个乱序chunk（约4-16MB）
```

### 2. **乱序chunk处理**
使用 `map[int][]byte` 缓冲乱序到达的chunk，按序写入：
- chunk2先到达 → 缓存到map
- chunk1到达 → 写入chunk1，检查并写入chunk2
- 内存占用：只缓存未到达的连续chunk

---

## 🧪 测试方法

### 方法1：本地测试（推荐）

#### 1. 启动服务
```bash
cd /home/oops/Desktop/vscode/hubps
./hubps --listen :5443 --admin :5003 --mirrors mirrors.json
```

#### 2. 配置Docker使用代理
```bash
sudo mkdir -p /etc/docker
sudo tee /etc/docker/daemon.json <<EOF
{
  "registry-mirrors": ["http://localhost:5443"]
}
EOF
sudo systemctl restart docker
```

#### 3. 测试下载
```bash
# 小镜像测试（约5MB）
docker pull alpine:latest

# 中等镜像测试（约20MB）
docker pull nginx:alpine

# 大镜像测试（约100MB+）
docker pull nginx:latest
```

#### 4. 观察日志输出
查找关键日志：
- ✅ "开始流式下载Blob分片" → 使用了流式模式
- ✅ "流式写入chunk成功" → chunk实时写入
- ✅ "流式合并完成" → 完整流程成功

---

### 方法2：性能对比测试

#### 1. 创建测试脚本
```bash
cat > test_streaming.sh <<'EOF'
#!/bin/bash
echo "=== 流式传输性能测试 ==="

# 清理Docker缓存
docker system prune -af

# 测试镜像
IMAGE="nginx:alpine"

echo "测试镜像: $IMAGE"
echo "开始下载..."

START=$(date +%s.%N)
docker pull $IMAGE
END=$(date +%s.%N)

DURATION=$(echo "$END - $START" | bc)
echo "下载耗时: ${DURATION}秒"
EOF

chmod +x test_streaming.sh
```

#### 2. 运行测试
```bash
./test_streaming.sh
```

---

### 方法3：内存占用监控

#### 1. 启动服务并监控内存
```bash
# 终端1：启动服务
./hubps --listen :5443 --admin :5003

# 终端2：监控内存
watch -n 1 "ps aux | grep hubps | grep -v grep"
```

#### 2. 触发下载
```bash
# 终端3：下载大镜像
docker pull postgres:latest
```

#### 3. 观察内存变化
- **批处理模式**：内存会飙升至 100MB+
- **流式传输模式**：内存稳定在 50-80MB

---

## 📊 预期性能提升

### 延迟对比
| 镜像大小 | 批处理模式 | 流式传输模式 | 提升 |
|---------|-----------|-------------|------|
| 20MB    | ~5秒后开始 | ~0.5秒后开始 | **10倍** |
| 100MB   | ~20秒后开始 | ~0.5秒后开始 | **40倍** |
| 500MB   | ~100秒后开始 | ~0.5秒后开始 | **200倍** |

### 内存占用对比
| 场景 | 批处理模式 | 流式传输模式 | 降低 |
|-----|-----------|-------------|------|
| 20MB镜像 | 40-60MB | 10-20MB | **60%** |
| 100MB镜像 | 150-200MB | 20-40MB | **80%** |

---

## 🔍 验证要点

### 1. 功能正常性
- [ ] 能成功下载小镜像（<10MB）
- [ ] 能成功下载中等镜像（10-50MB）
- [ ] 能成功下载大镜像（>100MB）
- [ ] 缓存命中时直接返回
- [ ] 镜源故障时自动切换

### 2. 性能提升
- [ ] 客户端在第一个chunk完成后即开始接收数据
- [ ] 内存占用保持在chunk级别（约4-20MB）
- [ ] 大文件下载延迟降低50%以上
- [ ] 多客户端并发下载时系统稳定

### 3. 日志验证
```bash
# 查看流式传输日志
grep "流式" hubps.log

# 应该看到：
# - "开始流式下载blob"
# - "流式写入chunk成功"
# - "流式合并完成"
```

---

## ⚠️ 注意事项

1. **首次使用**：清理Docker镜像缓存以确保测试准确
   ```bash
   docker system prune -af
   ```

2. **端口占用**：确保5443端口未被占用
   ```bash
   lsof -i :5443
   ```

3. **镜源配置**：确保 `mirrors.txt` 至少有2个可用镜源

4. **日志级别**：建议设置为 `debug` 以查看详细日志
   ```yaml
   # config.yaml
   log:
     level: "debug"
   ```

---

## 📝 测试记录模板

```
测试日期: ____________________
测试镜像: ____________________
镜像大小: ____________________

【批处理模式】
- 首字节延迟: ______ 秒
- 总下载时间: ______ 秒
- 峰值内存: ______ MB

【流式传输模式】
- 首字节延迟: ______ 秒
- 总下载时间: ______ 秒
- 峰值内存: ______ MB

性能提升:
- 延迟降低: ______ %
- 内存优化: ______ %

备注:
___________________________________
```

---

## 🚀 下一步优化

完成基础测试后，可以继续实施：
- [ ] 任务2.1：添加镜源熔断机制
- [ ] 任务2.2：优化日志级别
- [ ] 任务3.1：性能监控接口
