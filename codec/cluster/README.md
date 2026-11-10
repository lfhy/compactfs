# 远程压缩

`github.com/lfhy/compactfs/codec/cluster` 把已注册的 CPU、FPGA 或现有
`codec/worker` 算法暴露为有界 HTTP 计算服务，并提供 `codec.Codec` 调度适配器。
算法包不依赖文件系统；发现、STS 和 HMAC 通过回调接入。

`NewServer(ServerConfig)` 接收按 wire 名称注册的 `Codecs`，例如
`map[string]codec.Codec{"gzip": workerClient.Codec("fpga-gzip")}`。
在同一个 HTTP listener 挂载 `EncodePath`，并通过 `Stats()` 把当前
`Active`、`QueueDepth`、`MaxConcurrent` 放进心跳。POST body 是原文，
`JobHeader` 固定目标节点、incarnation、request ID、operation、算法、原文长度及
XXH3-128。返回 `ResultHeader` 和编码后的 body；没有收益时返回原文 `raw`。

`New(Config)` 的 `Local` 必须是相同 wire 算法的 CPU codec；`Nodes` 返回租约有效的
`Member` 快照。适配器在选定一个节点后只提交一次请求，远端失败或超时时回退 CPU。
调用方取消则直接返回取消错误。响应在完整 encoded 校验及本地解码后的原文长度、
XXH3 校验全部通过后才写 `dst`，失败输出不会混入 CPU 重试。

调度成本包含当前队列、执行并发、编码速率、原文和预计编码结果的双向传输量以及 RTT。
未知信息默认估计 CPU 64 MiB/s、远端 CPU 的四倍、网络 256 MiB/s、RTT 1 ms、
编码比率 0.5；这些是调度估计而非实测带宽，可通过 Config 和各 Member 覆盖。
小于默认 64 KiB 的 chunk 优先本地。`ForceRemote` 可用于明确验证计算链路；
不绕过能力、大小、签名或完整性校验。并发默认 4，额外排队默认 0，均有上限。

请求和响应的授权回调为必填项。组装方须为 `compute:encode` 发放精确 STS，scope
绑定 `Job.RequestID`、`RawSize`、`RawHash`，同时用 HMAC 认证**整个 Job**，
避免算法或 incarnation 被替换；响应 proof 认证整个 Result 及 request ID。
XXH3 仅用于 bulk 完整性，不能替代认证。可使用 HTTP 明文可信存储网络，或由入口代理终止 TLS。

压缩结果交回既有 `chunk.Store`，由它选择最终表示、持久化并发布引用；本包不写 Data
副本或元数据。读取仍按存量 `Ref.Codec` 选择解码器，不依据当前调度节点猜测格式。

验证真实服务进程可从仓库根目录执行：

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
CPFS_COMPUTE_BINARY="$PWD/bin/compactfs" CPFS_COMPUTE_WORK_ROOT=/data1 \
  CGO_ENABLED=0 GOWORK=off go test ./cmd/... \
  -run '^TestComputeRealProcessesDiscoveryProxyAndFallback$' -count=3 -v
```

该回归在新目录启动 1 Meta、3 Data、CPU 压缩节点和 Gateway，通过共享的
`core.Access` 客户端验证发现、实际远程编码、RF3 同步和完整读回。代理客户端只允许
连接 Gateway，观测请求确认 `/nodes/<id>/v1/compute/encode` 经过 Gateway 和 Meta。
停止压缩进程后验证真实请求失败及同格式 CPU 回退；迁移认证 epoch 后验证旧 STS
拒绝、新 STS 成功以及用原配置重启后门禁保持。日志和 JSON 留在打印的工作目录。
这是回环网络的功能验证；不代表跨机网络、FUSE 吞吐或真实 FPGA 性能。
