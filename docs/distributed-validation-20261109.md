# 分布式开发拓扑回归与性能

本页保留当时源码快照的包名、版本和测量记录；下方当前复现命令与源码导航已按现有目录调整。

本页记录初始单 Meta stream 拓扑的历史范围；当前直连、主备、压缩与协调恢复见[后续 v1 验证](distributed-v1-validation-20261109.md)。

本轮实现了单 Meta + Auth/Registry、RF3 Data、独立 Gateway、共享远程 FUSE/Afero/blk 接口。**没有实现 Meta 主从、客户端文件直连 Data、跨机压缩调度或在线协调备份。** 部署与边界见[运行说明](distributed-runtime.md)，原始数据见[JSON](distributed-validation-20261109.json)。

代码基线为 `f761ef6e81df0251e7d88975bea052b35d62916c` 加本次网络运行时工作树；基线提交本身不包含网络实现。接收缓冲优化前后未分别提交，JSON 保留原始 Go 输出及具体改动说明；Data 优化另用同源码 A/B 重跑并保存源码摘要。Go 1.26.0，最低版本仍以 go.mod 为准；Linux 6.12.0，Xeon Gold 6336Y，96 逻辑 CPU，纯 Go、GOWORK=off，独立 `/data1` 目录。

## 真实进程与持久回归

运行 `python3 scripts/verify-cluster.py --binary bin/compactfs --mib 32`，启动 1 Meta、3 Data、1 Gateway、2 个真正 FUSE 挂载，全部使用同机回环 TCP。raw codec、1 MiB chunk、关闭 staging/编码及解码缓存，fsync 边界为 RF3 + 本地位置索引与 namespace 同步，数据是计时前固定种子生成的 32 MiB 不可压缩内容。

已通过：

- Meta 入口和 Gateway 入口的客户端共享读写、未 fsync 前读可见、并发不同范围写、rename 可见、稀疏文件、truncate。
- SIGKILL 一个 Data 后，从其他副本完整校验读回；缺少一份持久回执时，新的 backend fsync 拒绝确认，没有降级。
- Data 故障同步约 154 ms 返回错误。恢复节点后关闭客户端，再 SIGKILL Meta；同一 namespace/index、全新客户端重开后内容逐字一致。
- 包级真实 HTTP/WebSocket + Local/bbolt 回归另覆盖五 Data 中精确三副本分配、损坏副本回退、StorageIncarnation 隔离、receipt 失败不发索引、取消、只读身份、跨 Afero/blk 共享同一 inode、计划过期和会话关闭撤销上传。

真实测试抓到并修复了跨客户端 rename 后旧句柄把旧名字写回、关闭一个句柄误关共享文件、会话关闭后未完成 PUT 仍可写，以及 RF3 内部取消泄漏为 EINTR 四类问题。最后一项曾让 Python/内核自动重试 fsync；修复保留真实副本故障，只有调用方取消才报告取消。最终成功回归未依赖信号打断 fsync。

实际目录、二进制摘要、计时和原文摘要保存在 JSON。write_return、跨客户端验证读取、backend fsync 分开记录；整个 write→验证读取→backend fsync 共约 391 ms，其中包含完整验证读取，不能当成纯写入吞吐。所有 Data 使用同一物理主机与磁盘，不提供主机级容错证明，也不是跨机带宽测试。

## 同边界优化

第一组对比同一个 Local+bbolt core 的直接调用和实际 HTTP/WebSocket 路径。4 MiB chunk、raw、无 staging、一次一个请求，读取为暖缓存；写每次修改内容避免去重。每组 20 次操作、三轮取中位数，MB/s 为十进制。样本短，吞吐受主机负载和 GC 影响，分配量可更直接说明改动。

| 4 MiB 远程操作 | 优化前 MB/s | 优化后 MB/s | 前/后分配 MB/op |
| --- | ---: | ---: | ---: |
| Write 返回 | 966.92 | 1435.28 | 10.57 / 4.74 |
| 每次 Write + backend sync | 471.53 | 547.28 | 18.61 / 12.78 |
| 暖缓存读取 | 813.36 | 1243.12 | 14.31 / 8.48 |

接收端原先使用 io.ReadAll 扩容，多次复制大 body；现在按已签名的长度一次分配，ReadFull 后检查 EOF，保留完整 XXH3 和长度验证。热读提升约 53%，同步写约 16%；这组不是 RF3 指标，也不能解释为实际磁盘读取速度。

第二组为同源码 `BenchmarkRF3LocalHTTPPut` 的 streaming/import A/B：344064 bytes（336 KiB）唯一 raw 内容、三个 Local Data 并行持久保存、描述持久化、回执后 bbolt index.Sync，每次验证完整读回。三轮中位吞吐 **203.03→233.65 MB/s（约 +15.1%）**，延迟 **1.695→1.473 ms**，分配 **927771→824533 B/op**。临时文件验证后优先使用现有持久 FileImporter，避免第二次完整数据写入；跨盘/不支持仍回退，immutable 冲突仍重验。此微基准使用固定测试回执，不计 STS/HMAC；完整鉴权在上述真实进程回归验证。未隔离宿主其他负载。

复现：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^$' -bench BenchmarkFileTransfer -benchtime=20x -count=3
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/placement -run '^$' -bench '^BenchmarkRF3LocalHTTPPut(Streaming)?$' -benchtime=500ms -count=3 -benchmem
```

完整 RF3 A/B 命令和当时输出在 JSON。当前 Meta 控制处理仍有全局锁，文件流经 Meta，每段文件 I/O 还需要计划往返；这些是继续提高并发和跨机吞吐的明确约束。需要接下来通过版本/写租约把 bulk 直连到 Data，并实现主从 WAL/fencing，再评估实际多机网络；不能靠减少持久确认掩盖瓶颈。

## 构建与检查

全量 `CGO_ENABLED=0 GOWORK=off go test ./...`、`go vet ./...`、纯 Go build 均通过。对 cmd、cluster、clusterdata、clusterfs、clusterstore、core 和三类 export 执行 CGO_ENABLED=1 的 race 回归。最后检查目录指南、地图、本地文档链接和 git diff --check。
