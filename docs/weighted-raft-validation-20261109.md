# 加权 Raft 读屏障对照

本页保留当时源码快照的包名、版本和测量记录；下方当前复现命令与源码导航已按现有目录调整。

这次测量针对元数据一致性核心的读屏障，不是文件或 Data 吞吐。三节点使用同机真实 HTTP、持久 bbolt WAL，权重均为 1；连接复用、并发 1，每轮 512 次读取，重复 3 轮。Go 1.26.0、GOMAXPROCS 96，Xeon Gold 6336Y；WAL 位于本次拥有的 `/data1` 隔离目录，底层 XFS/NVMe。选举预热后测试，未清页缓存，没有 chunk 或 codec 负载。

| 每次 Call 的额外延时 | 原 noop 方案中位数 | 新 quorum 方案中位数 | 比值 |
| --- | ---: | ---: | ---: |
| 0 ms | 0.566 ms/read | 0.131 ms/read | 4.32 倍 |
| 注入 3 ms | 4.975 ms/read | 3.295 ms/read | 1.51 倍 |

原方案每次读取新增 1 条 noop，约 89.80 字节逻辑 WAL 记录；新方案稳态读取新增 0 条、0 字节。原测试文件分配增长约 448 字节/read，新方案为 0；这个值是文件分配增长，不能当成实际写盘或 fsync 字节数。

原方案必须为每次读取持久追加并提交 noop。新方案保留每个 term 的已提交日志前提，为每次读取生成新 ReadID，用空 AppendEntries 获得严格加权多数的相同 term/prefix 确认，并等待调用时捕获的全部本地尾部 commit 与 native Apply。写入仍等待多数持久化和本机 Apply。当前 term 未有 commit 时仍使用本次新 noop 建立前缀，未降低确认边界。

测试覆盖旧轮次 ACK、延迟回复跨 term、隔离旧主、先前超时但尚未提交的尾部、已提交但 native Apply 阻塞、取消和关闭。正常 native Apply 的短暂水位差保持运行时激活，其他读写仍等屏障，避免把普通提交误当成失主。

这里的“3 ms”是对每次 peer Call 注入固定等待，未另测实际 RTT。每轮 512 次串行控制操作仍是组件短测，不提供 p99，也不证明跨机链路、磁盘极限或 FUSE/Afero/blk 吞吐。HTTP 基准没有计入产品 WebSocket/HMAC；产品路径需要另做端到端回归。

原始样本、测试二进制 SHA-256、核心源码 SHA-256 与环境见 [JSON](weighted-raft-validation-20261109.json)。两份冻结测试二进制和原始输出保留在 `/data1/compactfs-weighted-read-20261109-xwiyiB`；构建产物不提交。

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run '^$' \
  -bench BenchmarkWeightedRaftLinearRead -benchtime 512x -count 3 -benchmem
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority -run Weighted -count=3
```
