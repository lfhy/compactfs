# Weighted Raft read peer retirement: 2026-12-03

本步修复 `utils/raft/read.go` 的读轮次唤醒丢失。它不改变共识、线格式、卷格式、Sync 或确认边界，没有新增公开分布式接口。

## 触发与修复

上一轮 ReadBarrier 已取得多数派并取消剩余 RPC，但其 transport owner 可能尚未退出。下一轮跳过仍被占用的 peer；如果该 owner 在本轮其他 RPC 失败返回之前释放 slot 并发出通知，原代码随后捕获的是新的 `changed` channel，错过通知，直到 heartbeat 或取消才继续。

新代码只记录本轮因 `readInflight` 而跳过的 voter。失败后在同一个 `Node.mu` 临界区检查这些 slot 并捕获通知：已经释放则立即开始新轮，尚占用则保留原等待。普通 RPC 失败仍保留原退避。新轮生成新的 ReadID、独立收集本轮 ACK，保留 NodeID/config/term/MatchIndex/VotingReady、严格加权多数和完整 commit/Apply 等待；不会借用旧 ACK 或心跳证明。

`readInflight` 和现有本机 mutex 只管理 RPC 生命周期，不构成分布式一致性证明。Call 仍由原 launch/waitgroup 拥有，Close 取消并等待；新增 skipped slice 只存本轮固定成员 ID，不跨请求缓存。

## 真实回归

隔离候选基于干净 `1a79d1ef7be7fe63d5f3dc075bf066c5de440f31`。1634 个有效 Go/module 输入包含原 1633 个输入及一个新测试；旧/新只替换 `utils/raft/read.go`，新 normal/race 的输入逐 SHA 相等。

- 旧源码编译成功，实际测试 ELF 运行退出 1：`context deadline exceeded`，耗时 1.015025 秒。受控 retry interval 为 5 秒，读上下文为 750 毫秒；这是丢唤醒反例，不是性能基准。
- 新源码定向 normal 退出 0，2.917250 秒；race 退出 0，4.018662 秒。各 8 个叶测试通过，包含新成功例、无 skipped/仍占用两种退避例及五个原 ReadQuorum 回归。
- 新夹具使用真实三节点 HTTP Handle 与独立 bbolt，沿现有调度测试 seam 停止 ticker 掩盖故障；没有伪造 role、term、quorum 或 Apply。每种新模式各 3 组/9 个节点全部 Close/join，9 个端口实际重新 bind 后关闭。原失败及三个实际 ELF 均留存。

源码及完整命令、环境、日志/ELF SHA 在私有 `lost-wake-draft/FREEZE.json`；父证据根为 `/srv/compactfs-xfs/disk2/cpfs-sdk-current-profile-20261203-c31seo5o`。公开 JSON 保存摘要和字节绑定，原始带身份配置不提交。

## 当前 SDK 诊断与限制

修复前的干净 HEAD 产品二进制 SHA256 为 `946642b90fa9d86bed076c392e4cfbbf5be20a80b8b47982990868a40b8dcaf9`，Go VCS 标记为该 HEAD、modified=false。固定 1 个同宿主 loopback 集群：3 weighted Meta、3 Local RF3 Data，另有 Auth/Gateway；c1、raw 4KiB、chunk 1MiB、backend 同步。3 轮分别预热 8、测量 64 个文件，全部 216 个文件完整 SDK 读回。3 轮 timed throughput 为 163.728、174.178、174.270 ops/s；这是有采样的小诊断，不是正式 old/current 对比或提速结论。

所有写均实际走 combined 且返回 durable_closed，0 failures。每轮每 Data 增加 144 个路径，全部路径/正文 SHA 三份一致。8 个服务及 6 个 writer 全部收尾，无 owned 残留。单矩阵源码工程预算为 `216×2000+200000=632000<1000000`，包含启动/后台余量，限固定 term、无重启且首错停止；它不声称任意故障下的万能上界。

停服后只读核账：21 个 DB 共 9137 条留存 KV；三 Meta 各 Authority 940 条、Raft 941 条（940 application + 1 noop），完整应用链与 namespace/placement native marker 一致；各 Data 为 216 payload + 216 descriptor，staging=0。检查前后 DB 集合与 SHA 不变。留存计数和 Tx.ID 仅作观察，不反推历史 Put 次数或 Apply 分组。

三段 Meta CPU profile 总窗口约 6 秒、940ms CPU 样本；窗口含 setup、readback 或 idle。block 采样率未启用，零样本不代表没有阻塞；原 SDK helper 无 pprof endpoint，未注入源码采样。正常轮次没有复现上述 heartbeat 级尾延，因此本步不宣称普通吞吐/p99 改善。

## Main gates

所有命令完成，Go 源码未再变化：

| 命令 | CGO | 秒 | 退出 |
| --- | --- | ---: | ---: |
| `GOWORK=off go test ./utils/raft` | 0 | 30.534128 | 0 |
| `GOWORK=off go test -race ./utils/raft` | 1 | 33.141918 | 0 |
| `GOWORK=off go test ./...` | 0 | 112.522526 | 0 |
| `GOWORK=off go vet ./...` | 0 | 1.702025 | 0 |
| `GOWORK=off go build -trimpath -o bin/compactfs .` | 0 | 4.527800 | 0 |

首次全库运行真实退出1/117.034039秒：runner 误用过长 TMPDIR，5个 Unix socket 包在123–148字节路径上 bind invalid argument；worker supervisor 的 timeout 也由子进程连续 bind 失败引起。原日志 SHA `6cfe9e68a9b599cf2bb182b30ea0149ec13eb7beceee1d67ec1c6459b0aa58dd` 原样保留。只把 TMPDIR 改为 `/srv/compactfs-xfs/disk2/sp.ggqk5zpa` 后全库、vet、build通过，没有删除或修改测试。

首 runner 自动逐命令保护1632个 Go/根模块输入，未包含第三方 go-fuse 的两个 module 文件；补充审计确认它们与此前 focused 基线及 HEAD 一致。恢复 runner 保护全部1634个输入，每条命令前后均不变，最终完整 manifest 与 focused normal/race 逐 SHA 相等。全库未改包可以命中正常 Go cache；未声称所有测试重新执行。

产品 ELF SHA 为 `aa2f1b2ee27dd8a7b21a740b2bf5220e01937dde584c4666160a645cfefb4814`，归档于恢复证据目录，VCS 为 parent1a79+dirty，不能冒称提交后的 clean 标记。命令、日志与 ELF 的摘要见[公开 JSON](raft-read-peer-retirement-20261203.json)。

生产 HashiCorp 全成员初始化证明/释放计划、正式当前 HEAD 旧新性能资格、在线重建期间写入、跨物理机和物理掉电等原未闭合项仍 OPEN。本步不是生产切换完成。
