# Go 1.26 Green Tea GC 对照（2026-11-16）

当前构建机使用 `go1.26.0`。该版本默认启用 Green Tea GC；用
`GOEXPERIMENT=nogreenteagc` 构建了同一 `7a5625d` 源码的对照 ELF，未修改
compactfs 代码、FUSE 协议或同步边界。

[Go 1.26 官方说明](https://go.dev/doc/go1.26#runtime)中的 10%～40% 指
GC 自身开销的下降，不是整个应用吞吐的提升。例如 GC 原占总 CPU 的 10%，
即使这部分减少 40%，总 CPU 成本也只减少约 4%；这只是固定其他成本的示例，
不能代替端到端测量。`go.mod` 中的 `go 1.25.0` 是最低语言/工具链要求，
不意味着用 Go 1.26 构建的 ELF 仍运行旧 GC。

## FUSE 对照

测试在 `/data1` 使用 raw 数据、local worker、4 MiB chunk、关闭 metadata
backup；每个样本都是新挂载，创建 20,000 个空文件后执行 `compactfs sync`
并正常卸载。12 个挂载按 Green Tea/非 Green Tea 交错，各 6 个样本；错误、
同步和清理均为零。原始报告为 `/data1/compactfs-gc-ab.json`，SHA-256
`e1ac3c3b1d021898b6a82ed22fa26a5bb7a160809c30277fc4adb54a68c4b082`。

| 并发 | Green Tea 吞吐中位 | 关闭 Green Tea | 变化 | Green Tea p95 变化 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 14,754.27 ops/s | 14,491.87 ops/s | +1.81% | −2.11% |
| 16 | 18,059.97 ops/s | 17,491.68 ops/s | +3.25% | −1.37% |

这说明 GC 优化在创建分配较密集的 workload 上有小幅收益，但主要时间仍在
FUSE `read`/`writev`、内核往返和请求调度；不能把 Green Tea 的收益换算成 XFS
等价，也不能解释目录遍历仍存在的数量级差距。

## GOGC 取值

同一 Green Tea ELF 另做了 `GOGC=100` 和 `GOGC=200` 的各 6 轮 fresh CREATE
对照。`GOGC=200` 相对 `GOGC=100` 的吞吐中位为 P1 **+2.38%**、P16
**+3.41%**，p95 分别 **−1.58%**、**−3.32%**；原始报告分别为
`/data1/compactfs-gogc100.json`（SHA-256
`50bffe040a420dfa3d29ac55b28f4b2451631405caeea0799a15af915bbc4df6`）和
`/data1/compactfs-gogc200.json`（SHA-256
`983d21badf86e14618dc68e717ba9cd120af1d325a20f1d2a5f6de88b721f0b3`）。

`GOGC=200` 会增加堆保留量；本轮没有采集完整 RSS/长时间稳定性矩阵，因此
只作为部署实验参数，不写入启动默认值。需要尝试时可在服务进程环境中显式
设置 `GOGC=200`，并同时观察 RSS、长目录遍历和后台排空时间。

## 结论

Go 1.26 已经提供 Green Tea GC，无需在仓库中增加实验开关。当前主线保留
默认运行时；后续真正要缩小 XFS 差距，仍应优先处理 FUSE 请求/回复和
READDIRPLUS bridge 热路径，而不是更换元数据引擎或放宽一致性。
