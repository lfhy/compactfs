# f97823c Multi-Writer pprof 诊断边界

> 状态：一次真实 smoke 的 pprof 证据采集成功，12/12 个 profile 均为 HTTP 200 且完整；
> 但这不是性能资格、不是优化前后对比，也不能完成 Data 写路径归因。

## 结论

本次运行绑定 clean commit `f97823cf699471a0483180d7cda15a2ebe17aa06` 和
`/root/compactfs/bin/compactfs`。benchmark `success=true`，33 个 smoke stage、248 个
owned 进程清理后无残留；wrapper manifest `complete=true`、12/12 capture 完整。

可观察到的 Meta CPU 栈集中在 JSON 编解码、Raft 读屏障/entry 锁、Authority
`weightedView`/`Check`、RPC frame I/O 和后台 GC。这些是单次采样权重，重叠的
cumulative 栈不能相加，也不能直接换成延迟或吞吐收益。

Data CPU 只有 6 个样本、合计 0.06 s；CPU 窗口在 `seed-smoke-data` 之前已经结束，
因此只覆盖启动/元数据阶段，不能据此选择 Data 热点。一个样本中可见
`recordInventory -> bbolt Update/Commit/write -> Fsync` 调用链，但 6 个样本只能证明
该栈出现过，不能估计 fsync 频率、成本或瓶颈。

heap/allocs 抓取发生在集群 ready 后约 0.1 s、首个 workload stage 之前，主要反映
启动初始化。mutex/block 都是 0 样本，且运行期采样率没有启用；不能推出“无争用”。

## 证据位置与身份

原始证据：`/srv/compactfs-xfs/disk4/compactfs-pprof-dukwps4r`

| 工件 | 大小 | SHA-256 |
| --- | ---: | --- |
| `manifest.json` | 20,410 B | `f9886ed1f5144026c6989eb30da3af7bb2a183c7e8cff2ddb70b30bc018f40c4` |
| `benchmark-report.json` | 207,817 B | `6955cdc65764d5460b00f3c231bc1539489ddc79b3651bbd03482932ae66877c` |
| `benchmark-summary.json` | 160,311 B | `8aa025b0337bc6dc07d130381294a086a8f658702c939d08cba100ea68982cef` |
| `benchmark-summary.json.artifacts.json` | 437 B | `2298b69c7db8e247d6578227f816d0226b427d81ef4e39c2470bfd3506543d4e` |
| `benchmark.stderr.log` | 3,805 B | `7ab878c438f5e67901293e92664e54ca39f268780a160cfae9223ef497c2a9f3` |
| `benchmark.stdout.log` | 0 B | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |

benchmark 原始 report 的 `success=true`，`environment.git_status_clean=true`，
`git_commit=f97823c...`。产品二进制 SHA-256 为
`3bf8c1dca6885d88b4e09e6bc256daa58a630a420f404ab68ee52e4ef2480b1f`，VCS stamp 为
`f97823c`、`modified=false`，Go `1.26.0`、amd64、`CGO_ENABLED=0`、`-trimpath=true`。
runner harness SHA-256 为 `91653986d304c55eb776c7bee0aa63b4c34ccea7536a0b35dcc148c5254b389f`，
client source/binary SHA-256 分别为
`d6fecc80aef49b38d85e74469462f433ff2c594ee7073ca4123842889790bdd7` 和
`a5114b9821f307bbfeb8913598cc955967002837358b3f72e448b582ff9f7144`。

wrapper 为 `profile-multiwriter.py/1`；`f97823c:scripts/profile-multiwriter.py` 的
SHA-256 为 `5045c03f806b440c5fcf7dcd259c7f428b90ef19961643f01e760838555b4edf`。
profile 工具为 Go 1.26.0 `go tool pprof`，wrapper 记录 Python `3.14.8`。

环境为 `pve30.ihep.ac.cn`，kernel
`6.12.0-211.73.1.el10_2.x86_64`，96 logical CPUs（Intel Xeon Gold 6336Y）、
461,141,080 KiB 内存，benchmark 开始 load average `3.63 2.49 2.77`。
拓扑是同机 loopback 的 1 Gateway、独立 Auth、3 Meta voter、3 个独立 RF3 Data
和独立 writer 子进程；codec 为 `raw`，同步边界为 strict metadata reads、Data route
proxy、RF3 commit 后显式 `File.Sync(true)`。工作根为
`/srv/compactfs-xfs/disk4`，开始时 free bytes
`3,273,442,799,616`。

## 采样目标和样本

目标模式为 `leader`：leader Meta `meta-1` 与第一个 Data `data-1`。Meta listener 为
`38703,56473,44165`，Data listener 为 `51649,55853,36851`。每个目标请求 CPU
`seconds=10`、heap、allocs、goroutine、mutex、block；所有 HTTP 状态均为 200。

| 目标/剖面 | 文件 | bytes | samples | SHA-256 |
| --- | --- | ---: | ---: | --- |
| meta-1 CPU | `profiles/meta-1-cpu.pprof` | 46,810 | 745 | `317130b37f70f2445f84d5d37539e6fea6f64000fe3b42b7fe4ced250dfffedd` |
| data-1 CPU | `profiles/data-1-cpu.pprof` | 2,886 | 6 | `792b1da65049a045bc8ab685dd67d1750143c0484472d423d184feaf10de7074` |
| meta-1 heap | `profiles/meta-1-heap.pprof` | 7,186 | 29 | `967846ada6c421351033dcb5a6fb9aec893f557008ca3271b4607f91e5051aa5` |
| data-1 heap | `profiles/data-1-heap.pprof` | 4,809 | 18 | `fddca7f266cea69e028331237b98c16550e6620cf7f1a09130a15071e2841763` |
| meta-1 allocs | `profiles/meta-1-allocs.pprof` | 7,188 | 29 | `bf256b4944dc521f433829370119b69f23719d21cb1c3ac82c30ab95c6723011` |
| data-1 allocs | `profiles/data-1-allocs.pprof` | 4,661 | 17 | `84cc9f62f4db8909f5a6c6a2ac6b460f2d0b67990f9e9f35ab8bff7715de9632` |
| meta-1 goroutine | `profiles/meta-1-goroutine.pprof` | 5,220 | 31 | `ab2cba3aabd4999675ccee533bdb4a2ad5748db789ea1a5bf187e245e34c8ae7` |
| data-1 goroutine | `profiles/data-1-goroutine.pprof` | 4,205 | 22 | `c2e360b01061d80ddd8c55e4c3bf261da7eed95f54503ca85ac11cdd5cf2d472` |
| meta-1 mutex | `profiles/meta-1-mutex.pprof` | 240 | 0 | `728656d7a327833269fff19b64de663795eaed40a0c6daae9ac6aafce85e9ec5` |
| data-1 mutex | `profiles/data-1-mutex.pprof` | 240 | 0 | `c535d64bc15502d26b4993d6dcb2715530dd53033a8548802a132453e0bf7fb1` |
| meta-1 block | `profiles/meta-1-block.pprof` | 239 | 0 | `184157ed1f7c9c207d8cdcead53e321e084d3c28efa6db01af3573ccd6486b5f` |
| data-1 block | `profiles/data-1-block.pprof` | 241 | 0 | `c50caa6e6c024e59b5237995dc23552329ef8215b34d6f32bbdee35ef07feed3` |

## Benchmark 阶段上下文

CPU 采样窗口为 `2026-11-22T23:20:11.318Z` 到 `23:20:21.319Z`。它与
`correctness-disjoint-ranges`、`seed-smoke-meta`、lookup c1/c2、stat c1/c2、
open c1/c2 和 `smoke-list-c1` 重叠；`smoke-list-c2` 在窗口结束后才开始。

第一个 Data 数据 stage `seed-smoke-data` 从 `23:20:21.572Z` 开始，晚于 CPU 结束
`0.253 s`；后续 read/random-write/write/append 等数据阶段都不在窗口内。
这直接解释了 Data CPU 只有 6 个样本，也意味着不能用这次 CPU profile 选择 Data
热点或比较 Meta/Data 相对成本。

heap/allocs 抓取窗口为 `23:20:11.313Z` 到 `23:20:11.454Z`，发生在首个 smoke
stage 执行前；goroutine/mutex/block 也在同一 readiness 快照附近。

## Meta CPU

10 s CPU profile 共 745 样本，pprof 报告 sampled CPU `9.25 s`。主要 cumulative
观察如下；百分比是 pprof 采样权重，不是延迟占比，stack 之间会重叠：

| Stack | cumulative | 说明 |
| --- | ---: | --- |
| `encoding/json.Unmarshal` | 1.54 s / 16.65% | `readFrame` 0.52 s、`entryOptionalLocked.func1` 0.56 s、`files.decodeRequest` 0.23 s |
| `encoding/json.Marshal` | 0.78 s / 8.43% | `writeFrame` 0.19 s、weighted checksum 0.11 s |
| Raft `ReadBarrier` | 0.83 s / 8.97% | `readQuorumRound` 0.53 s、`termAtLocked` 0.29 s；`weightedView` 下 0.77 s |
| Raft `entryLocked` | 0.77 s / 8.32% | 全部经 `entryOptionalLocked` |
| Authority `weightedView` | 0.90 s / 9.73% | 其中 `Check` 0.77 s、`ReadBarrier` 0.77 s |
| Authority `Check` | 0.77 s / 8.32% | `files.(*Server).handle` 子调用 |
| `readFrame` | 1.17 s / 12.65% | client readLoop 0.79 s、server connection 0.38 s；含 JSON/websocket frame I/O |
| `writeFrame` | 0.85 s / 9.19% | `runWriter` 子调用；含 websocket write 0.65 s、JSON 0.19 s |
| `RPCServer.serveConnection.func4` | 1.76 s / 19.03% | 服务的顶层 RPC 接收栈 |
| `files.(*Server).handle` | 1.56 s / 16.86% | Meta file-service 请求处理 |
| `runWriter` | 1.33 s / 14.38% | RPC reply/frame writer |
| background GC `gcBgMarkWorker` | 1.41 s / 15.24% | `gcDrain` 1.36 s；不是可相加的用户态成本 |
| `runtime.mallocgc` | 0.96 s / 10.38% | 与 JSON/frame 分配相邻 |
| syscall flat | 0.84 s / 9.08% | `Syscall6`；单次 profile 不足以拆分 I/O/调度 |

这些栈给出了下一轮诊断的候选边界：JSON 编解码、读屏障/entry 锁、Authority 检查、
RPC frame 和 GC。它们还不是优化结论，也没有证明任何单一根因。

## Heap/allocs

`alloc_space` 来自 allocs profile，`inuse_space` 来自 heap profile：

| 目标/指标 | samples | total | 主要 flat 栈 |
| --- | ---: | ---: | --- |
| Meta alloc_space | 29 | 10,005,118 B | runtime.mallocgc 3,697,848 B；sync.Pool 1,586,494 B；io.ReadAll 1,049,088 B |
| Meta inuse_space | 29 | 8,431,978 B | runtime.mallocgc 3,697,848 B；sync.Pool 1,062,202 B |
| Data alloc_space | 17 | 12,678,277 B | runtime.mallocgc 6,338,263 B；sync.Pool 1,062,202 B |
| Data inuse_space | 18 | 12,137,435 B | runtime.mallocgc 6,338,263 B；sync.Pool 1,062,202 B |

两组累计栈都以 `runtime.main`/`runtime.doInit`/`runtime.procresize` 和启动包初始化为主。
由于快照发生在 ready 后约 0.1 s、workload 之前，这些数值不能被解释为负载稳态、泄漏或
Data 写路径分配。heap 请求没有 `gc=1`，没有强制 GC。

## Data 观测

Data CPU 的 6 个样本合计 0.06 s。可见 `data.(*Server).put` / `ServeHTTP` 路径、
`backend.(*Local).PutImmutable` 和 `recordInventory`；其中一个样本的累计栈为
`recordInventory -> bbolt DB.Update -> Tx.Commit -> Tx.write -> os.File.Sync ->
internal/poll.Fsync`，约 0.01 s。这个样本提供了 bbolt fsync 可见性，但不足以估计
fsync 次数、单次延迟或是否是 Data 主瓶颈。本报告不把任何 Data 栈作为热点归因。

## 边界与非声明

- pprof 采样会扰动运行；本结果不是性能资格，不提供优化前后结论。
- 只覆盖启动 leader `meta-1` 和 `data-1`；不推断后续选主或其他进程。
- CPU 窗口不含 Data 数据阶段；Data 6 样本不能做热点排序。
- heap 是 readiness 附近快照，不是负载稳态；mutex/block 为 0 样本且采样率未启用。
- 本次是共享主机 loopback smoke，raw codec；不覆盖 RAID/EC、崩溃、跨机或持续吞吐。
- bbolt fsync 栈只说明出现过一次采样栈，不是瓶颈或频率结论。

这不是 Data 路径诊断的整体完成声明。下一次诊断需要在 Data 数据阶段内开始采样，并
明确决定是否设置 mutex/block runtime sampling rate；Meta 的上述栈只作为后续候选入口。

## 精简工件

- [pprof text summaries](multiwriter-pprof-diagnostic-f97823c-pprof-summary.txt)
- [compact JSON](multiwriter-pprof-diagnostic-f97823c-summary.json)
