# 真实 kernel FUSE 挂载写路径基线（2026-12-09）

本轮回答的问题：在真实挂载形态下，普通 POSIX 应用经一个产品 mount 守护进程写
4 KiB 新文件有多快、延迟如何随应用进程数变化。它**不是** whole-file coalescing
的 A/B：当前 FUSE 的 `Create -> Write -> Sync -> Close` 走 `fs/core` 分块
`WriteAt`，不经过 SDK `CreateDataWriteClose`，所以 `--profile fuse` 显式拒绝
coalescing 窗口参数，任何 off/on 差异都不成立。

## 结论

- c=1 为 64.73 files/s（p50 15.36 ms/文件）；c=2 到 107.73；c=4 到 113.35；
  c=8 为 113.13。吞吐在 c=4 附近饱和，c=8 没有继续提升。
- 单文件 p50 从 c=1 的 15.4 ms 升到 c=4 的 35.2 ms、c=8 的 70.4 ms，
  p99 从 18.0 ms 升到 39.6/76.3 ms：增加的应用进程主要排队在单 mount
  守护进程的 Client 一侧，而不是提高总吞吐。
- 四个 cell 共 4,000 个文件全部显式 `fsync` 后 `close`，测窗结束后逐文件
  全量读回，`verified=1000`、`failures=0`。
- 与 SDK scalar 聚合 A/B 的 8 线程 218 files/s 不可直接比较：那是同一个
  `CreateDataWriteClose` 批量协议，本结果是 4,000 次独立的 create/write/
  fsync/close，每文件一次 fsync 与 mount 往返。

## 为什么不能用它评价 coalescing

`export/fuse` 和 `fs/core` 的写路径是分块 `WriteAt`；服务端 K≤8 批量与
per-Client coalescer 只挂在 `files.Client.CreateDataWriteClose`。
要让 FUSE 新文件也受益，需要新的 deferred-create + first-window 协议，
不能靠打开现有窗口实现。本轮随后把这个事实写进 harness：fuse profile 拒绝
窗口非零参数，plan 中 `whole_file_coalescing` 明确标为
`not applicable to separated FUSE Create->Write->Sync->Close`。

## 环境与证据

- 源码：clean `34fbc45076d5fe3c6613f8d16c629787e5702816`，runner 自行
  `go build -trimpath` 产品二进制（sha256 `387fe9ef61005b58bed292cde798c0006da15afd86c7b57f7c0178d2f35d323e`），
  harness sha256 `2639343446c7a9e3edb822151c6ba8fd8519165c50a39edffa610f3cbdde8faa`，
  FUSE writer sha256 `bc0096d9951f4af0550a6b972e51720dd5a68036685518f514ac9408b4d4043c`；CGO 关闭、`GOWORK=off`。
- 拓扑：单宿主，loopback TCP，一个 Gateway + 独立 Auth + 3 个 Meta Raft
  voter + 3 个独立 RF3 Data 进程 + 1 个 kernel FUSE mount 进程；c 个
  独立 POSIX 应用进程。
- 平台：`pve30.ihep.ac.cn`，96 逻辑 CPU（2×Xeon Gold 6336Y），461 GB 内存，
  kernel 6.12.0-211.73.1.el10_2，Go 1.26.0。
- 数据：仅写 `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-e_xnwxl_`，
  675 MB；未触碰 `/data1`。结束 `cleanup.still_running_owned=[]`，
  mount 已卸载（`os.path.ismount` 为假），宿主既有 5 个 mount 未受影响。
- 原始报告：`report.json` sha256 `790ba655d83a4998f7da9be76ff332b68a24d8e5c48a436b1aef08282bcd36d9`；
  summary sha256 `67b2cf91365566e8494565c7503bcbab8eaa003cefce39a217f8057f79acf0a9`。

## 方法

每个 cell 先启动 c 个独立 `fuse-writer` 进程，写 ready 文件，收到统一 start
后各自创建 1,000/c 个 4 KiB 新文件：

1. `os.OpenFile(O_WRONLY|O_CREATE|O_EXCL, 0644)`；
2. 写入确定性 payload（按全局 index + salt 生成）；
3. `file.Sync()`；
4. `file.Close()`；
5. 全部写完后在测窗之外逐文件 `os.ReadFile` 比较。

`ops_per_second` 使用最慢 worker 的测量窗口去重（`measurement_seconds_max`），
`wall_seconds` 含读回。payload 不使用压缩 codec 配置，mount 使用产品默认值。
每个文件都在 close 前显式 fsync；这不等于 SDK 的 `durable_closed` 证据，
也没有跨机或掉电含义。

## 结果

| c | measured s | files/s | MiB/s | p50 ms | p95 ms | p99 ms | max ms | close EINTR |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 15.449 | 64.73 | 0.253 | 15.36 | 17.23 | 17.99 | 29.82 | 2 |
| 2 | 9.282 | 107.73 | 0.421 | 18.41 | 20.99 | 22.56 | 30.03 | 1 |
| 4 | 8.822 | 113.35 | 0.443 | 35.16 | 37.75 | 39.59 | 43.50 | 3 |
| 8 | 8.840 | 113.13 | 0.442 | 70.39 | 74.51 | 76.33 | 98.46 | 6 |

`p50/p95/p99` 是所有 worker 逐文件 `O_EXCL+Write+Sync+Close` 墙钟时间的
精确 nearest-rank；不是直方图桶上限。

## close EINTR

首轮 harness 在 c=1 的第 169 个文件把 `close: interrupted system call`
当作失败。那是 Go 运行时异步抢占信号落在阻塞的 FUSE flush 上：Linux 在
报告 `EINTR` 前已经摘除描述符，重试反而可能关闭复用的 fd。现在 writer 记录
`close_eintr` 计数、不重试，且每个文件在此前已经显式 `Sync()` 成功、读回
逐字节校验。本轮 12 次 EINTR（2/1/3/6）全部属于这一类，没有存储错误；
任何非 EINTR 的 close 错误仍然失败。

## 未覆盖 / 不能宣称

- 不是 coalescing 的 A/B，也不证明 FUSE coalescing 有收益；FUSE 侧 whole-file
  聚合仍 OPEN。
- 不是正式 1k/10k/100k 矩阵、旧/新对比、跨 Client/跨进程聚合或 32+ writer
  尾延迟资格。
- 单宿主 loopback；不是跨物理机、物理掉电、RAID/EC 布局或 24h 稳态。
- 4 KiB 单文件、每文件显式 fsync；不代表大文件、顺序批量写或不 fsync 场景。

