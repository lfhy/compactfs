# 固定 RAID0 的单机远程 namespace 导出

`server meta --local-export` 是一个显式的单机部署模式：服务进程直接打开当前
`storage` profile，独占 metadata、cache 和 backend，并把同一个 `core.FileSystem`
通过 `fs/cluster/files` 导出。它不启动 Meta consensus、placement store、RF3 Data
注册或 Data 副本修复；分布式 Multi-Writer 的默认服务路径没有改变。

## 共享视图

固定阵列只能由一个 CompactFS core owner 打开。存储服务器本机的 `/cpfs` 和
`gpu-t1.ihep.ac.cn:/cpfs` 都必须是 Files client，指向同一个 `local-export`
监听地址，并使用同一套 metadata/backend。不能让本地 core mount 与远程服务同时
持有同一 metadata 锁，也不能让 GPU 继续连接旧 RF3 Gateway/Meta。

推荐切换顺序：

1. 检查 `/cpfs` 使用者，停止并卸载存储机上的旧本地 core mount；不停止用户服务，
   不删除任何 `/data1` 内容。
2. 用原 RAID0 `storage` profile 和同一 Meta 静态身份启动
   `server meta --local-export --external-auth=false`。配置中的 consensus/weighted
   字段只作为身份文件兼容信息读取，不会启动共识或副本。
3. 存储机重新以 remote client 挂载 `/cpfs`，GPU client 也指向该服务；两端看到同一
   namespace、inode 和 chunk 数据。
4. 通过 `df -Th /cpfs` 检查 Files `volume` 的 `StatFS` 容量采样；服务端报告的是
   RAID0 成员容量合计（logical 模式仍按逻辑用量计算），旧 Files peer 没有该字段时
   会显式保持 unknown，而不是伪造零容量。

## 写入与性能边界

本模式沿用 local core 的 bounded raw writeback：本地 `fsync` 只确认本地可恢复
raw 数据，后台 worker 再编码并提交固定 backend；`sync-mode=backend` 或显式
`compactfs sync` 才等待后台提交。`--raw-first` 不适用于本模式，因为它依赖
分布式 placement 的异步 compactor；这里不把异步后台排空误报为远程写入确认。

本提交只闭合 namespace/容量/服务拥有关系，尚未声称 GPU 跨物理机吞吐达到
100 MB/s。正式性能测试仍须使用 `/srv/compactfs-xfs/disk2`、`disk4` 的隔离数据，
并单独记录 client write 返回、本地 fsync 和后台排空时间。

## 兼容写路径并行化

`ServerConfig.ConcurrentWrites` 仅由 `--local-export` 显式打开。它让同一 inode 的
兼容 HTTP `file.write` body 共享 `sharedFile` 的读锁，允许多个请求同时进入本地
`core.File.WriteAt`；core 自己的 handle/staging 锁仍负责重叠写、关闭、flush 和
持久 raw cache 的生命周期。每个 plan 的认证、完整 hash、ACK、mutation pin 和
quiesce 排空没有改变；placement Store/direct lease 服务拒绝该选项，默认值保持关闭。

这是本地 owner 的调度优化，不是分布式一致性证明，也不把异步 compaction 当作写入
确认。部署后的新吞吐必须用 GPU 到 storage 的真实路径单独记录，不能由本测试推导。

## HTTP body 内存复用

local-export 的兼容 `file.write` 请求在完整读取并校验长度、hash 后才进入 core。
当 `ConcurrentWrites` 打开时，服务端从有界 `writeBodyPool` 借用不超过 `MaxIO` 的
buffer，`DataFile.WriteAt` 返回后归还；池只限制本进程内存分配，不是跨进程锁或一致性
凭据。池关闭/未启用时仍使用原有分配路径，直接 placement 服务不启用它。该改动只针对
高并发远程写的 GC/分配压力，尚未形成 GPU 正式吞吐资格；当前真实路径的上一条诊断仍为
写入约 93.83 MB/s、读取约 113.50 MB/s，写入目标保持 OPEN。

## 前台 raw 与后台 compact 调度

local core 的 staged queue 现在在 raw 持久化 job 仍在飞行、且 writeback cache 没有
容量等待者时，以 2ms 有界让路给前台 raw worker；一旦 cache 报告 waiter，compact
立即恢复以释放 pin，避免优先级反转或容量死锁。该判断只读本地 atomic/缓存状态，
不参与 namespace、placement、CAS、Sync、fsync 或确认结果。它是 GPU 远程写的存储
争抢优化，仍需部署后的同规格真实路径测量；不会把异步排空当作写入确认。

## 部署后单次诊断

在 `fa5899ca` 纯 Go ELF 部署到 storage owner 和 `gpu-t1` client 后，沿用同一
临时文件、`fio` 256 MiB / `bs=1M` / `iodepth=32` / `direct=1` 顺序写读流程，
只跑一轮并在读回后比较 SHA-256。写入 `94,353,411 B/s`（`2.845 s`，十进制
`94.353 MB/s`），读取 `114,276,481 B/s`（`2.349 s`，`114.276 MB/s`）；写前后
SHA 相同，临时文件清理成功，GPU `df -Th /cpfs` 显示 `14T` 的 `fuse.compactfs`。
这是真实 storage↔GPU 路径的单次诊断，不是正式性能资格；写入仍低于 100 MB/s，
后续应继续针对持久化路径定位，不能重复无关的固定副本或全仓矩阵。
## Raw quiet window

fs/core 现在记录 raw admission/completion，并在最近一次 raw 活跃后保持最多 100ms
的有界 quiet window；raw job 飞行中每轮最多让出 2ms。writeback cache 报告 waiter
时立即绕过 quiet window 以释放 pin，避免容量死锁。该判断只参与本地调度，不参与
namespace、placement、CAS、Sync、fsync 或确认结果；它是 GPU 远程写的争抢优化，
不把异步排空当作写入确认。

## `98c9b2b8` 部署后单次诊断

`98c9b2b8` 纯 Go ELF 部署到 storage owner 和 `gpu-t1` client 后，按同一
256 MiB / `bs=1M` / `iodepth=32` / `direct=1` 顺序 FIO 流程完成一轮：写入
`92,182,505 B/s`（`2.912 s`，十进制 `92.183 MB/s`），读取
`116,914,397 B/s`（`2.296 s`，`116.914 MB/s`）。SHA-256 前后相同，临时文件
清理成功，GPU `df -Th /cpfs` 仍显示 `14T` 的 `fuse.compactfs`。第一次尝试因
执行器 30 秒会话边界未取得结果，不计入指标；本轮是唯一有效的同规格诊断，不是
正式性能资格。写入未达到 100 MB/s，静默窗口不构成改进证据；下一步应定位剩余
的控制/持久化等待，不再重复该 FIO 或无关矩阵。

## `1b367fa3` 部署后单次诊断

`1b367fa3` 在同一 storage owner 与 `gpu-t1` `/cpfs` 路径部署后，先验证两端
`findmnt -M /cpfs` 为 `fuse.compactfs` 且 `df -Th` 为 `14T`，再按完全相同的
256 MiB / `bs=1M` / `iodepth=32` / `direct=1` 顺序 FIO 流程完成唯一有效一轮：
写入 `93,336,389 B/s`（`2.876 s`，十进制 `93.336 MB/s`），读取
`117,016,327 B/s`（`2.294 s`，`117.016 MB/s`）。SHA-256 前后为
`3160c1adf39747c1ee3fe8bddd7d160fc81dd9dc69960a4f4845c8a5e27b6bbc`，临时文件和
JSON 已清理，清理检查通过。写入仍低于 100 MB/s；请求级 STS secret 复用没有形成
可宣称的端到端改进，后续应停止这条微优化，转向已测量的控制/持久化等待定位。
这仍只是 storage↔GPU 真实路径诊断，不是跨物理机、掉电或正式性能资格；不再重复
该 FIO 或无关固定副本矩阵。

## `b70faaaa` 部署后单次诊断

`b70faaaa` 将 raw 临时文件的 Linux 同步切换为 `fdatasync`，并保留 rename 后的
分片目录 fsync；部署到同一 storage owner 与 `gpu-t1` `/cpfs` 后，唯一有效的同规格
256 MiB / `bs=1M` / `iodepth=32` / `direct=1` 顺序 FIO 一轮测得写入
`90,779,660 B/s`（`2.957 s`，十进制 `90.780 MB/s`），读取
`116,660,345 B/s`（`2.301 s`，`116.660 MB/s`）。SHA-256 前后为
`acc6a408b64cf39b230694b2a18965e1ac219a44f311f7ad3f141bad1a357cd2`，临时文件和
JSON 已清理，清理检查通过，`df -Th /cpfs` 仍为 `14T fuse.compactfs`。本轮没有
形成端到端改善证据；`fdatasync` 仅作为保持确认边界的局部 raw-cache 优化保留，
写入目标仍 OPEN，后续转向 HTTP/control 固定往返定位，不重复该 FIO。

## `ae4e9a25` 部署后单次诊断

`ae4e9a25` 在同一 storage owner 与 `gpu-t1` `/cpfs` 路径部署后，按完全相同的
256 MiB / `bs=1M` / `iodepth=32` / `direct=1` 顺序 FIO 流程只完成一轮。写入
`116,965,340 B/s`（`2.295 s`，十进制 `116.965 MB/s`），读取
`112,882,866 B/s`（`2.378 s`，十进制 `112.883 MB/s`）。SHA-256 前后均为
`b7a18929ac35c2bdbc9f25aab100289e0752ade2922a1c9dcabbca656491338b`，临时文件
和 JSON 清理成功，GPU `df -Th /cpfs` 显示 `14T fuse.compactfs`。这是 O_DIRECT
raw-cache 候选部署后的单次真实路径诊断；本轮写入超过 100 MB/s 目标，但只有一个
样本，不能据此宣称稳定、正式性能、跨物理机或掉电资格，也不再重复这轮 FIO。
后续停止 raw-cache 微调，若继续优化应先有新的受影响路径证据，再只改一个可验证
的 HTTP/control 或本地等待点。

## Local-export 多 chunk 控制往返（2026-12-15）

`server meta --local-export` 以前把 Files `MaxIO` 降到固定 chunk（部署配置为
64 KiB），所以兼容 HTTP 的 1 MiB 写入会被客户端拆成多次 `write.plan` 和 body/ACK。
本步保持 Files 的有界协议上限（4 MiB），让本地 core 的既有 `DataFile.WriteAt`
自行拆分跨 chunk body；完整请求仍只做一次长度/hash 校验和一次 ACK，raw writeback、
fsync、关闭/quiesce 与错误语义未变。placement/direct 服务仍保持 chunk 对齐限制。

受影响的 `TestLocalExportSharesOneNamespaceAndCapacity` 用跨 chunk body 和 HTTP 计数
确认只产生一个 file transfer，读回字节完全一致；这是控制往返机制测试，不是 GPU
吞吐或正式性能资格。按范围只运行该测试、必要 race、受影响包 vet 和纯 Go build，
不重复 FIO、固定副本矩阵或长测。

## Remote FUSE MaxWrite 协商（2026-12-15）

local-export 的 Files `MaxIO` 已保持 4 MiB，但 FUSE 适配器以前默认 1 MiB；其他远端
服务若握手到更小窗口，也会先收到超过服务端上限的内核 body，再由客户端拆成多次
`write.plan`/HTTP body/ACK。本步新增 `files.Client.RemoteMaxIO` 只读地暴露不可变握手
上限，FUSE 在 `MaxWrite=0` 时跟随该值，显式 `--max-write` 仍优先，未知 wrapper
仍回到 1 MiB，内核会再按自身 `max_pages` 裁剪。重连时 MaxIO 漂移 fail-closed 为
`ESTALE`，避免旧挂载带着失效窗口继续发送。

这是客户端请求调度提示，不改变 core、hash/ACK、Lease/Fencing、CAS、Sync 或确认即
持久边界；不修改 wire/卷格式，也不构成 GPU 吞吐或正式性能资格。只运行了该协商、
CLI 默认和重连漂移的定向 normal/race 测试，没有重复 FIO、固定副本矩阵或长测。

## `cd50b273` 部署与单次 GPU 诊断（2026-12-15）

纯 Go ELF `cd50b273`（SHA-256
`88882ad06d72afbaebd964734a6c9b658771f4cb715eb8d46800276783405547`）已替换本机
local-export owner、本机 `/cpfs` client 和 `gpu-t1.ihep.ac.cn` 的 `/usr/local/bin/compactfs`
client。GPU 旧 ELF 先保留为 `/usr/local/bin/compactfs.pre-cd50b273`；独立的
`/mnt/cpfs-fio` 客户端及其服务没有重启。重启后 storage owner 仍监听 `:7480`，两端
`findmnt` 都是 `fuse.compactfs`，`df -Th /cpfs` 都报告 `14T`。

部署后只做一轮同规格临时文件诊断（256 MiB、顺序读写、`bs=1M`、`iodepth=32`、
`direct=1`、`libaio`）。GPU 端 FIO 写入 `95.122 MB/s`（`2.822 s`），读取
`111.662 MB/s`（`2.404 s`）；写读均 `error=0`、各完成 256 MiB。读回前后
SHA-256 均为
`06e9fbdc53430d88f52ff5d81560d2b228ed1811e2cc613e59d6308689ed260d`，临时路径已
删除，最终 GPU `df -Th /cpfs` 恢复为 `14T`/`0` 使用。该样本写入仍低于 100 MB/s，
只能证明当前 ELF 已部署并给出真实 storage↔GPU 路径诊断；不构成稳定、跨物理机、
掉电或正式性能资格，后续没有理由重复本轮或无关矩阵。
