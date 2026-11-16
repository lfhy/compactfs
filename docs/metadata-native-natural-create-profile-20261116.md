# 当前 native CREATE 的自然 GC 归因（2026-11-16）

在现有 Linux 6.12 机器上，用未改动的当前产品完成 P1/P16 各 524,288 次 create-close。CPU 样本中 GC worker 占约 29%–31%，FUSE 读请求路径约 14%，native 准备约 6%；已发布分配样本的 native 树节点复制明显多于大读缓冲申请。这支持继续定位索引分配和协议往返，尚不能证明某个池或参数调整会提速。整体 XFS 目标仍未达到，本轮没有 A/B、XFS 控制或运行时改动。数据和证据 SHA 见[机器记录](metadata-native-natural-create-profile-20261116.json)。

## 版本、工作负载和采样边界

源码 `92d4a9adc518afb59baaf8772dcb963a485e7727`，1553 项完整源码清单；纯 Go、`GOWORK=off`、`-trimpath -buildvcs=false` ELF 为 `e5bf5d49f460c13fe031164e62aa0b98349396d0001ec4e25e7ccbad23499401`。没有采用[上一轮 New 打点](metadata-fuse-readpool-allocation-diagnostic-20261116.md)的诊断补丁。Xeon Gold 6336Y、Linux `6.12.0-211.73.1.el10_2.x86_64`、Go 1.26.0；新卷在 `/data1` 的 `/dev/nvme3n1` XFS，native、raw/4MiB、本地 worker，关闭 staging/history/writeback/metadata backup，独占元数据缓存 1h，default_permissions、noatime、默认 PLUS、cached write-through。没有 drop_caches 或独占 CPU；继承 affinity 0–95，GOMAXPROCS/GODEBUG/GOGC/GOMEMLIMIT 均未设置。

采前固定 P1→P16，每格一次、524,288 个唯一名字，每次 O_EXCL 创建并关闭；沿用冻结的同一 helper，其名字构造和延迟采样位于 API 时钟内。没有新增样本或修改重放。每格在 ready、API 前、API 后，只读自有 direct-child 的 `runtime.gomaxprocs` 四字节，六次均为 96。读取前后核对 PPid、starttime、ET_EXEC、exe inode/SHA 与可读映射，无 ptrace、暂停、注入或内存写入；这些是观察点的值。

每格请求固定 60 秒的标准 Go CPU profile。既有 `/goroutines` 观察到唯一 `Profile→sleep` 栈后才启动 helper；所绑定 Go 1.26 源码在成功 StartCPUProfile 后进入 sleep，但这不是协议 ACK 或精确激活时间。两格 profile 元数据均包围 helper 外层宽窗，wall/monotonic 时长差为 929/1402ns；该宽窗含子进程启动、排序、JSON 和日志保存，不等于 helper API 时钟。CPU profile 另含诊断快照、stat RPC、后台工作及空闲尾部，累计 CPU 秒可超过墙钟秒。

allocs 在 API 前、API 后、CPU 收尾后各取一次，不使用 `gc=1`，默认采样 period 为 524,288B；相邻 MemoryStats 和请求 wall/monotonic 起止均保留。runtime 的分配 profile 可滞后两个 GC 周期，差分还含诊断和后台分配，不能解释为精确 API 分配。所有 collector 完成之后才执行目录 fsync 和全量校验。

## 结果与解释范围

| 指标 | P1 | P16 |
| --- | ---: | ---: |
| CPU 加权样本数，10ms/样本 | 6,759 | 6,111 |
| CPU 累计样本秒 | 67.59 | 61.11 |
| `gcBgMarkWorker` 累计秒 / CPU 占比 | 19.85 / 29.37% | 19.22 / 31.45% |
| `readRequest` 累计秒 / CPU 占比 | 9.34 / 13.82% | 8.47 / 13.86% |
| `prepareUpdates` 累计秒 / CPU 占比 | 3.95 / 5.84% | 3.80 / 6.22% |
| 混合窗 TotalAlloc B / GC 次数 | 5,113,739,592 / 27 | 4,990,644,432 / 27 |
| 已发布 alloc_space 差分 B | 3,929,979,456 | 4,227,189,694 |
| 已发布 alloc_objects 差分 | 59,004,025 | 63,438,632 |
| 树节点 `nativeMake` + `owner.own` 的 self 分配占比 | 36.16% | 33.03% |
| `readPool.New` 的 self 分配占比 | 1.40% | 1.79% |

CPU 各行是累计调用路径，可能重叠，不能相加解释 API 墙钟；分配两行的分母仅为已发布样本差分，也不是整个进程精确分配构成。没有 off-CPU、锁等待或关键路径采集，不能由 `prepareUpdates` 的 CPU 比例推出前台等待比例。

两格 API 后到 CPU 尾窗均没有新增 GC，四列加权 profile 总量均未变化，差分为零；这不表示 protobuf 字节、时间戳或 record 数相同。尾窗未证明已补齐发布滞后。已发布 alloc_space 差分与混合窗 TotalAlloc 的量级差异也不能全部归给某个分配点，未为补齐数据而追加 GC 或重采。原始 API 耗时保留在报告中，仅为诊断；不与旧 8P profile、50k A/B 或 XFS 绝对速率混算。

本轮不再推进读池或 CREATE owner hint 的变体。[指针池真实回归](metadata-fuse-readpool-screen-20261116.md)和[多回调提前 owner](metadata-native-early-owner-validation-20261113.md)已有负结果；缩小 Node 也已[筛选](metadata-node-identity-validation-20261115.md)。跳过 Flush 会丢掉当前排队和 close 错误边界，异步 Release 不能替代；core File/Handle 仍可被调用方保留，不能直接池化后改变旧对象身份。这里只排除不安全或证据不足的方向，没有据此声明剩余差距不可优化。

## 完整性和证据保留

1,048,576 次创建全部零错误。每格目录 fsync 后检查队列/raw pending 与错误为零，完整核对名字、类型、0644、size=0、Nlink=1、owner；普通卸载后无 reseed 重开同卷，对照每个 inode、mode、size、nlink、uid、gid、rdev、blocks、atime/mtime/ctime 纳秒及目录属性摘要。4 代均普通卸载、进程退出 0，两代 mount 日志分别归档。生产二进制、配置、现有挂载守卫保持一致，自有进程、挂载和 socket 无残留。这不是单独 ServeDone、断电、全仓或完整 xfstests 验证。

工具最终 17 项资格测试及现有 fs/stat 普通测试通过。准备阶段审查修复了 CPU collector 异常回收、加权 sample 值与聚合 record 计数混淆等问题，正式负载没有重跑。V1 计划、绑定和资格日志保留；旧 runner/test 在修复前未保存原始文件快照，事后逆向恢复的字节虽与原冻结 SHA 一致，仍明确标为 reconstructed，不能称为原件。历史说明位于 `preparation-v1/history.json`。

28 条离线 pprof 命令全部成功。原始证据根 `/data1/compactfs-natural-mutation-profile-m9docamw`，`formal/report.json` SHA256 为 `ab2c6051dd7aec198a2f5bd0d721faefc744960cfb5f19325f27c836dd92ef79`；`artifact-receipt.json` 绑定 222 项采样/工具/关闭卷产物，1553 项源码另由清单绑定。主任务逐项重算这些 SHA，并核对原卷属性摘要与生产文件；独立只读审计另存并由机器记录绑定，不改写 sealed receipt 或原始报告。
