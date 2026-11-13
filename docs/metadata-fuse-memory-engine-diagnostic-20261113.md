# 同一 ELF 的 native / MemoryEngine 真实 FUSE 诊断（2026-11-13）

用现有 MemoryEngine 替换 native 后，六个配对的删除吞吐全部下降：P1 配对中位 **−5.545615%**，P16 为 **−4.099226%**。这组结果不支持通过该替换改善当前负载；主线未加入诊断引擎，也未部署产品。完整结果、全部配对及引用见[机器报告](metadata-fuse-memory-engine-diagnostic-20261113.json)。XFS 性能目标仍未达到。

## 对照条件

两个模式使用同一个外部修改 ELF，基于 `d541b0c96f4a7f7dece1255916df94f6da635f86`，SHA `7c1ff8f12f3f16a3aceca3406f5d1843719ea24ad437c71e8e02ae487bd0ef0d`。仅增加现有 MemoryEngine 的诊断选择及两模式相同的卸载后报告；native 引擎实现、准入和队列未改。沿实际 CLI → core → Namespace → FUSE 路径，官方 go-fuse v2.12.1 不变。诊断选项只存在于自有外部树，不是产品 CLI 能力。

主机为 Xeon Gold 6336Y、96 个逻辑 CPU、Linux `6.12.0-211.73.1.el10_2.x86_64`、Go 1.26.0；纯 Go 构建。daemon/helper 均配置 GOMAXPROCS=8、CPU affinity 0–7，后者不代表预留 CPU；只有 helper 使用 `GODEBUG=asyncpreemptoff=1`。raw codec、4MiB chunk，history/staging/writeback/backup 关闭，本地 cached I/O、独占元数据 TTL 1 小时、default_permissions/noatime/default PLUS 保持原样。

每行新建一个独立自有 `/data1` 卷，保留 100,000 个稳定空文件，再准备 300,000 个新空文件；所有删除位于同一个 job 目录。准备、完整普通属性与 FORCE_SYNC statx 校验、路径生成和 worker 就绪均在 API 时钟外。每个名字只调用一次 unlink，不重放修改；末尾真实目录 fsync、完整 base/消失名字校验另记。三轮交错顺序为 P1 N/M、P16 M/N；P16 N/M、P1 M/N；P1 N/M、P16 M/N。无全机 drop_caches、同轮 XFS 或新 profile。

MemoryEngine 是同步、O(k) 的稀疏 map 事务，仍执行事务暂存、复制和提交；native 是原异步队列/AVL/WAL。Namespace 的 RAM 查询、core 和 FUSE 缓存路径共同保留。因此这是完整引擎路径对照，不能将差值归为纯磁盘、WAL 或 fsync 成本，也不能据此排除其他元数据优化。

## 全部配对与请求计数

| 并发 | native ops/s 中位数 | MemoryEngine ops/s 中位数 | 三轮 Memory/native 吞吐变化 | 配对中位 |
| --- | ---: | ---: | --- | ---: |
| 1 | 33,680.10 | 31,362.90 | −5.432076% / −10.127481% / −5.545615% | −5.545615% |
| 16 | 29,531.84 | 28,137.54 | −4.099226% / −3.644164% / −10.239655% | −4.099226% |

混合 CPU/op 的三轮变化：P1 为 −18.173750% / −7.859984% / −16.526518%，P16 为 −14.121406% / −16.533785% / −3.498770%；配对中位分别 −16.53% / −14.12%。它合并紧邻 API 的 helper rusage 与较宽 daemon `/proc` 观察窗，后者有 100Hz tick 粒度，可能不含随后 native 排空；不是精确 API CPU 或全部持久操作成本。CPU 下降没有带来吞吐提高。

每行 P1 都有 299,999 次 GETATTR；P16 native 三轮为 599,542 / 599,581 / 599,701，Memory 为 599,699 / 599,711 / 599,707，十二行 LOOKUP 增量均为 0。它们是已支持的 FUSE 回调计数，不含 UNLINK 或内部 core 查找。本轮未记录 NodeID，不能把全部 GETATTR 直接归为父目录，也不能据此量化总差距；较早的 16 次删除父 NodeID 观察单列在[typed-unlink 报告](metadata-typed-unlink-performance-20261113.md)。

上游 Linux v6.12 的 [UNLINK/RMDIR](https://github.com/torvalds/linux/blob/v6.12/fs/fuse/dir.c#L983) 没有父属性输出，成功后会失效父属性，[权限检查](https://github.com/torvalds/linux/blob/v6.12/fs/fuse/dir.c#L1541)可能再取 GETATTR；现有[通知集合](https://github.com/torvalds/linux/blob/v6.12/include/uapi/linux/fuse.h#L650)不能推送新父属性或续租。这是只读协议核对，未逐行核验宿主 vendor 补丁，不是实测 CPU 归因或数学性能上限。后续应调查并发重复查询及缓存重叠窗口。

## 同步、校验与原始失败

12 行共 3,600,000 次删除，零错误，最短 API 8.772842395 秒，无短窗或补跑。12 个主进程均普通卸载、明确等待 device Wait 和 ServeDone，再以原 SyncMetadata 同步；从仍存活的同一借用引擎重建 Namespace，两个 Snapshot.Validate、VolumeID、三种 Time.Equal 时间、其他 Entry 字段/Nlink、dentries、allocator 和 orphans 全部一致。每次剩余 100,006 entries、100,005 dentries，next_inode=400,007、orphans=0。新 Namespace 不取得引擎关闭权，原 Runtime 负责关闭。

另外六个 native 新进程重开原卷，无重新 seed，并完整核对稳定 base 与删除名字。这六代仅观测 stock device Wait 与进程 wait=0，没有单独 ServeDone 观察；18 代均普通卸载且进程退出 0。96 对命令日志、794 项冻结绑定、生产二进制/配置/挂载及自有 PID/socket/mount 守卫通过，root 独立复算与派生报告一致。

同一引擎内重载对两个模式都不是重启或断电验证。Memory 不提供 Syncer、Barrier 或持久 fsync，进程退出即失去元数据；native 另做上述真实重启验证。native 的末尾目录 fsync 为 246.218–280.288µs，Memory 为 117.828–130.771µs，均在 API 外；后者没有相同持久保证，不能称持久性能提升。

诊断分支只接受尚不存在的元数据路径，拒绝遮蔽已有库。新增诊断测试普通/race 各 21 个 pass 事件；受影响三包全测试普通/race 各 892 pass、25 个可选 skip，纯 Go 构建通过。事件数包含父组，不当作独立测试数；本轮未运行完整 xfstests。

正式测量前四例小资格另外完成 131,072 次删除、4 次同引擎核对、2 次 native 重启验证和 6 代正常退出，短窗不混入正式统计。首个资格 attempt 因脚本 TMPDIR 过长导致 Unix socket 超过 108 字节，在 seed/API 前失败，且脚本未持久记录首 daemon exitcode；不能声称首进程正常退出。原失败与全部日志保留，修复后继改用 94 字节 socket、启动前验证路径并先记录 PID，原源码和 ELF 未改。

外部根为 `/data1/compactfs-native-memory-diagnostic-ytchk9bt`。raw SHA `81c8e1678659774bd51a9c7ef25edbfe76cf9fc4cdc9c85b61a450e50e5330af`，独立复算 SHA `e25fd9f83e73ceff514e8b0909e8ee94de32788c4494d108b909779921fc29a3`；计划、源码补丁、ELF、所有原失败与最终 receipt 的 SHA 见 JSON。没有修改生产配置、内核、设备或挂载。
