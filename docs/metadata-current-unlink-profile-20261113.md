# 当前 native unlink 的 CPU/cycles 诊断（2026-11-13）

本步只采集当前运行时的 P1/P16 两份诊断，没有修改产品或测量优化收益。使用干净
`9284622d92d1c6ef7e766da1095c9bf4f69e84c3` 的 ELF，SHA
`faf520fb5956c64f51c538cb17d5f9882fc4785746955c2b62357fa4a8c130eb`。
采集时主线为 `f6f03da`；非测试 Go/module 输入等价，差异仅为 parent-wire 测试，
由外部 `root-runtime-equivalence.json` 绑定。完整数值、命令、原始文件与 SHA 见
[配对 JSON](metadata-current-unlink-profile-20261113.json)。

## 数据集与采样边界

每例新建独立 native 卷，保留十万空文件基集，准备三十万新空文件后每名字只调用
一次 unlink；两例合计 600000 次成功、零错误。CPU0–7/GOMAXPROCS8，raw/4MiB、
写/读 worker 各4、读缓存32MiB、write queue32；本地独占元数据缓存1小时、
default_permissions、noatime、默认 PLUS、cached/write-through、backend sync 模式，
无 writeback/history/staging/备份。仅 helper 设置 `GODEBUG=asyncpreemptoff=1`。

准备、同步和校验使用原 helper `8f2394d9…`；实际 unlink 使用已封存的诊断 helper
`72296249…`，不是同一 ELF。相对原源码 `cd561a81…` 的差异只增加采样旁路，保留
单次修改、worker 分片、完整校验与目录同步边界。

完整基集/job 预检、路径构造及 worker 停驻后，先启动 perf，再请求 daemon 的15秒
Go CPU profile，等待100ms才放行 API。延迟不是采样就绪 ACK，未证明完整 API
起止均被覆盖。窗口包含小型 observer、HTTP、空闲、异步提交尾部及 pprof 收尾；
collector 全部等待完成后才进行末尾目录 fsync 和 postcheck。

| 记录 | P1 | P16 |
| --- | ---: | ---: |
| unlink API 秒，仅诊断 | 10.197285179 | 11.470922038 |
| GETATTR 增量 | 299999 | 599459 |
| LOOKUP 增量 | 0 | 0 |
| Go profile 实际跨度，秒 | 15.001228561 | 15.001207505 |
| daemon Go CPU 样本秒 | 12.34 | 16.51 |

没有同轮 XFS、旧新版或多轮吞吐对照。aggregate GETATTR 没有本轮逐次 NodeID
绑定，不能将全部请求直接归为 parent，也不能由以上 API 时间声称提速或退步。

## CPU 与 cycles 能说明什么

下表为 daemon Go CPU 的选中累计样本秒；累计栈重叠，不能相加。native worker 是
独立异步分支，不能把其 CPU 当作前台 API 墙钟等待。

| 累计节点 | P1 秒 | P16 秒 |
| --- | ---: | ---: |
| fuseFD.readRequest | 3.29 | 4.69 |
| Node.Unlink | 1.87 | 2.00 |
| core.FileSystem.Unlink | 1.48 | 1.63 |
| NativeEngine.updateLoop | 1.39 | 1.79 |
| NativeEngine.prepareUpdates | 1.05 | 1.33 |
| runtime.gcBgMarkWorker | 1.65 | 1.81 |

`Syscall6` flat 为3.36/5.09秒，不能算成可直接消除的纯 Go 开销。
cache.begin 累计0.51/0.64秒，其中 fence 为0.50/0.61秒；这不是 cache mutex
等待占比。enqueue/selectgo/send 栈只显示准入及唤醒 CPU，立即发送也走这些路径，
不能证明队列已满。futex 栈主要关联 runtime 线程停驻/唤醒；没有采集 off-CPU、
队列深度或锁阻塞时长，不据此给 Namespace 墙钟瓶颈比例。

perf 使用 `record -F 99 -e cycles -g --call-graph fp -p daemon,helper -- sleep 15`。
P1/P16 分别1746/2204个样本，记录 LOST 均为0，首末样本跨度14.492961/14.429020秒。
以下百分比的分母是两个 attach 进程的 period 加权 cycles，不是全机利用率或 API
墙钟；inclusive 项有重叠，不能相加，也不能与 Go CPU 秒相加。

| cycles 选中范围 | P1 | P16 |
| --- | ---: | ---: |
| daemon user | 57.80% | 58.33% |
| daemon kernel | 26.55% | 31.56% |
| helper kernel | 14.27% | 8.61% |
| fuse_dev_do_read，inclusive | 11.21% | 13.29% |
| fuse_dev_do_write，inclusive | 3.62% | 4.90% |
| NativeEngine.prepareUpdates，inclusive | 7.69% | 7.77% |

`do_write` 同时可能包含回复和通知。零 LOST 不保证完整展开每个栈或小比例的精确性，
这些结果没有把差距唯一归因于传输、锁、GC、队列或磁盘。

## 校验、资源与整体目标

两次新 daemon 无 reseed 重开，完整基集摘要与删除缺席校验通过；4代普通卸载，
stock Wait 加进程 wait=0，不冒称观测了独立 ServeDone。18对 utility 日志、21项
绑定及生产文件/挂载守卫通过，owned helper SID、perf PID、daemon、socket、mount
终值均为空。新 runner 仅给 helper 创建独立 session；异常时限定自有 session 的
进程组做有界 TERM/KILL，未把 daemon 或生产服务纳入清理。本次实际没有异常清理，
收尾审查修正均在执行前完成。一次离线 profile header 解析错误保留，修正后仅重做
解析，没有重采或重放修改。

完整目标仍包括热点/宽集属性、目录和全部命名修改。[独占缓存矩阵](metadata-kernel-cache-validation-20261113.md)
仅证明其版本充分预热后的 stat/Info 接近 XFS、暖名字遍历超过当轮 XFS；首次宽集
和首次目录读取没有当前 HEAD 的受控对照。较新的 chmod 专测仍明显落后，create/
rename 的完整对照也较早，见[性能索引](metadata-performance.md)。本次不替代这些
矩阵，不称达到 XFS、证明性能上限或重跑完整 xfstests。

证据根为 `/data1/cpfs-unlink-current-prof-b4gnirzp`。原始 `run/results.json` SHA
`448f0b688624d052a16dcb9b954e881a1bce73fd847744aff218c220b33478d6`；
Go/perf 摘要分别为 `analysis-go/summary.json`、`analysis-perf/summary.json`。
`final-receipt.json` 与15项通过的 `root-capture-check.json` 及各 profile 的完整
SHA 均由配对 JSON 引用。产品源码、生产二进制、配置和 `/cpfs` 未改。
