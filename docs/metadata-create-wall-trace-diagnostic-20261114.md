# CREATE 前台等待诊断（2026-11-14）

本轮真实 FUSE trace 中，P1/P16 的元数据父目录锁和队列准入区间都没有记录到阻塞 Waiting；同父目录的 CREATE handler 最大在途数均为1。当前样本不支持把这两处 daemon 内等待作为主要瓶颈，下一步定位请求进入 daemon 前的内核等待和请求往返成本。

这是固定短窗口的诊断，**没有采用运行时优化，没有新 XFS 对照，整体 XFS 目标仍未达到**。trace 对单窗耗时的影响约49%–63%，不能据此推导未插桩的耗时比例或提速上限。完整指标、输入和失败历史见[JSON](metadata-create-wall-trace-diagnostic-20261114.json)。

## 条件与实际执行

现有本机 Linux `6.12.0-211.73.1.el10_2.x86_64`，`/data1` 的单 NVMe/XFS；不修改内核、系统参数或生产挂载。外部树基于 `fc03c192`，复制官方 go-fuse v2.12.1，仅在外部树增加诊断 region、请求标记和可选 Unix HTTP 启停端点。主线产品和 module cache 未改。实际编译器为 Go1.26.0，模块最低版本仍为 Go1.25.0。

native、raw/4MiB、本地 worker4/read-worker4、32MiB读缓存、write-queue32、backend同步模式；history/staging/writeback/元数据备份关闭。本地内核元数据缓存开启、cached/write-through、默认 PLUS；CPU0–7、GOMAXPROCS=8，仅 helper 使用 `GODEBUG=asyncpreemptoff=1`。未强制 GC 或改变采样率。

每例新卷有100000个稳定 base 文件；在一个新建、确认空的目录中创建32768个新名字，目标名字不预查、不预暖负 dentry。每名字恰一次 `O_CREAT|O_EXCL` open 和一次 close，不重放修改。顺序在运行前固定为 off/P1、on/P1、on/P16、off/P16；四窗都短于5秒，没有校准、补采或挑样本。

| 顺序 | 并发 | trace | CREATE-close API秒 | 同并发on/off耗时变化 |
| --- | ---: | --- | ---: | ---: |
| 0 | 1 | off | 1.784140219 | — |
| 1 | 1 | on | 2.907885330 | +62.98525% |
| 2 | 16 | on | 2.379426628 | +49.05612% |
| 3 | 16 | off | 1.596329382 | — |

单 off/on 对只能观察诊断扰动，不构成稳定吞吐比较或因果分解。该规模也不覆盖原大规模测量后段、长时间反压或更大目录基数。

## 元数据与请求证据

下表为 trace 内完整 region，单位µs；Waiting 为该行所有 region 的合计，不能与嵌套行相加。Running 是 Go 状态，不是精确 CPU 时间。

| region | P1 mean / p99 | P16 mean / p99 | Waiting合计 P1 / P16 |
| --- | ---: | ---: | ---: |
| `meta.create` | 9.775 / 42.112 | 9.804 / 42.112 | 0 / 1.921 |
| `parent_wait` | 0.220 / 0.576 | 0.222 / 0.512 | 0 / 0 |
| `mu_prepare_wait` | 0.191 / 0.384 | 0.187 / 0.320 | 0 / 0 |
| `mu_publish_wait` | 0.218 / 0.576 | 0.220 / 0.512 | 0 / 1.921 |
| `enqueue_wait` | 1.480 / 2.624 | 1.322 / 2.496 | 0 / 0 |
| 异步 `callback` | 6.292 / 13.888 | 6.705 / 15.744 | 0 / 37.568 |

前四行各32768次；enqueue/callback各32822次、32812次，包含窗口中的其他 native 请求，没有按邻接把额外回调归给 CREATE。callback 仅围住 `update.fn`，不包含整个准备、WAL写入或fsync；无阻塞 Waiting 也不等于没有执行、短暂自旋或调度成本。各行 Runnable、持锁区间、全部分位数另存JSON。

每例32768个完整 CREATE handler 内，均有且仅有一个同 GID 的 `meta.create`。独立半开区间扫描确认，两例 CREATE handler 与 `meta.create` 的最大在途均为1；P1/P16 handler union分别597964168/606148673ns，meta.create union分别320318303/321246650ns。它们是 daemon 内观察，不能除以 helper 的API时长作为未插桩的成本占比。

| 请求 | P1 / P16条数 | handler mean µs P1 / P16 | received→reply-end mean µs P1 / P16 |
| --- | ---: | ---: | ---: |
| GETATTR | 32767 / 45443 | 1.893 / 1.961 | 8.404 / 8.726 |
| LOOKUP | 32768 / 32768 | 1.933 / 2.146 | 7.794 / 8.625 |
| CREATE | 32768 / 32768 | 18.248 / 18.498 | 24.410 / 24.717 |
| FLUSH | 32768 / 32768 | 1.880 / 2.015 | 7.720 / 8.438 |
| RELEASE | 32768 / 32768 | 2.335 / 2.299 | 8.675 / 8.545 |

LOOKUP全部返回ENOENT，其余handler及全部write状态成功；没有重复、乱序、截断或达到200000条注释上限。两份trace共1401800个完整region、340354条完整请求，state Unknown/时间线错误均为0。

`received` 在 daemon read及完整header检查之后，`received→parsed`还含交接/解析等成本，不能称纯调度或内核排队时间。handler包含bridge和header序列化；`fuse.reply` 及reply阶段含原write和注释开销，尤其包含尾部 `trace.Logf(reply-end)`，**不是纯write系统调用时间**。早期source-ready/注释中“只原write”的过强表述已另存[补充说明](/data1/compactfs-create-wall-oc1vp5wz/qa/trace-boundary-addendum.json)，不改原源码和测量。没有跨进程时钟相减，也没有将daemon write返回当作内核消费ACK。

## 内核结构与后续验证

上游 v6.12 的 [open_last_lookups](https://github.com/torvalds/linux/blob/v6.12/fs/namei.c#L3690) 在 `O_CREAT` 的 `lookup_open/atomic_open` 外持父目录独占锁；XFS同样遵循该VFS规则。[fuse_atomic_open](https://github.com/torvalds/linux/blob/v6.12/fs/fuse/dir.c#L732) 对冷新名先做LOOKUP再CREATE，与本轮请求数相符；没有找到可安全跳过该LOOKUP的既有协商参数。`PARALLEL_DIROPS` 放开的[FUSE兼容互斥](https://github.com/torvalds/linux/blob/v6.12/fs/fuse/inode.c#L549)不取消上述创建锁，CPFS没有禁用此能力。

这是上游结构证据，本机vendor内核缺少完整对应源码，尚未实测其等待占比。`meta.parent_wait`看不到尚未进入daemon的内核等待。下一步限定自有helper线程采样，区分父rwsem、FUSE回复与调度等待，并做多父目录对照；保留当前时间、权限、失效、Flush和持久化语义。

## 验证、失败历史与生命周期

冻结1056个源码/module及工具输入后，首次全量测试实际为2196 PASS、27 SKIP、1 FAIL：既有 `TestComputeGuardCancellationReleasesQueuedAndActiveWork/epoch=false` 观察到Active=0、QueueDepth=0、Completed=1。candidate/main相关codec源码相同；取消传播竞态是源码解释，未被实测为唯一原因。主线一次定向检查2叶PASS，不覆盖首次全量失败，也不记为全量通过。该定向receipt初版误要求带外部replace的go.mod与主线相同，原件及范围修正补充均保留。

相关meta/stat/FUSE普通与race各791 PASS/25 SKIP；go-fuse新增测试普通/race各3 PASS；helper普通/race各16 PASS；全仓vet和纯Go构建成功。8项解析测试、12项runner边界测试通过。先前标准库fixture实际识别mutex/channel约35ms Waiting；Go1.26首次 `-d=1` 解码失败后，仅对同一fixture改用 `-d=parsed`，没有重跑负载。

正式采集前，小规模真实P1/P16共512次CREATE、4个正常代完成，完整请求链解码通过。四个正式诊断窗共131072次创建、0错；每例依次完成真实目录fsync、全目录枚举、普通与FORCE_SYNC字段/Info校验、base/job摘要、普通卸载和新daemon同卷无reseed重开校验。fsync和校验均不在API时钟内；trace在parked workers和前置观察之后Start成功ACK，计数及后置观察之后Stop排空、文件Sync/Close成功ACK。

8代都是ordinary umount + stockWait + processwait0；不冒称显式ServeDone或热路径等待所有RELEASE。28条命令/56份日志、1066项绑定、生产二文件SHA与 `/cpfs`、`/mnt/model` 原始挂载行及最终自有PID/socket/mount守卫全部通过。

独立工具流式重建两份原始dump的状态交集、region、请求和并发，与parsed全对象摘要及root全部汇总一致。首次独立检查遗漏空错误数组key而失败，修正后仅重做离线检查，原失败保留，没有重采数据。本轮不是完整xfstests，也没有更新安装程序或生产配置。

## 证据入口

外部根 `/data1/compactfs-create-wall-oc1vp5wz`；精确SHA及逐输入路径均在JSON。

- [源码冻结](/data1/compactfs-create-wall-oc1vp5wz/source-freeze.json)、[固定计划](/data1/compactfs-create-wall-oc1vp5wz/plan.json)、[采集ready](/data1/compactfs-create-wall-oc1vp5wz/ready-capture.json)。
- [首次全量资格](/data1/compactfs-create-wall-oc1vp5wz/qa/qualification.json)、[相关资格/构建](/data1/compactfs-create-wall-oc1vp5wz/qa-followup/qualification.json)、[基线范围补充](/data1/compactfs-create-wall-oc1vp5wz/qa/baseline-guard-01/audit-addendum.json)。
- [原始四窗](/data1/compactfs-create-wall-oc1vp5wz/capture-run/results.json)：SHA `bf8f23b36e4ce1dba2c70588c7521b83a20326b041756eac7d5d29173b7fe174`。
- [解码receipt](/data1/compactfs-create-wall-oc1vp5wz/analysis/decode-receipt.json)、[root汇总](/data1/compactfs-create-wall-oc1vp5wz/analysis/summary-root.json)。
- [独立复算](/data1/compactfs-create-wall-oc1vp5wz/analysis/independent-check.json)：SHA `2e2f9e3166ebf4fcbfbe0f2db911ec8760db1f7b2ba16b5eabb58f333daa9451`。
