# CREATE 可见 WAL 帧诊断（2026-11-14）

本轮只读解析上一轮 [Handle 验证](metadata-handle-lazy-validation-20261114.md)留下的六个 **baseline** WAL；没有重新执行 CREATE/UNLINK 或性能测量。六份完整历史中，每个含目标 CREATE 的原始提交帧按帧计数的中位均为4次 CREATE。单 CREATE 帧少于目标帧的0.3%，落在这些帧中的 CREATE 少于全部目标 CREATE 的0.063%；这降低“主要缺少合批”的排查优先级，不能据此认定实际瓶颈、等待或提速空间。

产品 Go、默认配置和生产部署均未改变，整体 XFS 目标仍未达到。完整直方图、逐文件身份/SHA、资格历史及精选证据见[JSON](metadata-create-visible-wal-diagnostic-20261114.json)。

## 输入与实际观察

来源为原正式数据三轮 P1/P16 的 case00/05/06/11/13/16，十万 base 文件、每例896000个独立空文件名字。全部六份 WAL 共 **2,470,977,495 字节**；各自观察到896000次 CREATE和同数DELETE，总计各 **5,376,000** 次。这些是既有日志中已提交可见的操作数，**不是本轮新 API 执行量**；完整旧测量环境与同步边界由原报告及绑定的 prior raw/ready/plan追溯，不重算旧吞吐。

全部文件头/帧头、CRC、连续序号、长度、完整解码和 EOF 校验通过；空 checkpoint 为64字节、0记录，完整历史/目标覆盖通过。每个输入的打开前后 device/inode/size/mode/mtime/ctime 与预绑定身份完全相同。目标目录链按 inode 和 dentry 关系验证，不能仅凭名字片段归属 CREATE。

## 两种统计权重

下表只统计 CreatesPerFrame 的正 bin：一个含目标 CREATE 的提交帧权重为1；零 bin 仍保留并用于全部 frame 总数守恒。分位数采用 nearest rank。两个 singleton 比例的分子相同，分母分别是目标帧数和目标 CREATE 数。

| 轮/P（case） | 目标帧数 | mean CREATE/frame | p50 | p95 | p99 | 单 CREATE 帧/目标帧 | 落单 CREATE/全部 CREATE |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1/P1（00） | 219,862 | 4.075284 | 4 | 5 | 5 | 195/219862 = 0.088692% | 195/896000 = 0.021763% |
| 1/P16（05） | 194,573 | 4.604955 | 4 | 8 | 11 | 553/194573 = 0.284212% | 553/896000 = 0.061719% |
| 2/P16（06） | 194,594 | 4.604459 | 4 | 8 | 11 | 559/194594 = 0.287265% | 559/896000 = 0.062388% |
| 2/P1（11） | 219,897 | 4.074635 | 4 | 5 | 5 | 275/219897 = 0.125059% | 275/896000 = 0.030692% |
| 3/P1（13） | 225,775 | 3.968553 | 4 | 5 | 5 | 403/225775 = 0.178496% | 403/896000 = 0.044978% |
| 3/P16（16） | 208,092 | 4.305788 | 4 | 6 | 6 | 429/208092 = 0.206159% | 429/896000 = 0.047879% |

若抽取一个随机 CREATE 来看它所在的帧，权重为 bin×频数，结果如下；大帧权重更高，不能与上一表混用。每例分母均为896000个CREATE，没有跨 case 池化。

| 轮/P（case） | CREATE加权所在帧 mean | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: |
| 1/P1（00） | 5.137002 | 4 | 5 | 33 |
| 1/P16（05） | 5.444147 | 5 | 10 | 14 |
| 2/P16（06） | 5.601996 | 5 | 10 | 15 |
| 2/P1（11） | 5.253346 | 4 | 5 | 43 |
| 3/P1（13） | 4.203078 | 4 | 5 | 5 |
| 3/P16（16） | 4.577696 | 4 | 6 | 6 |

## 操作守恒与边界

六例均为3Put=0、4Put=896000，目标帧全部是 pure，mixed=0；这里的4Put为同一目标创建的 dentry、新 inode、parent 和推进 allocator 操作。每例目标操作3,584,000条，另有 NonCreateOps 3,088,028条，总计6,672,028条。NonCreate包含base准备、删除及其它持久修改，不能全归为UNLINK。UnknownOps每例2条 "format"/put，已计入NonCreate子集，未静默丢弃；它表示超出本工具已识别 plain Namespace buckets，并不表示损坏。

逐例同时核对3Put+4Put=N、pure+mixed=targetframes、CreatesPerFrame含零bin总和=AppendFrames、按CREATE加权总和=N、FrameOps频数和=Frames/按操作数加权和=Operations，以及NonCreateOps+3×3Put+4×4Put=Operations。原始两个frame直方图、NonCreateOps及UnknownOps均在JSON逐例保留。

原始 WAL frame 不等于完整 prepare/callback 合批：空/只读回调、失败尝试不可见，一次prepare也可能按预算分成多个frame。本诊断没有队列等待、100µs窗口命中、锁等待、CPU因果或新吞吐证据；不能把中位4次CREATE/帧写成批次上限，也不能由少量singleton推出合批已经充分或达到XFS。

## 工具资格与只读生命周期

工具仅位于外部自有tree，复用冻结源码的header/decode/CRC/key与schema校验函数。v1普通/race各20叶PASS、0skip/fail，但静态审查随后发现checkpoint夹具按插入顺序构造，漏掉真实Compact排序中 state/next_inode 先于 state/version 的情况；当时尚未读取真实六WAL。原v1源码、夹具、日志和资格完整保留。v2仅让checkpoint状态解析容许该顺序，最终schema7仍严格核验，并把夹具按真实nativeKey排序。v2普通/race再次各20叶PASS、0skip/fail，纯Go test ELF构建exit0。这是重复验证同组边界，不能把四轮相加当作80个独立覆盖叶。

最终766个Go/module输入冻结，正式只执行一次 TestNativeCreateBatchOwnedWAL，exit0并生成六份完整报告。读取使用 os.Open 的O_RDONLY FD；不调用OpenNative/Engine，不创建锁、不恢复/截断/修复WAL、不挂载或调用产品API。读取可能改变atime；身份比较不以atime不变为保证。编译ELF、两份资格、v1修正历史与实际执行receipt均绑定。

生产二文件SHA、/cpfs及/mnt/model原始挂载行保持；766源与绑定未变，自有session/子进程均退出。Python只复算Go报告，不再次打开WAL。实际只读执行起止为UTC 2026-11-13T17:10:35.769624+00:00 → 2026-11-13T17:10:58.692652+00:00；这不是API性能窗口。

## 证据入口

- [plan](/data1/compactfs-create-batch-ryhj9mhm/plan.json)、[real ready](/data1/compactfs-create-batch-ryhj9mhm/ready-real.json)：六个输入身份、旧测量来源及执行绑定。
- [v2源码冻结](/data1/compactfs-create-batch-ryhj9mhm/source-freeze-v2.json)、[v1历史](/data1/compactfs-create-batch-ryhj9mhm/history-v1/history.json)、[v1资格](/data1/compactfs-create-batch-ryhj9mhm/qa/qualification.json)、[v2资格](/data1/compactfs-create-batch-ryhj9mhm/qa/qualification-v2.json)：主工具/夹具、普通/race和ELF的精确身份，日志由receipt转引。
- [实际执行receipt](/data1/compactfs-create-batch-ryhj9mhm/qa/real-analysis.json)：SHA b573549b2b685cc6f9850323d38af4661fdbfa814a478c914885f9b3dc444b30。
- [原始六报告](/data1/compactfs-create-batch-ryhj9mhm/analysis/results.json)：SHA edb79a04e3e37755939e61496cc71778f9f7fd1256bc6be8f6fbe0d37e90e4ac。
- [独立Python复算](/data1/compactfs-create-batch-ryhj9mhm/summary-root.json)：SHA 34d78058ad06abd789916433586098b9566783db99edb9ccf5a8aac964711a4a。

- [独立小JSON/源码审查](/data1/compactfs-create-batch-ryhj9mhm/qa/independent-review.json)：交互式复算已有报告，未独立重读WAL、运行Go或负载；未保存独立checker/命令日志，scope由收据明确。

本步为既有已关闭卷的可见日志诊断；不是新的FUSE、持久吞吐、完整xfstests或远端/分布式验证，不改变前轮负结果和未完成的整体目标。
