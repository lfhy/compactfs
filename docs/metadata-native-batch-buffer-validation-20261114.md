# Native 指针批次缓冲复用筛选（2026-11-14）

候选未采用。保留原指针队列，只复用 writer 收集批次的指针数组，每次操作减少17–18.5B/op；native四格总耗时变化为−1.053%至+0.747%，全部未达到预定至少3%的改善门槛。bbolt四控制、分配、逐对上限、计时窗口、正确性和资源守卫通过。主线 Go 源码与基线逐字相同，没有新产品CLI、FUSE/XFS、xfstests或部署，整体目标未达。

完整64行、128次调用、32配对、候选补丁及全部证据身份见[JSON](metadata-native-batch-buffer-validation-20261114.json)。原件位于 `/data1/cpfs-pq-8t_9bx8e`。

双方基于 `ad85ee2`，候选仅修改 `fs/meta/native_queue.go` 的 updateLoop：writer 生命周期内持有 `[256]*nativeUpdate`，每组重填首项，收集上限仍256；commit可能因同步失败而就地压缩指针，因此先保存原collected数，返回后清全部原槽位。只清指针，不改descriptor的ctx/fn/done；下一批重新填充。保留512指针channel、逐请求descriptor、100µs窗口及timer、pending、取消、回滚重试、poison、WAL/Sync/Close与格式，没有池或新选项，三种导出仍复用原core/meta。

amd64逻辑指针空间为2KiB/engine，取代每批slice增长，并非新增2KiB的精确RSS成本。fresh编译报告中baseline的literal/append均标does not escape，candidate的append也如此，未报告storage moved to heap；不能把它写成基线每批必然上堆或候选消除所有运行时分配。动态B/op来自本轮真实队列，整数allocs/op保持不变。

共同使用主线已有 `TestNativeQueueBatchFailureAndReuse`，不新增测试：真实队列覆盖先Put后失败、入队后取消、前缀重试、300/5/257大小切换、同步尾、Sync/普通Close/fresh全键值。既有满队列、Compact排空、取消、poison、ownership回归同时运行。公共完成和回调次数不证明内部done channel独立exactly-once或GC已释放全部对象。

完整100k文件Namespace，hot1024/wide100k与P1/P16；非空Mode交替0600/0644，保持mtime/atime、ctime为实际时钟。99999空文件加一字节raw-ref/xattr元数据哨兵，无backend数据吞吐。新baseline测试ELF经公共Save/Sync/native Compact、普通关闭/fresh全验制备各引擎模板，producer SHA硬绑定；每次普通io.Copy到独占新卷，全部文件SHA/卷ID前后验证，无硬链接或模板原地打开。

默认SyncInterval50ms。worker放行后计时，全部join后立即Sync，无验证间隙；总ns/op包含两阶段，API/terminal Sync另列。之后完整RAM和普通关闭/fresh重开全验，每调用两代。总墙钟除总操作不是P16请求延迟；末尾一次Sync不是逐操作fsync。副本sync文件未sync目录，不作副本抗崩溃承诺。ctime期望来自最后成功公共返回及时间范围，其余字段独立种子。

本机Linux6.12/Xeon Gold6336Y，`/data1` XFS，Go1.26，CPU0–7/GOMAXPROCS8、CGO0/GOWORKoff、默认GC。无额外forced GC、profile、系统drop-cache或并发压测；Go testing runN自身在fixture前GC，CPU亲和不是预留。四对B/C、C/B、C/B、B/C，8fresh进程，每行400万操作；64正式行、128调用含N=1框架probe、256000064实际操作、256普通代。种子4代、两次1x资格16操作/32代另列。计数来自前轮基线时长，首次R12 Go前冻结，未按本轮结果调节或混用旧样本。

native四格的API与总耗时，均要求C四样本中位/B四样本中位≤0.97；B/op至少少8、allocs不增。bbolt控制双时间≤1.03、B/op最多+8、allocs不增。全部32配对双时间≤1.10，正式API窗≥1s，正确性/资源同时通过。失败不补采、改门槛或只按分配采用。

| 场景 | B总ns/op | C总ns/op | 总耗时变化 | API耗时变化 | B/op变化 | 时间门 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| native-hot1024-P1 | 886.600 | 893.227 | +0.747% | +0.768% | -17 | 失败 |
| native-hot1024-P16 | 882.760 | 873.463 | -1.053% | -1.055% | -18.5 | 失败 |
| native-wide100k-P1 | 950.812 | 945.242 | -0.586% | -0.588% | -18 | 失败 |
| native-wide100k-P16 | 1030.808 | 1029.798 | -0.098% | -0.114% | -17 | 失败 |
| bbolt-hot1024-P1 | 869.596 | 861.401 | -0.942% | -0.942% | +0 | 通过 |
| bbolt-hot1024-P16 | 840.053 | 835.718 | -0.516% | -0.518% | +0 | 通过 |
| bbolt-wide100k-P1 | 897.319 | 907.011 | +1.080% | +1.068% | +0 | 通过 |
| bbolt-wide100k-P16 | 1028.658 | 1022.284 | -0.620% | -0.611% | -0.5 | 通过 |

native四格都未过双时间门；hotP16的小收益与hotP1的小回退同时保留，不能按分配下降推断吞吐。bbolt四控制通过，integer allocs/op各格均不变。最坏逐对为bbolt hotP16第四对API C/B=1.044534287；最短正式API为同格第四对baseline3.322498261秒。所有配对、分配和窗口守卫通过，未重采。whole-process CPU/rusage含复制/预检/重开，仅观察，不当API CPU或耗时归因。

首次QA实际exit0，15命令全成功，无本轮资格失败或overlay：B/C meta普通/race各672叶PASS+1skip（763PASS事件），候选目标普通/race各30轮；候选全仓2246叶PASS/29skip（2553PASS事件）、vet、两测试ELF、两escape分析、新种子及两1x工具资格成功。父/子事件不相加成独立测试，默认skip包含未启种子制备工具。独立QA审27项通过才进入正式。

首次Go前冻结1572项输入和采样门。正式actual exit0，独立checker唯一执行exit0，原stdout及128份audit调用记录以精确有理数重算全部64行/中位/32配对和拒绝决定；float展示交叉核对仅1e−12容差，阈值无容差。checker算法在formal前准备，最终ready SHA常量在formal启动后、未读raw时绑定；并不倒称所有checker字节在formal前固定。审阅者也编写QA审核及checker，独立的是重算，不是实验作者。

最终主线所有Go文件与baseline逐字一致，本步仅证据与维护指引，未重复运行无变更的主线Go测试或构建产品；文档检查链接、采样计数/数字、SHA和diffcheck。所有已知QA/formal PID/SID退出，私有QA TMP和测量TMP移除，volumes空，已关闭模板保留。两ELF/源/模板、生产二进制/配置以及 `/cpfs`、`/mnt/model` 原始挂载守卫通过；未push或部署。

这轮仅排除批次指针slice增长作为有效提速点。后备架构审查已记录有序键和值版本分离及节点块的快照/回收/保留风险，尚未实施；它们没有FUSE或XFS收益结论。下一项必须另行通过一致性、内存及真实挂载验证，整体目标保持未达。
