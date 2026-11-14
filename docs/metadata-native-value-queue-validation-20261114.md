# Native 值队列与固定批次缓冲筛选（2026-11-14）

候选未采用。Native每次操作少一次分配、B/op下降65.5–67字节，但hot P16耗时增加约3.47%；仅wide P16约3.56%的改善通过了时间门，另外三个Native场景未过门。四个bbolt控制和全部分配、逐对上限、计时窗口及完整性守卫通过。主线保留原指针队列，只新增真实批次回归；无新产品CLI、真实FUSE/XFS或部署，整体目标未达。

完整64行、32个配对场景、源码/ELF/模板与历史失败见[JSON](metadata-native-value-queue-validation-20261114.json)，原件位于 `/data1/cpfs-native-value-queue-9ptld4fb`。

## 候选、所有权与共同回归

双方基于 `50a96ee`，候选只改 `native.go`、`native_queue.go`。512容量channel由指针改为descriptor值；Update/Async/flushQueue发送独立副本，调用者局部done channel仍由其等待，worker只按原finishUpdate发布。writer一次持有256个descriptor与256个指针引用，保留原prepareUpdates/commitUpdates接口及现有测试，避免改写算法或公共契约。同步失败会原地压缩引用，下一轮逐槽重新建立引用；commit返回后按最初collected数清全部descriptor/引用，接收临时值也清零，空闲不保留上一批ctx/fn/done。

queue512、group256、100µs合批、timer策略、pending、async接受后不取消、同步append前取消、失败重试/poison、WAL、Sync/Close和卷格式保持。无通用池或新选项，三种导出仍复用原core/meta。

amd64逻辑descriptor约40B：队列载荷从4KiB到20KiB，writer另10KiB descriptor+2KiB引用，预计多约28KiB固定空间/engine；这不是allocator取整、栈代价或RSS测量。fresh编译逃逸报告显示基线Update/Async/flushQueue独立descriptor上堆，候选sender去掉该对象，writer storage一次上堆。payload仍须跨调用存活；静态逃逸变化不等于吞吐证明。

共同 `TestNativeQueueBatchFailureAndReuse` 在真实public入队和writer上保持首callback gate，按实际队列/pending固定七请求顺序，含两次先Put后error和已接受后取消。核对失败/取消键不发布、成功前缀重试与回调次数、public完成结果、Sync后pending=0；随后300/5/257个async请求加同步尾部跨批验证，最后普通关闭/fresh重开核对全部键值。它不依赖队列类型、slot地址或GC，不把public完成结果冒充对内部done channel二次发送的独立证明；现有满队列/Barrier取消/poison/Close/ownership回归同时运行。

## 固定协议与全部结果

复用[真实Namespace队列与Sync基准](metadata-attributes-queue-validation-20261114.md)的共同源码。完整100k文件卷，hot1024/wide100k、P1/P16，每目标0600/0644交替，保留mtime/atime、ctime取实际时钟。99999空文件加一字节raw-ref/xattr元数据哨兵，没有backend数据吞吐。新baseline测试ELF制备各引擎已关闭的固定模板，经Save/Sync/native Compact/普通fresh全验；每invocation普通io.Copy到独占文件，校验SHA/volumeID/模板不变，不用硬链接或打开模板，native/bbolt不互换。

默认SyncInterval50ms，计时从worker放行到全部join后立即Sync返回，期间无验证空隙；API及terminal Sync分列，之后完整RAM检查、普通Close/freshOpen全验/Close，两代。ns/op为总墙钟/总操作数，P16也不是请求延迟分位数；一次terminal Sync摊销到400万操作，不能称逐操作fsync。复制只sync文件未sync目录，没有副本抗崩溃承诺。

CPU0–7/GOMAXPROCS8、CGO0/GOWORKoff、默认GC，无额外forced GC、profile或全局drop-cache；Go testing runN自身在fixture前GC，CPU亲和不是预留。四对B/C、C/B、C/B、B/C，8fresh进程，每行固定400万操作，64行、128invocation含框架N=1 probe、256000064实际操作、256普通代；种子4代与资格16操作/32代另列。计数沿前轮baseline时长选定，本轮首次Go前冻结，未用本轮候选反馈调整。

Native四格两种耗时的C四样本中位/B四样本中位均须≤0.97，B/op至少下降32、allocs/op至少少1；bbolt控制时间≤1.03、B/op最多+8、allocs不增。每个配对两时间≤1.10，正式API窗≥1s，全部正确性与资源守卫也须通过。失败不补采、改阈值或按局部收益采用。

| 场景 | B总ns/op | C总ns/op | 总耗时变化 | API耗时变化 | B/op变化 | 时间门 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| native-hot1024-P1 | 899.453 | 891.130 | -0.925% | -0.919% | -65.5 | 失败 |
| native-hot1024-P16 | 880.476 | 910.984 | +3.465% | +3.470% | -67 | 失败 |
| native-wide100k-P1 | 947.462 | 948.296 | +0.088% | +0.098% | -66 | 失败 |
| native-wide100k-P16 | 1036.125 | 999.278 | -3.556% | -3.549% | -66 | 通过 |
| bbolt-hot1024-P1 | 864.608 | 863.357 | -0.145% | -0.144% | +0 | 通过 |
| bbolt-hot1024-P16 | 837.986 | 848.273 | +1.228% | +1.227% | +0 | 通过 |
| bbolt-wide100k-P1 | 909.461 | 904.659 | -0.528% | -0.522% | +0 | 通过 |
| bbolt-wide100k-P16 | 1017.762 | 1029.071 | +1.111% | +1.108% | +1 | 通过 |

前三Native时间门失败；wide P16通过且四个配对都是正收益，完整保留。hot P1第四对有小回退；hot P16四对均变慢，第四对API C/B=1.070212957为全轮最坏。所有32配对两时间仍≤1.10。Native各格allocs/op减1；bbolt四格allocs不变、B/op为0/0/0/+1变化。最短正式API为baseline bbolt hot P16第四对3.332163852s，没有短窗。全部分配/window守卫通过不改变时间拒绝结论。

候选同时改变channel复制、固定storage/引用和对象分配，没有CPU因果实验，不把hot P16回退唯一归因于某项。whole-process rusage包括复制/预检/重开，不是API CPU；B/op也不是RSS。

## 资格修复、复核与终态

首次QA六个meta/目标重复命令成功，全仓遇到两个既有Unix socket测试路径111/109B，超过本机Go的非abstract Unix路径<108B约束，原exit1保留。第二次仅改短owned TMP恢复全仓，暴露既有compute取消测试中显式server cancel先返回500、client transport尚未观察取消的竞态；该次exit1和临时目录清理失败也保留，没有进入性能采样。

独立test-only提交 `78450af` 明确client cancel→等待其context.Canceled结果→显式server cancel→handler退出，再处理下一请求/ACK。未消费ACK的失败cleanup先取消两端并有界join更新，避免临时目录删除时仍写gate；不承诺网络断连传播。整包普通/race各34叶，目标各100轮/200叶通过。握手单独修订的首个成功尝试亦留存。冻结工作树不改，用固定codec测试overlay恢复全仓/vet；无metadata runtime修复。两个失败TMP均在SID/FD/mount/socket/稳定空锁检查、精确文件manifest核对后独立清理，不改原失败。

原1567冻结输入严格保留于1601扩展输入。继承B/C meta普通/race各763PASS事件+1skip、候选目标普通/race各30PASS；恢复全仓2553PASS事件/29skip，vet、两测试ELF、两escape分析、baseline制种及两1x资格全部exit0。事件包含父与子测试，独立叶数分别meta672、全仓2246；skip包含默认未启种子工具。producer SHA硬绑定实际baseline ELF、模板全部regular files前后绑定。独立205项ready复核后才测量。

正式8进程actual exit0；独立checker首次执行即通过，从8stdout和128audit用精确有理数复算64行、32配对、所有中位门，与原结果一致。展示float的交叉比对仅用1e−12容差，门阈精确无容差，不重采。审阅者也编写了QA审计及独立checker，独立的是重算，不是实验实现作者独立。

最终主线新增共同真实队列测试，runtime两文件与baseline逐字相同；整包meta普通/race各763PASS事件+1skip、全仓2553PASS事件/29skip及vet全0。主树Go与实验baseline只差另行提交的codec测试修复。没有产品CLI构建、真实FUSE/XFS或xfstests新结果，不把组件wide P16收益外推到挂载。

所有已知QA/micro/main测试PID和SID清空，自有TMP移除、volumes空；关闭的种子证据保留。源码、两ELF、模板、生产二进制/配置和 `/cpfs`、`/mnt/model` 原始挂载守卫通过。未部署或push。复现组件基准使用上文链接中的显式模板流程，新回归可运行 `CGO_ENABLED=0 GOWORK=off go test ./fs/meta -run '^TestNativeQueueBatchFailureAndReuse$' -count=1`。
