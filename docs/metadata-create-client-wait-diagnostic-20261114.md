# CREATE 客户端内核等待诊断（2026-11-14）

本轮在现有 Linux6.12 机器上直接采到了客户端的 `open_last_lookups → down_write → rwsem_down_write_slowpath`：P16 同父目录创建确实在内核父目录写锁上等待。P1 没有采到这类等待，持续出现 `request_wait_answer` 的 FUSE 回复等待。这补充了[前台 trace](metadata-create-wall-trace-diagnostic-20261114.md)中“daemon 收到的 CREATE 已串行、内部父锁没有阻塞”的观察。

这里只定位当前单父目录负载。**没有采用运行时优化、没有更新生产挂载、没有新 XFS 对照，整体性能目标仍未达到。** 线程等待总和不等于应用耗时，不能据此推算优化收益或断言元数据引擎在其他负载中没有瓶颈。完整结果与输入 SHA 见[JSON](metadata-create-client-wait-diagnostic-20261114.json)。

## 实际运行与条件

运行时为干净 `adfdc713`，没有上轮 trace 插桩或外部 go-fuse replace。现有 `/data1` 单 NVMe/XFS、Linux `6.12.0-211.73.1.el10_2.x86_64`；Go1.26.0 编译，模块最低版本仍为1.25.0。不修改内核、sysctl、证书或生产配置。

native、raw/4MiB、worker4/read-worker4、32MiB读缓存、write-queue32、backend同步模式；history/staging/writeback/元数据备份关闭。本地内核元数据缓存开启、cached/write-through、默认 PLUS；CPU0–7、GOMAXPROCS=8，仅 helper 使用 `GODEBUG=asyncpreemptoff=1`。没有 forced GC。

每例新卷预置100000个稳定 base 文件，在一个新建空目录中创建131072个新名字。路径在计时前准备，空目录只枚举确认，不预查目标名字、不预暖负 dentry。每名字一次 `O_CREAT|O_EXCL` open 和一次 close，不重放修改。顺序、规模和采样开关在运行前固定，没有校准或补采。

| 顺序 | 并发 | 采样 | CREATE-close API秒 | 同并发on/off耗时变化 |
| --- | ---: | --- | ---: | ---: |
| 0 | 1 | off | 7.771121456 | — |
| 1 | 1 | on | 8.457746680 | +8.83560% |
| 2 | 16 | on | 7.730705610 | +22.66484% |
| 3 | 16 | off | 6.302299642 | — |

这是各一对诊断观察，变化包含采样及时间交错影响，不是稳定吞吐比较或纯采集器成本。API邻接的元数据计数中，四窗 LOOKUP 增量均131072，GETATTR依次131071、131071、218596、168213；P16 的 on/off 请求量也发生变化，不能把全部耗时差归成固定采样税。

## 实测等待

采集事件为 software `context-switches`、period1，并记录 SWITCH、CLOCK_MONOTONIC时间和调用栈。perf 在 helper exec 前启动，事件继承到后续线程，避免一次性按PID附加遗漏新线程。仅选择实际 Go helper PID；collector PID 不混入。

下表只列完整样本→非抢占 OUT→IN 区间，时间为**线程累计秒数**。OUT→IN包括休眠及唤醒后排队，不是纯锁睡眠时长；多个线程可以重叠，各行不能相加后除以API秒数。

| 主要栈分类 | P1 区间数 / 线程累计秒 | P16 区间数 / 线程累计秒 |
| --- | ---: | ---: |
| FUSE `request_wait_answer` | 524286 / 4.859630856 | 611728 / 5.472265205 |
| 父目录 `rwsem` 慢路径 | 0 / 0 | 131001 / 112.222801982 |
| futex/runtime | 9058 / 11.948085432 | 5001 / 10.383690397 |
| 未分类栈 | 39419 / 8.214451744 | 56424 / 7.392202830 |

这里的数量是采样配对区间数，不是协议请求数，一个请求可能有多次等待。futex/runtime含空闲调度线程，不能当作 Namespace 锁；未分类不等于符号未解析，代表性栈是 `runtime.sysmon → runtime.usleep → nanosleep`，也不能当作文件操作的主要成本。抢占 OUT 单独保存；inclusive分类保留但不与primary相加。

P16 的 rwsem 样例包含 `main.measureCreate.func1 → syscall.Open → open_last_lookups → down_write → rwsem_down_write_slowpath → schedule`；FUSE样例包含冷名LOOKUP路径中的 `fuse_atomic_open → fuse_lookup → request_wait_answer`。这是运行内核的实际调用栈，不再仅靠上游源码推测锁的位置。XFS同样有VFS创建锁，本轮没有测量其锁持有或等待时长，不能把“存在该锁”本身当作CPFS与XFS差距的完整解释。

下一步先做预置相同目录结构的单父/多父目录对照，检查串行化和请求往返的影响，再选择优化。当前数据不支持为这个负载优先重写数据库；它也不能排除更大规模、持续写入或多目录下的引擎/队列瓶颈。

## 采样边界与质量

helper的workers已park、前置观察完成后，父采集器发送enable，收到实际5字节 `ack\n\0` 后才放行；发布完成计数及后置观察后发送done，随后disable ACK。分析起点为enable ACK收到时间，终点为done frame收到时间。因此这是**API邻接宽窗口，不是精确API-only窗口**，不能与其他进程的trace相减或冒称纯操作周期。

SWITCH元数据在counter禁用时仍可出现。解析只累计样本、OUT、IN三者均在窗内且同PID/TID的区间，保留窗外、缺失和截断边界。

| 质量项 | P1 | P16 |
| --- | ---: | ---: |
| 窗内样本 / 完整三联 | 572782 / 572777 | 804371 / 804349 |
| 开始前 / 结束后 SWITCH | 210065 / 8 | 210345 / 0 |
| OUT无sample / sample无OUT | 105033 / 0 | 105173 / 0 |
| 跨窗或窗外配对 | 105033 | 105173 |
| 首个或未匹配IN / 末个或未匹配OUT | 8 / 9 | 21 / 22 |
| sample→OUT CPU不一致 | 0 | 0 |
| OUT→IN CPU迁移 | 5583 | 61116 |
| sample→OUT中位 / p99 / 最大ns | 3162 / 3497 / 12299 | 3144 / 4171 / 14500 |

两份数据的LOST/LOST_SAMPLES/THROTTLE/UNTHROTTLE、符号未知/歧义、空栈和达到配置栈深127的次数均为0，实际最大chain长度25/28。FP配置用户栈，内核按现有ORC配置展开；未达到深度限制不证明展开绝对完整。未闭合区间不补估时长，没有将禁用期间的大量sideband记录当成API等待。

## 验证与资源

外部helper普通/race各24叶PASS、无SKIP；wrapper6项、V2 collector16项、runner17项Python测试通过。采集前parser10项、修正alias后的V3 parser11项测试分别通过。两次标准库fixture均实际阻塞4个pipe线程，其中2个线程在enable后才创建；独立检查47/48项通过，确认内核栈、继承、实际ACK、配对与FD释放。真实小资格512次创建、4普通代通过。

本轮产品Go源码未变，只重新纯Go构建原运行时，未重复全仓test/vet，也未清除上一轮全量测试的既有codec取消用例失败。这里不是完整xfstests结果。

正式四窗共524288次创建、0错；每例在API计时外完成目录fsync、全量枚举、普通/FORCE_SYNC字段和Info校验、base/job摘要，再普通卸载、新daemon打开同卷、无reseed完整重验。8代均ordinary umount + stockWait + processwait0，不冒称显式ServeDone或每个异步RELEASE均在API返回前完成。

28条命令/56份日志、803项绑定、生产二文件SHA、`/cpfs`和`/mnt/model`原始挂载行及最终PID/SID/socket/mount守卫通过。root101项检查与独立capture41项检查通过。两份perf各只做一次普通文本解码，全部命令退出0；另一路独立流式文本配对核对二进制解析的聚合和质量，不重采。

准备历史保持原样：V1 collector把perf另建session的问题在审查后改成V2私有PGID/共享owned SID，业务采集前有独立fixture02；首版9项parser资格与最终10项版本分开。两路smallq离线checker曾误把普通stat子进程当成拥有session的helper而KeyError，原脚本/错误保留，修正只重做离线检查，不重放负载。

正式独立交叉还发现原parser不接受 `__fuse_simple_request` alias，将P1的1段15354ns、P16的5段52682ns抢占区间归到unknown。另存V3源码和11项测试，用相同perf和已解码文本重新解析；这些区间移到FUSE，全部nonpreempt、质量、总区间数和总时长不变。原冻结源码及输出保留，没有再次perf script或采集。JSON的最终分类采用V3，原始解析汇总仍按原SHA引用。

最终独立V3交叉中，两例primary/inclusive的count、sum、min/max及共同质量逐字段一致。独立资源checker也曾误读decoder的SID字段，原KeyError与更正后检查均保留，不算采集失败或重采。

## 证据入口

外部根 `/data1/compactfs-client-wait-0lv1uo3u`；精确SHA、版本、全部分类和界限见JSON。

- [源码冻结](/data1/compactfs-client-wait-0lv1uo3u/source-freeze-v3.json)、[固定计划](/data1/compactfs-client-wait-0lv1uo3u/plan.json)、[采集ready](/data1/compactfs-client-wait-0lv1uo3u/ready-capture.json)。
- [helper资格与构建](/data1/compactfs-client-wait-0lv1uo3u/qa/qualification.json)、[parser资格](/data1/compactfs-client-wait-0lv1uo3u/qa/parser-qualification-02.json)、[小FUSE解析核查](/data1/compactfs-client-wait-0lv1uo3u/qualification-run/parser-check-01.json)。
- [正式原始四窗](/data1/compactfs-client-wait-0lv1uo3u/capture-run/results.json)：SHA `a1a4be220283f54029c5f5b5d65cf4d262ca46983dac998819703fcfacf36eae`；[外层退出收据](/data1/compactfs-client-wait-0lv1uo3u/capture-outer.json)。
- [离线解析汇总](/data1/compactfs-client-wait-0lv1uo3u/capture-analysis-01/summary.json)：SHA `324237b465989fce1ebaae6431fa45dc31ad50bab77f0cdbcf28eb150a26d700`。
- [V3离线更正与测试](/data1/compactfs-client-wait-0lv1uo3u/capture-analysis-v3-01/receipt.json)保留两份新解析和逐例更正量，原数据未变。
- [独立V3交叉](/data1/compactfs-client-wait-0lv1uo3u/capture-analysis-independent-01/v3-cross-check.json)：SHA `6ed66355ad06f5213db07fd232e454db0d3e388b7a1744df9a2c27a21081d76c`；[原始差异](/data1/compactfs-client-wait-0lv1uo3u/capture-analysis-independent-01/cross-check.json)另存。
- [root完整验证](/data1/compactfs-client-wait-0lv1uo3u/root-capture-check.json)、[独立capture检查](/data1/compactfs-client-wait-0lv1uo3u/qa/capture-independent-01.json)。
