# Multi-Writer 同步调用真实等待诊断

本轮测到了同步调用的实际次数和区间，尚未定位整个写入差距，也未提交新的提速实现。原 SDK 8000 次新文件写和 8000 次完整读回均零失败，2,048,000 字节校验一致；严格测窗和清理检查通过。

源码比较点为干净 `9f48546`，1381 个完整 Go/module 输入、720 个生产输入；map `c14d7e2192f5925bff2e3fc1332bbb49b68e13072d608c79def8cb83ef3c7723`。实际预构建 server ELF `e8048dd7…0ca3` 的 embedded revision 为 `a71f409`、modified=true，来自提交前完整门禁；不声称编自干净 9f。SDK 为原 D 冻结的未插桩 binary `18600ff9…b521`，未重新编译。

原流程为 CreateData+WriteAt+Sync(true)+Close，8000×256B raw、1MiB 最大 chunk、backend 确认。三等权 Meta 1/1/1、priority100/80/60，三 RF3 Data、一个 Auth、一个 Gateway；GOMAXPROCS2/GOGC200、保留缓存与宿主负载。只追踪本次 owned 三 Meta 和 Data1 的全部线程，`strace -ff -ttt -T -yy -e trace=fsync,fdatasync`，公共窗严格 20 秒。

公共窗及 attach/detach 全包络严格包含于原 SDK 实际 measure_start/finish，采用 1µs 时间戳舍入余量，仅完整落窗调用入表。窗前后实际 leader 均为 Meta2/term1；这不是全窗连续 leader 证明。窗内未额外发 status/quorum 请求。

| 目标 | fdatasync | fsync | 调用区间并集（秒） |
| --- | ---: | ---: | ---: |
| meta-1 | 48818 | 11 | 2.419542 |
| meta-2 | 38896 | 11 | 1.486792 |
| meta-3 | 48816 | 11 | 2.494154 |
| data-1 | 2480 | 4963 | 0.388840 |

表中并集是该目标观测到的 syscall 区间集合，不能把四目标相加当全链路等待；`-T` 含内核、调度及 ptrace 开销，并非设备纯延迟。解析到的完整窗内调用均返回 0。Meta2 的 Authority/weighted-Raft 调用分别 19875/12419 次、累计 0.846656/0.449891 秒；累计时间仍有重叠，不能当因果份额。

完整窗外调用分别 518/236/176/6 次，原件不补入；897 条 SIGURG 通知和 Meta3 一条窗后 detach partial 单独保留，不猜测其时长。Data1 五类路径、每 Meta 四类 DB 的计数及累计时间见[机器报告](multiwriter-sync-wait-diagnostic-20261127.json)。

内核 sched_schedstats/task_delayacct 均为 0，本任务未改宿主开关。相应等待计数不可用，不能解释为零等待；线程 state/wchan 只是观测，不能当 Go RPC/FSM 等待份额。其他两 Data 未 trace，整个客户端/网络/多数派链条仍未被本轮定位。

首轮 v1 诊断真实 FAIL：8000 写零失败，但 0 trace、0 完整读回、未执行 RF3 checkpoint。原因是私有 driver 漏了原 `--pprof` 阶段事件开关；原 producer 只有该开关打开才发 marker。v1 原件和 8000 数据保留。新 v2 精确只改两行：补该原开关、改输出 run-v2；增加六个 owned loopback 诊断 listener，零 CPU profile 请求，producer/SDK/capture 代码不改。真实参数解析、原门禁 mock、预检后才执行一次 v2，无重跑。

RF3 checkpoint 每 Data 新增 16000 个路径，三副本内容相关；不升级为逐 ACK 持久回执或完整映射覆盖。runner 报告 74 个 owned 进程（含 66 writer）停完；独立核对八 server PID/进程组、14 个应用/诊断端口、四 tracer detach/wait 和工作根 mount 引用为空。42 份 raw 采集文件重新核 SHA，完整源码、ELF、SDK、工具未变。

独立只读复审确认窗口、实际写读、代表 trace、区间并集、窗外 partial 与清理范围，无诊断范围阻断。所有数据位于 disk4 隔离目录，无 `/data1` 写入或用户服务停机；执行中零 Go/build，普通产品二进制为 CGO0/GOWORKoff。

不能把 20 秒调用数除以全 8000 写入数，也不能由 Data 调用数推断窗内文件数；本轮没有证明或推翻历史 source-only 的 31 sync/file 等值。单宿主、探针开销和不同指标不组成正式旧新对比、稳定提速、跨机或物理掉电资格。性能差距、真正 group commit 与原 Multi-Writer OPEN 项保持。

下一步在原确认/格式下处理实际串行命令边界：评估已有 v2 revoke 能表达的 cleanup cohort，把等待 Authority gate 期间积压的选择移至 prepare，先验证 deadline/permit/Close/未知结果所有权，再预声明真实 A/B。当前仅选点，不称该能力已实现或有收益。

提交前 full/vet/pure build 已完成，均 exit0；完整1381输入/c14逐次不变，实际命令/耗时与原件绑定见机器报告。
