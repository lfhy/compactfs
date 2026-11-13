# 固定树 directRaw 控制：未达门槛（2026-11-13）

外部固定RAM树直接实现RawFileSystem，对照官方NodeFS，12例完成、0错误。P1/P16配对吞吐中位变化为+0.09%/+2.28%，未达到预设筛选门槛；不据此改写产品bridge，也不追加样本。完整12行、全部配对/CPU与冻结引用见[机器报告](metadata-fuse-direct-raw-validation-20261113.json)。

## 条件与结果

官方go-fuse v2.12.1 server/依赖不变，同一ramNode结构、newNode/Getattr/Setattr方法、fuse.Context和每inode锁；directRaw使用静态数组解析identity，布局/编译派发也一起变化，不是单一mutex或context成本对照。共同helper/字段预后验不变，GMAX8/helper8、CPU0–7、十万文件、Entry/Attr TTL1小时、SetAttr wire TTL0。default_permissions、AllowOther=false和mount选项一致；非owner被挂载门禁拒绝不证明DAC细节。

三轮AB/BA/AB、P先后1→16/16→1/1→16；每例至少2秒且两个完整pass。正式670万成功API、0错误，最短2.00555秒，额外SETATTR共2次、原因未知，无修改重放或替换样本。4个smoke仅作功能资格，不与正式数字混合。

| 并发 | stock NodeFS ops/s中位数 | directRaw ops/s中位数 | 三轮配对变化 | 配对中位 |
| --- | ---: | ---: | --- | ---: |
| 1 | 94,549 | 94,710 | +2.30% / +0.09% / -0.42% | +0.09% |
| 16 | 442,557 | 448,755 | +2.28% / +2.96% / +1.08% | +2.28% |

门槛要求至少一个并发的每一轮均提升≥10%、另一并发每轮不低于−3%，且混合观察CPU/op每轮增幅≤10%；本候选未通过。P1混合CPU/op配对变化为−4.21%/−1.13%/−0.97%，P16为−0.77%/+1.63%/+0.0014%。JSON分开保留helper API邻接RUSAGE_SELF与daemon较宽HTTP窗口的CPU和上下文切换；其和不是精确API/syscall CPU，不作单锁瓶颈归因。

## 资格、清理与边界

源码单测/race覆盖引用计数、tiny buffer、稳定cookies、rewind以及plain/PLUS序列化；这不等于实际内核两种opcode逐次观测。静态节点持续保留、不复用NodeID，Lookup/PLUS只对装入回复的项记引用，错误页回滚；正常终值协议错误0、目录FH0。FATTR_FH+0保留stock无文件占位语义，不实现一般regular-file open/FH、动态拓扑或回收。SetAttr使用原Node方法和Caller/Cancel，无效FATTR修改前拒绝。

早期两个编译API字面适配错误只属工具资格，修复后才构建并执行；不把它们计入性能样本或运行故障。6代正式+2代smoke均普通卸载、Serve join后最终报告、进程wait=0，自有PID/socket/mount无残留。25项源/ELF绑定及生产文件/挂载守卫通过，没有修改产品或用户卷。

KernelSettings只报告offered InitIn，不是实测negotiated InitOut。本轮没有数据/payload、完整中断/abort、动态inode回收、产品全回归或同轮XFS；不能据此推导数学上限或所有bridge工作量。两条件均新测，不以[受污染GMAX探索](metadata-fuse-gmax-exploration-20261113.md)作干净分母。

外部根 `/data1/compactfs-direct-raw-3rcn_ozn`；raw SHA `4ba2a94220587c9bd57a45ff31dae27a9fe1ed66f9eb6e41e138acb5c91dfe75`，summary SHA `01acd4cd0c40466cea8fef91e89f5224db5ad77d2be737c29016228b4d3766b4`。原始日志、source freeze、资格及正常清理receipt的SHA见JSON；历史与原始证据不改写。
