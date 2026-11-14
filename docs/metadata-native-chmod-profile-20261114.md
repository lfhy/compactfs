# 当前 native chmod CPU 与分配诊断（2026-11-14）

采用 CREATE 统一时钟后的同一运行时完成六个固定窗口、38400000次 chmod，全部确认成功、0错误、12普通代完整重开。**没有新的运行时优化或XFS对照，整体XFS目标仍未达到。** 本轮定位到可选时间字段的无用分配，作为下一步待验证候选；不能由profile占比推算吞吐收益。

全部窗口、每pass时长、CPU观察分量、源码/ELF、输入与收据SHA见[JSON](metadata-native-chmod-profile-20261114.json)。上一步已采用的优化见[CREATE统一时钟](metadata-getattr-clock-validation-20261114.md)。

## 工作负载与边界

当前源码 `de692cf74cfc396b43556fabdd3af5d8150ccef0`；产品ELF仍为逐字重建的 `f217eae37d810d26b8a4ee5d456031337010d8715fb3e66cebaac855335f78e2`，无内嵌VCS字段，以干净HEAD、385运行时输入及构建收据绑定。机器仍为现有Linux6.12/Xeon Gold6336Y，`/data1` NVMe/XFS；不换内核、机器，不动生产挂载。

native、raw/4MiB、worker4/read-worker4、32MiB读缓存、queue32、backend同步；history/staging/writeback/metadata-backup关闭，本地cached/write-through、长元数据缓存开启、默认PLUS。所有client/daemon CPU0–7、GOMAXPROCS=8，默认GC；仅独立helper/seed设 `GODEBUG=asyncpreemptoff=1`，daemon及stat CLI保留默认设置。产品纯Go、GOWORK=off。

每例独立新卷先创建一个目录中的100000个0644空文件。完整成员和normal/FORCE_SYNC/all-field摘要预检后，P1或P16逐轮交替0600/0644，固定64个完整pass，共6400000次直接 `syscall.Chmod` 调用。每文件/pass一次调用，无工具层修改重试，未独立追踪内核级执行次数。全部模式与并发都在小验证前固定相同N/pass，不因rate调整。没有活动DataFile/数据写入，不能外推有脏写、history/staging或同inode竞争。

worker先park，preflight/observer和可选collector边界在API之外；计时含完整pass调度、chmod及join。seed和结束分别fsync子目录、wide、挂载根共3目录；完整字段/摘要重验、普通卸载和新进程同卷无reseed重开均在API外，不将API返回当持久吞吐。CPU/alloc使用不同新卷，off→cpu→alloc固定顺序，每种只有一例，不据此估计稳定采样开销。

## 原失败与新cohort

首个默认helper运行时cohort在P1第二pass记录一次真实EINTR：200000次尝试、199999确认成功、1 mutation error；helper总errors=2另含验证失败，不是两次EINTR。实际退出1后停止，余下五例没有运行；原计数和原日志保留，没有重放、补采或伪装完整校验。该失败只完成一个普通关闭代，未执行terminal sync或fresh verify，不能说无元数据效果。

源码支持“Go SIGURG可能触发FUSE_INTERRUPT，取消接受前的请求后得到显式EINTR”的路径；原运行没有对应信号/协议关联，**原因仍未证实**。SA_RESTART只处理restart结果，不能保证重启显式EINTR；Linux主源见[FUSE请求等待](https://github.com/torvalds/linux/blob/v6.12/fs/fuse/dev.c#L421)与[x86信号重启](https://github.com/torvalds/linux/blob/v6.12/arch/x86/kernel/signal.c#L263)。[源码复核收据](/data1/compactfs-chmod-current-0n2UE2tM/qa/eintr-source-review.json)绑定Go/go-fuse/core路径，不将新cohort成功追认为原失败根因修复。

新独立根 `/data1/compactfs-chmod-p2-rxvwkvy7` 只改变helper/seed运行时控制，沿用此前共同基准的asyncpreemptoff设置；daemon默认、Go源码/两个helper ELF及原100k×64负载保持相同。runner同时修正非零measure在报错前先发布计数；新增两项环境分离/失败计数保留mock，原18项保留，共20项实际通过。原Go普通/race各22叶、vet/build成功资格因三Go源码及ELF逐字相同而明确复用，没有称新执行。新六窗小验证3072次chmod、12普通代、875项独立检查通过，之后才开始本轮。

## 全部六窗与观察CPU

| 并发 | 模式 | API秒 | 操作/秒 | helper CPU秒 | daemon CPU秒 |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | off | 90.414011980 | 70785.488 | 21.259629 | 108.79 |
| 1 | cpu | 92.884838282 | 68902.526 | 21.608807 | 104.08 |
| 1 | alloc | 92.276640525 | 69356.665 | 21.485548 | 101.52 |
| 16 | off | 28.714803946 | 222881.550 | 33.899443 | 84.66 |
| 16 | cpu | 28.721759447 | 222827.575 | 33.786419 | 84.78 |
| 16 | alloc | 28.802334724 | 222204.209 | 33.634230 | 84.20 |

CPU为邻接观察：helper RUSAGE_SELF，daemon全进程/proc ticks，包含observer、profile/GC及异步尾部，不能当精确API CPU或相加为墙钟。六类fuse_metadata计数GETATTR/LOOKUP/GETXATTR/OPENDIR/READDIR/PLUS增量均0；**这些计数不含SETATTR，不能说没有FUSE请求**。

CPU profile仅声明约8秒builder窗，与P1/P16 API分别重叠7.800215037/7.800808910秒，前置约0.19995秒。它不是采样启动/停止ACK，只覆盖长API的一部分，不能裁剪aggregate样本当纯API。实际加权CPU样本为P1的843个/8.43 CPU秒，P16的2312个/23.12 CPU秒；protobuf Sample记录454/864是不同分母。P1 `Namespace.GetChunk` cum200ms/2.37%，`core.SetAttr` cum1.65s、`Namespace.UpdateAttributes` cum1.32s、native.prepare720ms、gcBgMarkWorker950ms；parent/child累积互相重叠，不相加或直接换算可省墙钟。P16 syscall flat合7.65 CPU秒也不表示阻塞等待时间。

heap前后各一次 `?gc=1&debug=0`，四份protobuf period均524288，helper与独立解析一致。精确求和的是**采样估计值**：

| 并发 | alloc_space净差/字节 | alloc_objects净差 | inuse_space净差/字节 | inuse_objects净差 |
| --- | ---: | ---: | ---: | ---: |
| 1 | 11257523696 | 213994392 | −9768367 | −42272 |
| 16 | 8668462813 | 167992965 | 6974106 | 36284 |

alloc和inuse含义不同，负项保留；GC不排空native队列，profile编码/HTTP/observer及background可进入差分，后到尾部可能遗漏，不是原子API总量或实际逐操作计数。`pprof -diff_base` 本轮top/list百分比使用before基数作分母，因此可超过100%；归因份额须按signed raw after-before总量重算，不能照抄该百分比。

## 下一步：只在有效字段分支内创建取址副本

纯mode chmod的 `Node.Setattr` 行级采样仍归因到GetMTime/GetATime的if-init临时变量：

| 并发 | MTime行字节/对象 | ATime行字节/对象 | 合计字节/对象 |
| --- | ---: | ---: | ---: |
| 1 | 162533000 / 6772208 | 145231100 / 6051295 | 307764100 / 12823503 |
| 16 | 160960100 / 6706670 | 157290000 / 6553750 | 318250100 / 13260420 |

当前写法在if初始化中声明随后可能取址的value，字段不存在时仍有逃逸分配。两个time行的份额是P1/P16总采样alloc字节约2.73%/3.67%，不是吞吐可提升比例。mode/GID也有归因；UID没有独立样本不代表真实零分配。

下一候选把取址的副本声明移入ok=true分支，getter返回值不取址，保留公共AttrUpdate接口、字段缺省nil、权限/errno顺序、NOW共用同一次取时，以及core flush/gate、缓存版本通知和入队边界。未实施或验证收益；先用共同callback基准测实际分配及完整字段控制，再做同边界真实FUSE对照。不重用先前已拒的R+256/global修改锁、early-owner/lastPut或WAL帧合并作为本轮候选。

## 完整性与证据

新d6独立910项、0 mismatch；426输入绑定，42命令/84 stdout-stderr日志SHA、12普通umount+stockWait+processwait0代、全部fresh字段/摘要通过。自有PID/SID/socket/mount清空；生产二进制、配置及 `/cpfs`、`/mnt/model` 原始挂载行未变。不是显式ServeDone、掉电恢复、完整xfstests或新的XFS验收。

P1/P16离线pprof分别15/8条进程均退出0，输入/源码SHA不变、分析会话清空。P1首次source_path缺少go-fuse映射导致离线源码显示失败/初始编排退出1，原件保留，-02只修映射，没有更换样本或二进制。独立收据继承的 `api_seconds_qualification_only` 字段标签实际已核本轮diagnostic秒数，本JSON规范化为api_seconds；profile.samples为protobuf记录数，不作CPU权重分母。

- [原失败独立核验](/data1/compactfs-chmod-current-0n2UE2tM/qa/diagnostic-failure-independent.json)：469项，保留原退出1。
- [新q资格](/data1/compactfs-chmod-p2-rxvwkvy7/qa/qualification-independent.json)：875项；[d独立终态](/data1/compactfs-chmod-p2-rxvwkvy7/qa/diagnostic-independent.json)：910项，SHA `292e1df8231c8217e958f91e2508f154911c351074d4d2884ae76ae7631754b9`。
- [实际d退出](/data1/compactfs-chmod-p2-rxvwkvy7/qa/diagnostic-actual-exit.json)：exec3934真实terminal0，outerPID1314907缺席。
- [P1分析](/data1/compactfs-chmod-p2-rxvwkvy7/analysis/P1/summary.json)：SHA `b3cb87f42596c6a94703bcebbe9d02d013e83549845affdf4574d269a03b5d05`；[P16分析](/data1/compactfs-chmod-p2-rxvwkvy7/analysis/P16/final-summary.json)：SHA `4d6b3901a8dfadd521c0c7547f9b148398b01567471fe8149787ffdc070dd6d8`。
