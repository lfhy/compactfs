# Unlink 预编码准备阶段与真实挂载对照（2026-11-13）

候选在准备微基准中从336 B/5次分配降到240 B/3次，但18个真实挂载/XFS样本未通过
预定逐轮收益门槛。停止此轴，产品源码、默认构建和部署均未改变；整体XFS目标未完成。
所有逐行数值、源/ELF及原始记录SHA见[JSON](metadata-unlink-preparation-validation-20261113.json)。

## 候选与微基准

基线为干净b7a631d；测量时主线2220a6f只比它多文档。候选是外部修改worktree加
冻结补丁461b873c…，不是干净发布版。只对末链接、不保留孤儿且没有chunks/xattrs的删除，
在通用容器分配前预编码父属性和一个24+name长度的key缓冲；单回调依旧执行
Delete inode→Put parent→Delete dentry，其余形状保留通用处理，共用原RAM发布尾部。
队列、回调重试、取消、WAL、同步、epoch/prefence及完整性检查不变。

固定CPU0–7/GOMAXPROCS8/default Go1.26、CGO0/GOWORKoff，6个独立进程、每轮32768次，
顺序AB/BA/AB；Memory backing、模拟延迟准入，计时后实际提交并完整比对状态。

| 配对 | 原实现ns/op | 候选ns/op | 原实现B/allocs | 候选B/allocs |
| --- | ---: | ---: | --- | --- |
| 1 | 1765 | 1574 | 336 / 5 | 240 / 3 |
| 2 | 1761 | 1554 | 336 / 5 | 240 / 3 |
| 3 | 1731 | 1516 | 336 / 5 | 240 / 3 |

准备阶段字节数下降28.57%，时间配对比中位0.882453（下降11.75%），通过微筛。
基线的key在回调执行时、计时外构造，候选移到准备计时内；N个回调一直保留到计时后。
该结果只说明准备/模拟准入，不能称完整事务净分配或在线GC、生产队列、WAL、FUSE提速。

## 完整回归与资格

受影响fs/meta测试677叶通过（新增27叶），三引擎覆盖正常/回退/重开、逐操作回滚和取消、
拒绝准入，以及延迟重复回调、名字复用和父属性后续变化下的独立所有权。
候选全仓普通测试2120叶、27个可选skip、50包通过；7包race为1280叶、25skip。
vet、纯Go产品构建及普通/race FUSE测试ELF构建均通过。PASS事件含父组，与叶数分开。

第一次普通全仓执行失败：测试TMPDIR前缀过长，两处Unix socket超长而bind EINVAL，
分别为cmd/blk的TestBlockServeRestartAndExclusiveOwner、codec/cluster的
TestExistingWorkerCanServeCompute。原exit1日志保留；仅改为新自有短TMPDIR，
两路径为81/79字节，第二次完整普通测试exit0。成功的race和微基准未重跑，源码未改。
短TMPDIR因仍有自有测试文件而保留，未递归删除；它与活跃PID/socket/mount清理分开。

随后普通/race各运行同一9项真实FUSE集合，每组102实际叶，零skip/失败，
parent晚wire负控INCONCLUSIVE均0。覆盖缓存时序、属性flush失败、打开后unlink、mmap、
真实取消及write-through失败；取消测试有意强卸载自己的挂载，不称全部普通卸载或完整xfstests。
四个短CLI资格卷各32768次删除，131072次全部成功；真实目录fsync、完整基集/缺失核对、
四次新进程无reseed重开与八代普通关闭均通过。短资格不混入正式性能分母。

## 固定18样本与全部配对

pve30/Xeon Gold6336Y，Linux6.12.0-211.73.1.el10_2.x86_64，/data1位于单NVMe XFS。
两产品同default Go1.26/CGO0/trimpath，CPU0–7/GOMAXPROCS8；affinity不表示独占CPU。
native采用raw/4MiB、worker/readworker各4、readcache32MiB、writequeue32、backend sync、
独占元数据缓存1小时、default_permissions/noatime/default PLUS/cached-write-through，
无writeback/history/staging/备份。原helper8f2394…始终不变，仅helper设asyncpreemptoff=1。

每行独立新native卷或XFS自有目录：10万稳定空文件基集，加30万新空文件，完整预检、
目录同步后每名字只unlink一次。P1三轮ABX/BXA/XAB，P16三轮XBA/AXB/BAX。
API时钟含原helper worker放行到join；后续目录fsync、完整核对和重开独立执行。
普通native修改仍按原异步准入发布RAM，不逐文件fsync。XFS仅使用现有/data1挂载上的
新目录，没有重挂/格式化宿主XFS；另起helper完整验证不能称remount或断电恢复。

预先要求一个并发度的三对吞吐均≥+3%，另一并发度每对回退≤3%；每并发度的
mixed CPU/op三对比率中位增幅≤5%，且全部正确性与资源守卫通过。失败不补样或调参。

| 并发 | 轮 | 旧实现次/s | 候选次/s | XFS次/s | 候选/旧变化 |
| --- | --- | ---: | ---: | ---: | ---: |
| P1 | 1 | 34325.94 | 34328.72 | 90297.24 | +0.0081% |
| P1 | 2 | 34057.49 | 33587.66 | 91535.43 | -1.3795% |
| P1 | 3 | 33673.61 | 34483.63 | 92476.73 | +2.4055% |
| P16 | 1 | 29394.96 | 30472.97 | 61640.12 | +3.6673% |
| P16 | 2 | 29939.44 | 29944.18 | 63496.74 | +0.0158% |
| P16 | 3 | 27826.70 | 29681.34 | 64272.42 | +6.6650% |

P1配对中位+0.0081%，P16+3.6673%；但P16第二对仅+0.0158%，两并发度均未满足
三对全部≥3%，吞吐门槛失败。CPU/op配对中位为P1+0.5631%、P16+0.0921%，CPU门槛通过，
不能代替失败的吞吐门槛。组中位数之比和配对比率中位数不同，未混用。

同round的XFS/候选比率中位为P1 **2.68176×**、P16 **2.12050×**；
XFS/保留基线则为2.68767×/2.12084×。该差距针对本轮空文件单次删除，不泛化其他工作负载。
native CPU为daemon进程ticks差加helper rusage差；XFS没有daemon，只计helper CPU。
两者均不含之后终端同步/排空，不是完整持久化CPU成本。VmHWM在卸载前观察整代，
包括准备、API、同步和校验，不是API heap或到退出的完整峰值，全部范围保留在JSON中。

18行共540万次成功、零错误，最短API3.244059468秒，无短窗。12个native主代和12个
新进程重开代均普通umount/stockWait/进程wait0，六个XFS新helper验证通过；
150对utility日志、1195个绑定文件另加2个生产文件全部核对，helper SID/PID/socket/mount
终值清空。CLI没有显式ServeDone探针，生产卷、二进制、配置、内核/sysctl/设备未改。

原始结果位于`/data1/compactfs-unlink-prepared-Q9XPW4zi/cli/formal-run/results.json`，SHA
`35b5f1b673aa8fe63d6fb2d2e6e6abf36a5c921d4e126952610de79e0cc8c24a`。
两份独立核算同意不采用，源补丁、原失败、全部资格/测量和SHA保留在配对JSON的外部引用。

下一步补当前版本的完整读侧对照：热点、100k宽集warm stat、Names/Info目录；
首次访问另定义唯一覆盖、独立预检与冷热口径。新FUSE挂载和XFS目录重开不是同一冷态，
不直接给cold比值，不用旧版本数据或零RPC热命中称整体目标达标。
