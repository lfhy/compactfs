# Files 状态锁唤醒筛选：未采纳（2026-11-27）

每Server通知式状态锁候选未采纳。三对真实A/B的c1中位110.409→108.027 ops/s（−2.16%），c8 137.928→136.378（−1.12%）；预先声明的c8至少+5%、至少2/3配对正向、c1回退不超过3%的采纳条件未满足。不能把确定性局部唤醒测试通过写成吞吐修复。主树保留原`sync.Mutex`及可取消1ms轮询，不合入此候选。

## 来源与真实等待诊断

基线cc1eb56bb2c0076ac845163225fb78551e26c5d7。全部数据在disk4隔离目录，无/data1操作。W诊断从clean基线archive重建纯Go ELF dd9b7e615c059ffef43ba86360274781f7acdc4e4a435825f0f8ea5bf7e6c5ef。实际3Meta权重1/1/1、priority100/80/60，单Auth、3RF3 Data、Gateway，同宿主loopback；256B raw、最大fixed chunk1MiB，每次CreateData→WriteAt→Sync(true)→Close，GOMAXPROCS2/GOGC200。

私有SDK仅记录每次已有op的start/finish并写一次首完成marker，writeNew函数字节不变；额外成本使它属于有扰动诊断。c1/c8各3000成功，0失败，75/80完整抽样回读。4份5s execution trace的完整HTTP外包络均落在所有worker测量交集，包络中c1/c8分别完成546/666次（完全包含545/658），不冒充精确runtime trace首末事件计数。目标Meta仅为启动时选出的leader，未连续采样全窗身份。

c8 Files.lockContext累计16.26283s、Authority.acquire13.95109s；c1过滤Files.lockContext没有已完成阻塞样本。Fdatasync累计c1 542.62ms、c8 795.27ms。并发goroutine与调用栈会重叠，这些总量不是5s墙钟占比、轮询的因果延迟比例或每操作延迟。已有Q/T严格窗口INCOMPLETE不因此改写；本次另立新证据。

W独立首审36,281项检查、188项证据绑定：6000payload全部按原生成规则独立重建，最终三根各12000路径、合计36000文件逐SHA一致；6000成功/0失败/155回读与36+6离线转换命令全0通过。当前14端口、目标ELF/8已知server PGID、mount/socket无残留；9个writer历史PID未单列保留，不能补称17个历史身份逐项已验。

## 未采纳实现及正确性筛选

候选只在Server.mu引入零值可用的Once+单token channel，Lock/TryLock/Unlock与可取消等待共同拥有原本机状态表；helper仅对该锁分派，原file/transfer/session-close mutex轮询函数体与基线逐字节相同（SHA a878f23ab652c7f8ae1376d7288d3649c8643aedcb3ae2c3a3eac1dcec7ad37f）。取消与授锁竞争时必须归还token；Close只改两处状态获取，未改变RPC join→cleanup seal→Wait、native Sync/quorum/RF3/fencing。不是分布式一致性或持久化保证。

含3份production Go源码的补丁SHA 7f787cefbf6eccceb797aaf3db62ffb853443f8e6bc02577cb3600f83d02309f；2份新测试及656份旧测试全部保留，未修改旧测试。最终完整Go/module map1379项，production投影721项，均包含嵌套module文件，不能叫721个production Go文件。

确定性synctest在不推进虚拟时间的情况下验证Unlock唤醒，取消前/等待中/授token后、500次cancel/unlock竞争、2400次混合互斥和真实认证RPC取消/关闭重试覆盖局部边界。仅撤helper分派的旧轮询负控精确失败，target测试与最终源码相同；该轮非target RPC测试随后增强了实际阻塞观测，不能说整个负控源码等于最终仅一处差异。仅撤授token后取消检查的另一负控也精确失败，其余Go与最终相同。两次原件恢复后最终普通与race通过；Close第二次状态获取取消切口未新增专项case。

主树临时整合候选时，受影响包、全仓54包（46cached）、8包race、vet与要求的trimpath构建全部通过，1379输入前后不变。真实产品weighted普通/race 12.984/38.147s，Hashi netns普通/实际race 17.081/29.049s全部非SKIP通过并清理，409项产品证据绑定。这些是候选正确性筛选，不表示已采纳、性能提升、跨物理机或掉电资格。

## 预声明三对实跑

| case | c1 ops/s | c8 ops/s |
|---|---:|---:|
| base1 |104.629|137.928|
| candidate1 |112.774|138.675|
| base2 |112.833|130.927|
| candidate2 |108.027|136.378|
| base3 |110.409|140.206|
| candidate3 |103.668|128.388|

每case新建真实集群，c1/c8各400次完整256B raw写，原每次Sync/RF3/quorum/durable lease保持；顺序base1/candidate1/base2/candidate2/base3/candidate3，缓存未drop、用户负载保留，全部task-owned Go/test/product门禁在计时前结束。A/B使用原SDK，无诊断插桩。base/candidate Go/module map1376/1377项，production720/721；candidate保留baseline tests，未带两份新测试，因此只有production投影及纯Go ELF与产品门禁一致，不能称完整source map相同。12次source/ELF/actual producer/冻结文件guard均通过。

c8三对变化+0.54%、+4.16%、−8.43%；中位结果未满足预声明采纳条件。三样本、共享宿主无置信区间，不宣称稳定回退或稳定提升。独立首审1553项检查、933项证据、4800 measured+5184 setup=9984操作记录、0失败、156抽样完整回读、最终28800 RF3物理文件均通过；首审未重跑/修改。资格PASS不改变不采纳结论。

回退后原基线1376项Go/module输入与最初clean cc1逐项相同；再次 `CGO_ENABLED=0 GOWORK=off go test ./...`、`go vet ./...`、`go build -trimpath -o bin/compactfs .` 全部通过。候选根构建与回退后的基线构建分别归档，不能冒称未来文档提交的clean ELF。

完整机器可读数据和证据index见[JSON](files-state-wakeup-screen-20261127.json)。index包含209项顶层绑定，并链接W/产品/A-B三个嵌套证据集合；它们重叠，不能相加作为唯一文件数。原root预检漏go_root、元数据探测schema错误及静态准备缺schema均保留；均未重跑真实负载或改变门槛。

## 当前代码与下一步

候选保存在disk4隔离源码与完整补丁，主树回到原锁实现。继续拆direct.publish_commit持namespace状态锁跨Store.Publish/native mapping的长路径：有界owner须保护Prepared、精确lease cleanup和pending预算，旧direct/HTTP等待不能重引入全局convoy；不能直接Unlock后继续借用可被drop的原对象。保持native lease/generation/CAS/expiry与两原事务，另做独立实测。正式旧新差距、真正groupcommit、全局dirty退役、完整rollout、RAID/EC在线故障写、跨物理机与物理掉电继续open。
