# Direct begin lock boundary (2026-11-27)

`direct.begin` 现在在等待持久 WriterLease Acquire 和签票时释放 namespace 状态锁，无关 inode 可以继续服务。真实三对写入诊断没有整体吞吐收益：c1 中位数111.419→110.522 ops/s（−0.81%），c8 136.452→137.072（+0.45%）。正式旧/current 性能差距仍未关闭。

## 实现和确认边界

- [direct_begin_operation.go](../fs/cluster/files/direct_begin_operation.go) 在短锁中预占本机 pending owner、MaxPlans、cleanup permit 和 mutation pin。snapshot 仅持文件锁；捕获独立 entry 和 inode 后，Acquire、placement 解析和签票均不持状态/文件锁。
- pending 不被 TTL 回收，只能由创建请求结束，不增加真实 handle refs；它拥有本机资源，真实分布式 Lease/Fencing 及最终 native admission/CAS 保持。active leases 与 pending 共用 MaxPlans，旧 append 也计入预算。
- 最终按状态锁→文件 TryLock 重获，复核原 session principal/epoch/closing、handle/file/cache identity、retiring、pending owner、writeEpoch、context 和期限。状态锁内不重新 snapshot/native I/O，只有成功安装 lease 才推进 writeEpoch。
- 失败或迟到 record 交给原有精确异步清理；mutation pin 在安装或清理移交后结束。移交不代表持久 Release 完成。Quiesce 排空已准入 owner；Close 仍先取消/join RPC，再封 cleanup queue、建立 release waiter。
- [server.go](../fs/cluster/files/server.go) 中其余旧 direct 请求在 pending.done 上锁外等待，append 冲突仍 EAGAIN。未执行 HTTP PUT 在两个原状态门禁上锁外等 pending，唤醒再 Gate/完整计划校验；Gate 拒绝保持503，已完成 ACK 优先重放，WriteAt 只执行一次。失败 begin 保留旧 HTTP epoch/计划，同次等待请求可继续；成功 begin 拒绝旧未完成计划。
- 客户端取消可以先返回未知结果，不能据此承诺服务端未执行。受控取消用例先确认实际服务端 ctx.Done，再放行迟到结果并验证清理。

三个生产 Go 文件、两份新测试和一份旧测试调度适配；没有新增公开/分布式接口、wire、CLI/TOML、依赖或卷格式。FUSE/Afero/NBD 经原 core/files 链使用，真实 Sync、quorum、RF3 和持久租约检查保持。

## 测试与保留的失败

12 个新增顶层用例覆盖阻塞 snapshot/Acquire/读签票时无关 GetAttr、同 inode 旧窗口 waiter、预算和精确 cleanup、panic、取消/过期、文件和会话关闭、Quiesce、Close 迟到 Acquire，以及真实签名 HTTP 的两门禁、503、取消和丢 ACK 重放。调度夹具使用本地 bbolt、三 HTTP Data memory backend 和受控 Lease/signer；它们不是持久共识或磁盘 Data 资格。真实产品门禁单独列在下表。

654 份旧测试没有删除，唯一修改 [transfer_fence_order_test.go](../fs/cluster/files/transfer_fence_order_test.go)：移除“状态锁连续占用10ms”这一旧实现要求，保留 HTTP 先获文件、lease 不早回、成功 ACK、abort 和原25B读回，增加真实完整 entry 的 Version/Size/Ref 与384B全部读回。`CreateData` 最后参数是初始大小，原 `0600` 即384；25B覆盖前缀后359B零尾合法。

全部14轮原件保留：初始 unsupported admission/renew 夹具、错签票 hook、客户端与服务端取消时序、旧锁断言、GetAttr不含chunks及错误25B完整内容假设的失败均修正后重测。NewSecret两返回值、panic解锁和HTTP Gate默认空200在首次Go前审出。最终包测试19.899s、focused race13.907s通过；切回旧 begin 路由负控8.626s精确阻塞失败，恢复真实v3缺503代码的两phase负控4.728s均为200≠503。

| 最终门禁 | 秒 | 结果 |
| --- | ---: | --- |
| affected files | 19.892 | PASS |
| go test ./... | 31.042 | 54包PASS / 45cached |
| 八包 race | 54.076 | PASS |
| go vet ./... | 1.011 | PASS |
| go build -trimpath -o bin/compactfs . | 2.617 | PASS |
| 三weighted Meta/三RF3普通 / 实际race | 13.276 / 37.515 | PASS |
| 三Hashi Meta/三RF3 netns普通 / 实际race | 20.896 / 28.419 | PASS，非SKIP |

正常 CGO=0/GOWORK=off，race CGO=1；root source/module 1376项、去测试生产投影720项（均含module文件），canonical排除nested module后1374/718；每轮Go输入不变。root构建按原命令含base+modified VCS信息，产品/AB使用buildvcs=false+trimpath。产品410份证据重核，原snapshot/隔离/多数派丢失/paused writer/native admission/恢复与自有资源清理均通过。

## 三对预声明写入诊断

base为31e6a80，同基线仅候选叠加三个生产Go；顺序base1/candidate1/base2/candidate2/base3/candidate3。每case fresh三Meta（weight1/1/1、priority100/80/60）、单Auth1/100、三RF3 Data和Gateway，400×c1再400×c8，256B raw、固定最大1MiB chunk、逐次CreateData→WriteAt→Sync(true)→Close，GOMAXPROCS=2/GOGC=200。缓存不清，用户负载保留，worker窗口无其他task-owned Go/test/product；所有数据在disk4隔离目录。

| case | c1 ops/s | c8 ops/s |
| --- | ---: | ---: |
| base1 | 111.419 | 135.760 |
| candidate1 | 109.830 | 136.664 |
| base2 | 111.267 | 136.452 |
| candidate2 | 110.522 | 137.072 |
| base3 | 112.268 | 137.866 |
| candidate3 | 111.020 | 139.493 |

A/B base/candidate输入1373/1374，候选保留baseline tests；main/product有两份新test和一份更新旧test，因此全部输入图不同。只有候选生产投影和纯Go ELF与产品一致，producer/SDK/ELF及12个前后guard均绑定。吞吐分母为worker计时区间union，setup/build/cleanup的case总wall不是分母。

4800 measured + 5184 setup=9984条、0失败、156完整读回。首轮独立1553检查/933 artifacts PASS、无重跑，root再重哈933并复算中位数；每Data最终1600 paths，六case共28800物理文件，三份逐路径字节相同，进程/端口/进程组/mount引用清理为空。3对共享宿主只作诊断，c1下降/c8微增不证明整体或稳定收益。历史stage未保留全路径清单，最终RF3读回不证明逐ACK receipt或全部mapping；SDK flags来自绑定producer源码，不是新增独立exec transcript。根补核的tests字典KeyError与padded-ok行解析初稿0/0计数均保留，修订后54/45，不是产品测试失败。

## 部署和剩余项

没有配置或格式切换，沿现有Meta滚动维护/停流fence流程构建部署；本轮未push或部署。append/publish_commit长路径、真正多命令group commit、全局generic/HTTP/background与dirty/staging/history/orphan退役、完整HashiCorp/native WAL rollout、RAID/EC在线故障和重建中写入、跨物理机和物理掉电均未完成。单位夹具、loopback/netns或SIGKILL不替代这些资格。

[完整机器结果](direct-begin-lock-boundary-20261127.json)保存命令、日志SHA、各轮与局限。私有证据根 `/srv/compactfs-xfs/disk4/cpfs-direct-begin-lock-20261127.kism5kux`，索引155 references，SHA `02e6558e7862e350336b0b1022bca7d5fb825a99f38765833f794a8ba13d2f63`；嵌套933/410不作无重复总数相加。未触碰/data1、用户服务或另一Authority worktree。
