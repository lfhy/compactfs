# Files QuiesceProof 排队写锁死锁修复

`Files.Quiesce` 持有 namespace 路由读锁，固定当前 namespace 集合并依次安装各服务的 mutation barrier，完成原 flush 后调用 capture。此前 `QuiesceProof` 再次获取同一个 namespace 读锁；如果 `AddNamespace` 或 `Close` 的写锁已排队，RWMutex 的写者优先会阻止这个新读者。capture 等不到 proof，无法返回并释放外层读锁，写者也无法继续。context 取消不能解开这个锁环。

本步保留原 namespace 读锁、各 namespace 的 barrier、flush 与回调顺序。全部固定服务都完成 drain/flush 后，只在实际 capture callback 中发布一个不可变的本地 service 集合；proof 使用这个集合，不再重入 namespace 锁。callback 返回、错误、panic 或取消后，通过 defer 清除该范围，再释放原 mutation barriers。

proof 仍逐项检查 closed、quiescing、recovery 与 mutationOps，保留原错误优先级；最后复验同一 callback 身份与根服务状态。每个回调使用独立身份对象，返回 DTO 的 namespace slice 由调用者独占。此身份是本地生命周期保护，不提供分布式一致性或持久化资格。嵌套子服务保留各自范围；v1 proof 仍列根和排序后的直接子项，没有改成新的递归 wire 格式。

源码位于 [Quiesce](../fs/cluster/files/direct.go)、[proof](../fs/cluster/files/quiesce_proof.go) 和 [Server 的范围所有权](../fs/cluster/files/server.go)。新增 [真实排队写锁回归](../fs/cluster/files/quiesce_proof_namespace_writer_test.go) 与 [范围、失败和释放回归](../fs/cluster/files/quiesce_proof_scope_test.go)。公开 API、proof v1、文件/卷格式、Sync 与确认边界不变，FUSE/Afero/NBD 继续共用原服务。

## 反例与测试范围

新增回归在真实 Quiesce callback 中暂停，启动实际 `AddNamespace` 或 `Close`；外层已持有读锁，此时 `TryRLock` 失败证明写锁确实排队。随后才调用公开 `QuiesceProof`，没有通过 sleep 猜测竞争时序或修改生产锁。固定集合必须只含原 namespace；callback 返回后写者必须完成，下一次 capture 必须看到新增项。

父 `94ffe64c` 的全部 1,717 个 Go/module 输入保持原字节，外加同一新增 writer 测试，旧实现真实失败：先报 proof 死锁，随后 Go test 在 5 秒超时，栈包含嵌套 `RWMutex.RLock`、`QuiesceProof` 和 `AddNamespace` 的 `RWMutex.Lock`。初始未格式化负控和最终 gofmt 后同字节负控分别保留；后者测试 SHA 为 `3564f84e0c7af68437e7c50973a655670d581c9c0f690330b75196d30cbb53bd`，执行命令墙钟 8.175382 秒、退出码 1。这是实际失败反例，不是编译失败。

修复后的最终定向测试在 1,719 个输入上通过，包含两种排队 writer、flush 进行中拒绝、flush 失败不进入 callback、callback error/panic/cancel 的根与子范围清理、DTO 独立、后续新范围，以及原 mutation-borrow/recovery EBUSY 回归。最终定向测试墙钟 3.261555 秒。顺序测试覆盖范围结束与更换；没有另行暂停 proof reader 来资格化跨回调窗口的确定性交错。

## 完整验证

父提交 `94ffe64cfcc7031e0b03437bfdaa4628caabf681`，冻结 1,719 个 Go/module 输入；仅三个生产 Go 文件与两个新增测试文件改变。实际 Go 1.26.0/linux-amd64，go.mod 最低 1.25.0，全部命令 `GOWORK=off`。

| 门禁 | CGO_ENABLED | 退出码 | 墙钟秒数 |
| --- | --- | ---: | ---: |
| affected | 0 | 0 | 108.249095 |
| race | 1 | 0 | 213.494259 |
| repository | 0 | 0 | 114.309127 |
| vet | 0 | 0 | 1.415130 |
| build | 0 | 0 | 3.018804 |

完整普通/race 各执行八包现有测试，并保留新旧 Meta/Auth 四种真实产品流程；工件语义各 148 个叶子、协调器工件恢复各 14 个叶子均零失败、零跳过。五门禁前后全部输入摘要一致。

独立旧审计 464 项、扩展 1008 项均通过，扩展已包含旧检查，不能相加。52 份目标/Data 启动规格、另 8 份 Auth 源 helper 规格、60 个产品端口与另 4 个控制端口重新绑定、16 个外部生命周期命令及 Wait 均复核。36 个协调器保留 8 次阶段返回后精确 SIGKILL 与 28 次正常退出，所有 Wait/读取协程/管道回收。

此次 20 份外层测试 ELF 执行记录对应 16 个唯一归档 SHA。所属路径与显式 PID 检查无残留；8 份源 helper 规格未保留 PID，仍仅由原 Stop/Wait 断言和成功测试退出支持，不补造 PID。构建产品 SHA256 为 `d4a52c4fb87941a25fdbd642ab047e55341ff6ffb4339da2622dc140e7e1901d`，绑定父 HEAD 与本次冻结源码，不授性能资格。

## 未完成项

`QuiesceProof` 仍只证明 mutation barrier 与 flush，不证明所有 session、handle、reference、lease 或后台 cleanup 都已关闭，也不表示 native drain、fresh quorum、source fence 或目标 serving 权限。认证 source capture、显式 weighted membership v2/group ID、完整源产品 owner drain 与 stop/fence 工作流的私有草稿尚未集成或执行，不将其记为本步完成。

started-target fenced rollback、繁忙 Meta 采集、正式当前版本性能、RAID/EC 在线故障重建期间写入、剩余 direct/session 门禁、跨物理机与物理掉电继续 OPEN。仅使用 disk2 隔离目录及同宿主产品测试，不操作 `/data1`、用户服务或 engine2，不运行性能矩阵。

原始源码、失败、日志和 ELF 位于 `/srv/compactfs-xfs/disk2/cpfs-quiesce-proof-20261204-o9bdlk5n`；精确结果见[机器记录](files-quiesce-proof-writer-lock-20261204.json)。
