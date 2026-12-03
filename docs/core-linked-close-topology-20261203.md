# 已持久 linked 文件 Close 的拓扑锁范围

修复 `File.Close`/`CloseLocal` 对无关 Create 的排他等待：完成原同步后，仍有链接的 inode 只需归还本地 Handle 引用，在已有 `topologyMu` 读锁下完成即可。旧实现无论 inode 是否 orphan 都申请写锁，会等待其他 Create 跨持久元数据 Update 的整个读锁窗口。

本步父提交为 `2aa86101`；[机器摘要](core-linked-close-topology-20261203.json)绑定全部源码、反例、日志与构建结果。没有新增公开或分布式接口、配置、默认值、卷格式或持久化等级。

## 实现和所有权

生产仅修改 [fs/core/orphan.go](../fs/core/orphan.go) 的 `Handle.closeReference`，增加 18 行：取得拓扑读锁，在锁内读取 `Namespace.IsOrphan`；linked 分支持读锁直到 `openMu` 下验证同一 Handle、递减引用、按原 pending/active/jobs 判断移除 idle Handle 并更新计数。`openMu` 仍串行同 inode 的并发 Open。defer 顺序先释放 `openMu` 再释放拓扑读锁。

若已 orphan，引用尚未改变便释放读锁，重新进入原拓扑写锁路径并重新检查 Handle/引用。原 `reapOrphanLocked`、metadata reference、后台任务/staging/history 保留判断、namespace mutation、quota/raw 退休以及失败后的引用恢复完整保留；没有在读锁内执行 reap。

私有调用契约很重要：唯一调用者 `File.close` 先成功完成原 `sync`，并持 `h.opMu` 写锁直至清理结束。普通写回的成功 sync 等待全部 job.done，失败 job 的 h.mu/quota reconcile 清理先于 done；CloseLocal 留下的 raw 后台任务由 stagedFile 拥有。不能把这条路径扩展为未经同步的异步 Release，也不能只凭锁图推断一个不可达的 quota 死锁。本步没有增加 TryLock、全局锁或缓存一致性租约。

core Unlink/rename/remove 的最终 owner 判断和 namespace 发布持拓扑写锁。Close 先完成时，后来的删除观察零 owner；删除先完成时，Close 观察 orphan 后进入原回收。检查不能移到读锁外。远端 native Apply 不受这个本地锁保护；它不是跨进程 owner、共识或 fencing 证明。

## 实际反例与回归

新增 [linked_close_test.go](../fs/core/linked_close_test.go) 在真实 core 写入和 `Sync(true)` 后持有两份 File，使用既有 `notifyUpdateEngine` 将另一 Create 精确挡在实际 Engine.Update 内。该 Create 仍持 topology/quota 读锁，Namespace RAM 锁已释放。测试要求非最后 owner、最后 owner 和幂等 Close 在门禁打开前完成，核对共享 ref/map/count、剩余 owner 完整读回、原 inode 元数据不变，随后释放并 join Create，检查新 inode 的 37B sparse size 和总 quota。每条失败路径先释放门禁再有界 join。

同一新增测试覆盖原生产 `orphan.go` 时编译 exit 0、实际运行 exit 1（2.016212 秒），唯一失败为 `non-final owner linked durable Close waited for unrelated CreateFile admission`。这是本地进展反例，不是吞吐样本。原 ELF、源码 overlay 和日志完整保留。

新增 [linked_close_orphan_order_test.go](../fs/core/linked_close_orphan_order_test.go) 以实际 Unlink 持拓扑写锁等待 openMu，接着实际 Close 等待读锁，再释放 openMu。测试持 orphanMu 阻止后台 reaper，Close 返回后立即要求 orphan/inode 消失、quota/ref/map/count 全部归零，避免后台修复掩盖错误。仅用 Go runtime.Stack 观察既有锁等待，不增加生产 hook；失败先解锁、取消并有界 join，无法 join 时明确报错且不在仍借用资源的操作下关闭底层。

把 IsOrphan 唯一移到 RLock 外的错误变体编译 exit 0、运行 exit 1（0.015705 秒），准确失败为 `Close skipped the orphan published while it waited for topologyMu`。此反例约束新路径的检查窗口，不能称已提交旧实现有这个缺陷。实际修复通过以下 fresh affected 普通/race 全包测试；原 orphan 故障、重试、quota/raw pin、两原生引擎、staging/history、硬链接、并发 owner 和 SIGKILL/reopen 回归都没有删除。

## 验证与限制

所有 1,636 个 Go/模块输入在每条命令前后校验不变；相对父提交 1,633 原输入不变、1 个生产文件修改、2 个新测试。两个负控仅 overlay 同一个生产文件，其他输入一致。普通/全仓/vet/build 使用 `CGO_ENABLED=0 GOWORK=off`，race 使用 CGO=1；短 TMPDIR 为 `/srv/compactfs-xfs/disk2/sp.ggqk5zpa`。

| 命令 | CGO | exit | 秒 |
| --- | ---: | ---: | ---: |
| `go test -count=1 ./fs/core ./fs/cluster/files ./export/...` | 0 | 0 | 112.300876 |
| `go test -race -count=1 ./fs/core ./fs/cluster/files ./export/...` | 1 | 0 | 162.521124 |
| `go test ./...` | 0 | 0 | 111.499742 |
| `go vet ./...` | 0 | 0 | 1.418534 |
| `go build -trimpath -o bin/compactfs .` | 0 | 0 | 3.218795 |

受影响普通/race 显式 `-count=1`；全仓命令允许正常 Go 缓存，不能称每个测试均重新执行。Go1.26.0/module1.25.0，实际源码/hash 和 product build info 见 JSON。新门禁 fixture 使用 MemoryEngine 和 Memory backend，只证明本地生命周期；受影响包保留已有真实 native/Local、网络及进程 SIGKILL/reopen 用例，不增加跨物理机、掉电或完整产品迁移资格。

这是已经同步、linked 文件的局部并发修复。脏文件的原 Sync、orphan 回收、同 inode 操作以及 RWMutex 已排队写者仍可能等待；没有减少 Sync、quorum、RF3 或 Lease/Fencing。没有运行性能矩阵，也没有 ops/s、p99 或整体提速声明。正式当前旧/新性能差距仍 OPEN，上一份 [fused Gate 候选](files-create-prepare-gate-screen-20261203.md)保持未采纳。

原始记录保留于 `/srv/compactfs-xfs/disk2/cpfs-linked-close-20261203-kmrnzb78`，运行数据和 TMP 只在隔离 disk2；不触碰 `/data1`、用户服务或 engine2。下一步使用已有 Meta/Data runtime trace 诊断持久 I/O 关键路径，独立矩阵遵守每次≤1M对象/操作预算。HashiCorp 全成员 product-init/转换证明/release intent/部分授权重试/fenced rollback、RAID/EC 在线重建写入、跨机与物理掉电仍未闭合。
