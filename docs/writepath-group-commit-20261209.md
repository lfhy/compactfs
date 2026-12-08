# 跨 writer proposal group commit（2026-12-09）

## 背景

`docs/writepath-proposal-attribution-20261209.md` 和
`docs/writepath-persistent-tx-attribution-20261209.md` 已证明：整文件写路径的剩余
成本不是 RF3 上传，而是 Authority 的提案串行化。`Authority.acquire` 的 `gate`
是容量 1 的 channel，prepare、Raft 提案、等待本地 Apply 全在同一把 gate 内完成；
并发 writer 因此只能排队，单文件仍是 3 个 proposal / 5 个命令 / 8 个 Authority
事务。K=8 批处理只合并了同一个 caller 的命令，跨 writer 仍然串行。

## 本步实现

`fs/cluster/authority/group_commit.go` 新增可选 capability：

- `Authority.EnableGroupCommit(window, maxCallers)`：仅 weighted 引擎；窗口
  1ns..100ms，caller 上限 2..`MaxTransactBatchEntries`；必须在开始服务前调用。
- collector goroutine 收到第一个 caller 后等待 `window`（或攒满 `maxCallers`），
  把已排队的多个 caller 合并成一个 weighted Raft range。
- `transactBatchMany` 是新的核心：一次 gate、一次状态/cut 检查、一次
  `ProposeBatchInTerm`，但每个 caller 的 `prepare` 仍然独立执行、独立绑定序列、
  独立返回结果。某个 caller 的 prepare 返回确定错误或 ctx 提前结束，只丢弃它自己，
  不影响同组其他 caller 的提案。
- 每个 caller 仍然要等**整个共享 range** 在本地 Apply 完成后才返回；`Result`
  序列号、journal entry、按命令 Apply、Sync 和确认边界全部保持原样。

## 不弱化的边界

1. 每条命令仍然有独立 journal entry、`DomainApplied` 与 Sync；本步没有把
   per-entry durability 合并成一次状态写，也没有减少崩溃前缀的可见性。
2. 同一 caller 的命令在 range 内保持连续且有序；跨 caller 的交错不改变任何单
   caller 的 CAS/lease/namespace 语义。
3. `ErrIndeterminate` 契约不变；被合并的 caller 只要进入提案，就以整个 range 的
   结果为准。
4. 取消语义：仍排队（state 0）的 caller 放弃时可以把请求标为废弃，collector 会
   跳过它并返回确定 `ctx.Err()`；已被 collector 收走或已提案的 caller 只能得到
   `ErrIndeterminate`，与标量路径一致。
5. exact post-commit proof 只能由共享 range 的尾 caller 取得（proof 的严格
   `status.Last == lastSequence` 检查）。其他 caller 得到 nil proof，走原有的
   fresh read + 原生 Sync 回退，不牺牲持久性。
6. collector 队列满时 caller 直接自己走单 caller 提案，这是反压而不是放宽。
   `Close` 先停 collector（已收走的批次仍会完成），再拿 gate，避免关闭后开新提案。

## 测试

`fs/cluster/authority/group_commit_test.go`（真实两 voter weighted RPC fixture、
真实 bbolt、真实 Apply）：

- `TestGroupCommitMergesConcurrentCallersIntoOneRange`：两个并发 caller 合成
  1 个 proposal / 4 条命令，序列连续，两个 domain 都在返回前完成 Apply。
- `TestGroupCommitDropsOnlyTheFailingCaller`：前者 prepare 拒绝，后者仍然提交并
  Apply，拒绝不会传染。
- `TestGroupCommitCancelledCallerNeverPrepares`：排队中的 caller 取消后其 prepare
  从未执行，另一个 caller 正常提交。
- `TestEnableGroupCommitRejectsNonWeightedAuthority`：非 weighted 与非法窗口拒绝。

聚焦 `-count=3` PASS 4.656s，`CGO_ENABLED=1` race PASS 2.818s，authority 全包
PASS 139.435s。

## 实测（2026-12-09，8 并发 writer，真实 fixture）

`fs/cluster/files/whole_file_batch_concurrency_bench_test.go` 新增可选
`CPFS_WHOLEFILE_BENCH_GROUP_COMMIT=1`（可配 `..._GROUP_WINDOW`），在同一个
三 voter fixture（真实 bbolt、三棵 `backend.Local` Data 树）上对同一 leader 打开
coalescer，并报告 `proposals/file`/`entries/file`。数据只写
`/srv/compactfs-xfs/disk4/mw-group-commit-20261209`，fixture 自删。

`writers=8-files=1`、`-benchtime=64x -count=2`：

| lane | files/s | ns/file | proposals/file | entries/file |
|---|---:|---:|---:|---:|
| 基线（无 group commit） | 83.99 / 87.16 | 11.91 / 11.47 ms | 3.006 | 5.006 |
| window=250µs | 79.22 / 80.86 | 12.62 / 12.37 ms | 3.006 | 5.006 |
| window=3ms | 56.29（首轮） | 17.76 ms | 3.006 | 5.006 |

结论（负面，但必须如实记录）：

1. `proposals/file` 在所有 lane 都是 3.006，**没有任何合并**。窗口从 250µs 拉到
   3ms 也一样，只增加延迟。
2. 原因是序列化发生在 Authority 之下：`fs/meta/prepared_create.go` 的
   `Namespace.mutationMu` 从 `BeginPreparedCreate` 一直持有到 create 计划
   Publish/Abort，整段 create+lease Authority range 都在这个全局 namespace
   mutation 里，所以同一时刻最多只有一个 caller 能到达 collector。
3. 即使能合并，收益也很小：每条命令仍有自己的 journal entry、`DomainApplied` 与
   native Sync（8 writer 实测 `meta-syncs/file` 始终为 3.000），proposal 合并只
   省掉约 0.3ms/range 的固定开销。

因此本 capability 保持**默认关闭**，不作为性能修复交付。真正的下一步是解除
`mutationMu` 对 prepare→publish 窗口的全局串行（按 name/inode 预留 + Authority
CAS 冲突重试），或在有崩溃前缀证明的前提下减少每命令持久化边界；两者都不能
靠 TTL、进程内锁或关闭 Sync 换吞吐。见 `NEXT.md` 与后续计划记录。

## 仍 OPEN

- 产品接线：`cmd/server` 还没有在 weighted Meta 打开该 capability；本步只有库
  能力与真实共识测试。
- 8/32 并发 writer × K=8 的 proposal/Tx 归因与吞吐 A/B 已在上面的 8-writer
  scalar lane 记录为“无合并、无收益”；K=8 与 32-writer 未重跑。
- HashiCorp 引擎、跨物理机、物理掉电、24h retention 与正式性能资格不变，仍 OPEN。

