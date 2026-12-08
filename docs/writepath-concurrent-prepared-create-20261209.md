# 并发 prepared create 与写路径串行点（2026-12-09）

## 范围

本条只解除 `fs/meta` 里 prepared create 对 **整段 Authority range** 的全局串行，并记录
由此暴露的真实锁序缺陷、测试装置缺陷与一组同宿主 8/32 writer 数字。它不是跨机、
掉电、24h retention 或正式性能资格，也不改变卷格式、Sync 边界、Lease/Fencing、
RF3 或多 Writer 确认语义。

## 变更

`Namespace.mutationMu` 原来让 `BeginPreparedCreate` 取**写锁**并一直持有到
Publish/Abort，因此同一 namespace 同时最多一个 create 计划能进入 Authority range。
现在：

1. `BeginPreparedCreate` 取共享读锁。结构变更（rename/unlink/link/xattr/chunk manifest/
   普通 Update）仍取写锁，所以它们在任意 in-flight create range 期间继续被排除。
2. `PrepareSized`/`PrepareSizedBatch` 在**短目录锁**内校验 parent、children 和新的
   `pendingCreates` 预留表，并一次性推进 `snapshot.NextInode`，然后释放目录锁。
3. `pendingCreates[parent][name]` 让并发的同名 create 立即得到 `ErrExists`（不阻塞），
   普通 `Namespace.Create` 也检查这张表；不同名字不再互相排队。
4. Publish/Abort/Abandon 在释放 name 预留后释放共享读锁。进程内确定 abort 的 inode
   号保持跳过；未 Publish 的预留号从未进入持久镜像，重启后从持久高水位继续分配时
   可能被再次使用（没有已发布引用指向它们，因此不构成卷格式或数据兼容性问题）。
5. 并发计划可能乱序 Publish，因此父目录时间只允许前进（取当前值与计划 stamp 的较大
   者），不把 RAM 时间写回更早。

## 并发暴露的真实缺陷与修复

- **ABBA 死锁（产品代码）**：`handleCreateDataWithLease` 的 fail-closed defer 先调用
  `enterCreateLeaseRecovery`（取 `Server.mu`），而 plan 仍持有 namespace 读锁；
  `handlePublishCommitCloseBatch` 先取 `Server.mu`，再经 `publishCommitCombinedBatch`
  取 namespace 写锁。并发 create 失败 + 发布导致互等，真实 8 writer 基准挂死 4 分钟
  以上（SIGQUIT 栈：`BeginPreparedModification` ← `publishCommitCombinedBatch` ←
  `handlePublishCommitCloseBatch`）。修复为：先终结/释放 plan（Abandon/Abort 已含
  namespace sticky recovery），再安装 Server 级 barrier；三处 indeterminate 提前返回同样
  改为先 release 后 barrier。
- **测试装置假设单 range**：三 voter fixture 的 `cut()` 用 `Applied == 捕获值` 等待所有
  member；并发 range 会让 Applied 越过捕获值而永不相等。改为 `>=`。同时
  `cdcConsensusTxID` 直接读 bbolt 页头，与并发写竞争会读到撕裂页并返回错误；该错误
  发生在 range 已提交之后，会被误判为 indeterminate 并 poison namespace。基准专用的
  `retryCut` 对 50 次、2ms 间隔重试，且只用于 fixture 的记账视图。
- **group commit 合并依赖域（产品能力）**：合并两个都含 `writerlease` 的 caller 时，
  两个 prepare 读到同一 applied state，第二条 lease 命令 apply 时 fence/event sequence
  不匹配，weighted Raft fail closed（`writerlease event sequence or fence mismatch`）。
  现在 `transactBatchMany` 在编码任何命令前拒绝**共享 domain** 的后一个 caller，返回
  确定错误 `ErrGroupCommitDomainConflict`；前一个 caller 正常提交，不进入 indeterminate。
  domain 预留只在该 caller 的全部命令编码成功后登记，因此一个随后被字节上限拒绝的
  caller 不会给后面的 caller 造成假冲突。
  因此 group commit 仍默认关闭，且对 create-with-lease 工作负载是**明确负向**：需要
  domain 级 planned-state 串接或提案前 CAS 重准备才可能获批。

## 实测（同宿主、真实三 voter Authority + 三棵 RF3 Data 树）

`BenchmarkDirectWholeFileConcurrentWriteLanes`，`files=1` 标量 lane，`-benchtime=64x
-count=2`（1/32 writer 用 `32x`），隔离根
`/srv/compactfs-xfs/disk2/mw-concurrent-create-20261209`，fixture 自删：

| writers | files/s | ns/file | proposals/file | meta-syncs/file |
|---:|---:|---:|---:|---:|
| 1 | 68.68 / 71.76 | 14.56 / 13.93 ms | 3.031 | 3.000 |
| 8 | 97.28 / 102.3 | 10.28 / 9.77 ms | 3.006 | 3.000 |
| 32 | 95.09 / 97.24 | 10.52 / 10.28 ms | 3.007 | 3.000 |

对比同一 fixture 在 HEAD `570b006f` 记录的 8 writer 基线 83.99 / 87.16 files/s
（11.91 / 11.47 ms/file），本步约 +17%；32 writer 对比 2026-12-08 矩阵的
84.89 files/s 约 +13%。`proposals/file` 与 `meta-syncs/file` 没有下降，说明剩余上限
是每文件 3 个 Authority range、每条命令的 journal/`DomainApplied`/native Sync 与
proposal gate，而不是 namespace 名字锁。数字只用于同机 A/B 归因。

## 仍 OPEN

- domain 依赖命令（`writerlease`、placement 等）的跨 caller 合并：需要 planned-state
  串接或提案前有界 CAS 重准备；当前 `ErrGroupCommitDomainConflict` 是确定性拒绝。
- 每命令 journal/Apply/Sync 合并：必须先有崩溃前缀与重启重放证明，不能关 Sync 换吞吐。
- 跨物理机、物理掉电、24h retention、外部 supervisor 与正式性能资格。

