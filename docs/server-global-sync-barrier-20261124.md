# 全局 filesystem sync 的短状态锁边界（2026-11-24）

## 结论

`files.Client.Sync` 的 `"sync"` 请求不再在持 `Server.mu` 时逐个同步共享文件并调用
文件系统 `Sync`/`SyncMetadata`。它改用与 `Quiesce` 相同的 mutation barrier：

1. 将 `Server.mu` 内完成的 mutation 作为已越过线性化点；
2. 安装 barrier，拒绝新的 create/open/close、namespace mutation、handle 数据操作、
   write plan body、direct 写和 session close；
3. 等待已准入但主动释放 `Server.mu` 的 mutation 记账归零；
4. 在 barrier 仍有效时重新校验会话；
5. 逐文件在 `f.mu` 下执行 backend Sync，再执行文件系统 `Sync` 或
   `SyncMetadata`；
6. 无论成功、失败或取消，都由 defer 撤销 barrier。

`Server.mu` 只在 barrier 安装、会话校验以及逐文件 pin/TryLock 时短暂持有。阻塞的
core Sync 不再冻结同 namespace 的 getattr、lookup、readdir、read plan 或 Stat。

## 正确性边界

旧实现虽然整个循环持 `s.mu`，仍可能漏掉已准入但稍后才取得 `f.mu` 的 HTTP body：
同步可能在 body 写入前返回。新实现先排空 `mutationOps`，因此已准入 mutation 的
数据会落在后续文件与文件系统同步之前。

barrier 持续覆盖所有共享文件 Sync 和最终的 filesystem/backend Sync。期间新的
open/create 返回 `EBUSY`，不能创建绕过本次持久化边界的新共享文件。已在 barrier
安装前完成的 namespace mutation 由文件系统同步覆盖；持有 `s.mu` 的 Store/Raft/
direct 提交则必须先结束，barrier 才能安装。

若同步期间有 `Quiesce` 或另一个全局 Sync 已持有同一 barrier，本次请求返回
`EBUSY`，不与其并发调用文件系统 Sync。捕获期间也不再让全局 Sync 穿过 barrier
并可能产生重叠 FS Sync；只读 getattr/lookup/readdir/read plan 继续服务。

这不是跨节点 fence，也不改变 backend 持久化语义、Raft/Store 提交或 Writer Lease
admission。它只消除本服务全局同步对状态表的长时间占用，并收紧已准入写入的排空。

## 验证

`fs/cluster/files/sync_operation_test.go` 使用真实 WebSocket RPC、Local backend 和
受控 `core.DataFile.Sync`：

- `TestFilesystemSyncReleasesStateAndBlocksNewMutations`：在 core Sync 阻塞时，
  另一个文件 Stat 必须完成，新 create 必须快速返回 `EBUSY`；释放后同步完成，
  后续 create 恢复。该测试在旧实现上因 Stat 被 `s.mu` 阻塞而超时失败。
- `TestCanceledFilesystemSyncReleasesBarrier`：取消等待中的全局 Sync 后，barrier
  必须撤销，随后 mutation 可重试成功。
- `TestFilesystemSyncRejectedDuringQuiesce`：capture 持有独占 barrier 时，全局 Sync
  快速返回 `EBUSY`，不与 capture 并发执行文件系统 Sync。

本次未运行性能基准，因此不声明吞吐或延迟收益。验证只证明锁范围、排空和失败回滚
边界。
