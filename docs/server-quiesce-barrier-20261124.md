# Quiesce mutation barrier 与逐文件 Sync（2026-11-24）

## 背景

`files.Server.Quiesce` 在 metadata snapshot 前承担三个职责：阻止新 mutation、排空已准入的
文件 owner、同步本地与 backend，然后进入 Authority view barrier 执行 capture。

改动前 `quiesce` 直接持有 `s.mu` 等待每个 `f.mu`，并在整个 FS Sync 和 capture 期间继续
持有 `s.mu`。后果：

- 一个暂停的 shared file（例如 Stat 或 truncate 正在 core 内阻塞）会让**所有** namespace
  准入停摆，包括其它 inode 的读。
- 取消只能中断等锁；`session.close` 已经获得的排空保证无法外推到 Quiesce。
- capture 回调在 `s.mu` 下执行，任何误用状态锁的回调都可能造成长期阻塞。

## 新协议

1. **安装 barrier。** `beginQuiesce` 在持有 `s.mu` 时设置 `quiescing`；并发 Quiesce 返回
   `EBUSY`。`closed` 返回 `ESHUTDOWN`。
2. **排空已准入 mutation。** 会在释放 `s.mu` 后继续执行的路径（`file.setattr/truncate/
   discard/sync/flush/fsync`、HTTP 写计划、`file.close*`、`session.close`/过期、直接入口
   `closeSession`）在准入时 `mutationOps++`，完成时 `--`；barrier 在 channel 上等待计数
   归零，等待可被 context 取消。完全在 `s.mu` 下执行的路径（create/rename/unlink/direct
   写等）由安装 barrier 本身天然排空。
3. **拒绝新 mutation。** barrier 生效期间：
   - 通用状态路径（create/remove/rename/link/unlink/setxattr/open/create_data/direct 写、
     inode release、block.geometry 写）返回 `EBUSY`；
   - handle 数据操作、`file.close*`、`session.close`、write plan 返回 `EBUSY`；
   - HTTP 写计划返回 `503`（计划保留，客户端可重试）；
   - 过期 reaper 跳过本轮。
   只读路径（volume/heartbeat/getattr/lookup/entry_version/readlink/xattr 读/readdir/
   file.stat/read plan/direct.read）与显式 `sync`/`sync_metadata` 继续服务。
4. **逐文件 Sync。** `syncSharedFiles` 只在 `s.mu` 下确认 `s.files[inode]` 仍是同一对象并
   `TryLock` 该文件，然后释放 `s.mu` 执行 `f.file.Sync(ctx, true)`。已被已准入 close 移除
   的 inode 跳过；等待 `f.mu` 可取消且不占状态表。
5. **FS Sync 与 capture。** 与旧实现相同：有 writeback 时 `fs.Sync`，否则
   `fs.SyncMetadata`；随后调用 capture。整个过程不持 `s.mu`。
6. **失败/取消。** 任何错误（含等锁取消）都通过 `defer release()` 撤销 barrier；下一次
   Quiesce 可以完整重试。

## 边界与未改变项

- 仍假设上层 maintenance serial 串行化 Quiesce、capture 与 `Server.Close`；Close 本身会
  设置 `closed` 并在 `s.mu` 下关闭文件，scan 每轮复核 `closed` 并在关闭时返回
  `ESHUTDOWN`。
- 取得两把锁后的 core `Close`/`CloseLocal` 和 reference Close 仍可能不响应 context。
- 只读操作仍可能持有 `f.mu`；capture 不等待它们，因为它们不改变可捕获状态。
- `Compute`（CPU worker）不属于文件服务生命周期，不在此 barrier 内。

## 回归

`fs/cluster/files/quiesce_test.go` 使用真实 WebSocket handler 与 Local backend：

- `TestQuiesceCancelWhileSharedStatOwnsFileLock`：Stat 持有 `f.mu` 时 Quiesce 按 deadline
  取消、capture 未执行、其它 inode mutation 可继续、Stat 保持所有权并完成，随后 Quiesce
  成功且数据可读回。
- `TestQuiesceWaitsForAdmittedFileMutation`：已准入的 truncate 阻塞在 core 中时 capture
  不执行，truncate 完成后 Quiesce 才继续。
- `TestQuiesceBarrierRejectsMutationsKeepsReads`：barrier 期间 create/truncate 返回
  `EBUSY`，getattr/lookup 正常，第二个 Quiesce 返回 `EBUSY`，结束后 mutation 恢复。

`cmd/server` 的 metadata snapshot 测试覆盖 capture 取消后 barrier 释放与后续 Quiesce 重试。
