# metadata.changes 读取移出状态锁（2026-11-24）

## 改动

`metadata.changes` 长轮询此前在持有 `files.Server.mu` 的情况下调用
`ServerConfig.ReadMetadataChanges`：

- 首包/250ms 截止回复由 `metadataChangesOnce` 在状态锁内读取；
- 每 25ms 一次的 RAM hint 由 `metadataChangesPending` 在状态锁内读取。

`ReadMetadataChanges` 走本地 metadata journal（bbolt/Pebble 或组装方注入的等价实现），
一次慢读会把同 namespace 的所有会话准入（包括 getattr/lookup/readdir）挡在 `s.mu` 外。

现在两条路径都只做短锁 admission：

1. `metadataChangesOnce` 在 `s.mu` 下验证 closed、principal、closing 与 handle 预算，
   `touchSession` 并记录会话 epoch，然后释放 `s.mu` 执行 journal read；
   读取成功后重新取 `s.mu`，再次核对 closed、session 存在性、principal、closing 与
   精确 epoch，才填充 reply/`target`。会话在读取期间关闭或换代时返回 `EBADF`，
   不交付半有效页面。
2. `metadataChangesPending` 只在 `s.mu` 下检查 closed/context/回调存在性，读取在锁外；
   它仍只是 hint，真正回复由 `metadataChangesOnce` 重新验证并签发。

## 语义边界

- change cursor 仍是 journal 的点时快照；读取期间提交的变更留给下一次轮询，cursor
  不会丢失或跳过序列。
- TTL0 strict 客户端仍按既有消费规则处理：页面在交付前经 `validateChangePage`，
  Reset 表示失效而非快照。
- Authority Gate 的调用位置（每个回复边界）不变；本次只移除 journal read 对状态锁的占用。
- 这不能把 `metadata.changes` 变成同步复制或跨节点强一致通知；它只改善同一 namespace
  状态表的 head-of-line 阻塞。

## 回归

`fs/cluster/files/metadata_changes_concurrency_test.go` 用真实 WebSocket 客户端与真实
Local/bbolt journal：

- `TestMetadataLongPollReadDoesNotHoldStateLock` 让长轮询的首包读取和 25ms hint 在
  `ReadMetadataChanges` 内暂停，期间独立客户端的 `getattr` 必须在 2s 内完成；
  两处都通过后取消长轮询并等待其退出。

该测试在把读取放回 `s.mu` 的旧实现下失败（getattr 等到 deadline），因此可作为该边界的
负向证据。目标包普通/race 全量与 `go test ./...` 另行记录在提交说明中。
