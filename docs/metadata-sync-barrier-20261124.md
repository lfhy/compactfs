# `sync_metadata` 不跨 bbolt flush 持状态锁（2026-11-24）

## 问题

`sync_metadata` 原在 `Server.handle` 的通用分支内执行，整个慢路径持有
`Server.mu`。core `SyncMetadata` 先回收孤儿对象，再调用 metadata engine 的
`Sync`；真实 bbolt 会等待已排队 writer 并执行数据库 sync，因此状态锁持有时间
不受控。期间独立的 `Lookup`、`Stat` 或其他只读 RPC 会被无关 flush 阻塞。

确定性负控在 HEAD `a34cbf8` 上暂停真实 bbolt `AsyncUpdater` writer 后观察到：
metadata flush 等待 writer，而 `handleStateRead` 等待 `Server.mu`，测试明确
报告 `metadata-sync state lock remained busy while waiting for barrier=true`。

## 实现

新增 `handleMetadataSync`，固定顺序为：

1. 短锁 `admitStorageSync` 校验 closed、session、principal 与 epoch；
2. `beginQuiesce` 安装现有 mutation barrier，排空已准入的 namespace、plan、
   handle 写与 close；
3. barrier 安装后再次校验 session，防止等待期间 close 退休调用者；
4. 在**不持 `Server.mu`** 的情况下执行 `FileSystem.SyncMetadata(ctx)`；
5. defer 释放 barrier；取消/错误不会遗留 barrier。

barrier 期间：

- 新 mutation 返回 `EBUSY`；
- 只读 Stat、lookup、readdir、read plan 与 direct read 继续；
- 已有 `Quiesce`、filesystem sync 或另一个 metadata sync 时 fail-fast
  `EBUSY`，不允许两个存储 barrier 重叠；
- session 已关闭/换代时返回 `EBADF`，不代已关闭会话提交 flush。

`sync_metadata` 不再走通用 `Server.mu` switch case，也不再是 Quiesce 的豁免
方法；filesystem sync 与 metadata sync 共用 `admitStorageSync` 的会话校验。

## 测试

真实 WebSocket/Local RPC + 默认 bbolt `AsyncUpdater`，暂停一个已排队的写事务：

```text
CGO_ENABLED=0 GOWORK=off go test -count=1 -run '^TestMetadataSync' ./fs/cluster/files/
ok  github.com/lfhy/compactfs/fs/cluster/files  0.017s

CGO_ENABLED=1 GOWORK=off go test -race -count=5 -run '^TestMetadataSync' ./fs/cluster/files/
ok  github.com/lfhy/compactfs/fs/cluster/files  1.184s

CGO_ENABLED=0 GOWORK=off go vet ./fs/cluster/files
```

覆盖：

- flush 等待真实 queued writer 时 `Server.mu` 可被独立读请求取得；
- lookup 在 barrier 下继续成功，mutation 返回 `EBUSY`；
- 取消 flush 后 barrier 释放，后续 mutation 与再次成功 metadata sync 可用；
- 活动 Quiesce capture 期间 metadata sync 返回 `EBUSY`，Quiesce 完成后恢复。

改动前目标测试确实失败；上述结果是改动后执行。该步不改变 bbolt 持久化语义，
也不把 RPC 返回等同于物理掉电保证。取得全部文件锁后的 core Close 与
reference Close 仍可能不响应 context，是独立边界。
