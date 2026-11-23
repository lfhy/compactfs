# `files.Server` 状态锁与 Multi-Writer 并发审计（2026-11-23）

## 审计基线与结论

- 基线：`74ea2fe`；本报告只读审查，未修改产品源码、未运行集群或性能实验。
- `Server.mu`（下称 `s.mu`）同时保护状态表、请求执行和生命周期，不是纯 map 锁。
- 当前安全线性化点还有 Authority Gate、持久 Writer Lease、Store reservation/canonical
  CAS、元数据 CAS 和生命周期的 close/drain；移除 `s.mu` 不能移除这些边界。
- 已安全完成的两步是 Gate 等待移出 `s.mu`（`74ea2fe`）和状态只读 RPC 在短锁
  admission 后并发执行（`e903556`）。其余写/句柄/同步路径仍必须按阶段拆分。

## 入口与锁范围

`cluster.RPCServer` 每连接允许最多 64 个在途请求，并在独立 goroutine 调用
`Handler`。`files.Server.handle` 在解码和权限检查后几乎对所有文件方法取得
`s.mu`；文件名操作、句柄计划、direct 控制、session close 和 sync/Quiesce 都可能
在这把锁下进入 core、Store、Raft、bbolt 同步或网络 I/O。

主要锁序为：

```text
s.mu -> f.mu -> directHandle / DataFile / Store / Raft / STS
```

`closeSession`、`Close` 和 `Quiesce` 也遵循 `s.mu -> f.mu`。任何在持有 `f.mu` 时
重新取得 `s.mu` 的路径都会与关闭/同步形成反序死锁。

`metadata.changes`、`node.*`、`authority.*`、`backup.*`、`writerlease.*` 和
`compute.*` 有独立入口，但 watcher 状态或后续回调仍可能使用 `s.mu`。兼容 HTTP
`/v1/files/` 使用同一 `s.mu` 查询/消费计划；body 和最终写入还必须持计划锁与文件锁。

## 必须保留的权威边界

| 边界 | 当前作用 | 缩锁时不能改变 |
|---|---|---|
| Session/handle/principal | 精确绑定认证主体、会话和句柄 | 关闭后不能复活资源；操作必须 pin 目标 |
| inode snapshot + Lease Acquire | direct 起点读取 inode 并在 Data 上传前持久取得 lease | snapshot、durable Acquire 和本地 lease 发布要同一 inode gate |
| Writer Lease | 范围冲突、epoch/fence、到期、Revoke | 提交 admission 必须在 Authority prepare 内实时校验 |
| Store Prepare/Publish | reservation、canonical Ref、RF3 receipts、placement commit | 只有完整 RF3/publish 后才能发布可提交映射 |
| 元数据 CAS | 文件版本、Range、dirent/Nlink | refresh 后不能把 Validate 与最终 metadata prepare 拆开 |
| post-commit Sync | 元数据发布后同步失败可能已可见 | 不能自动重放，也不能把错误解释成未提交 |
| Close/Quiesce | 阻止新操作、排空、文件/FS sync、Authority capture | 新操作不能穿过 barrier；失败资源要可重试 |

`Gate` 是服务准入，不是 writer fence；`s.closed` 是进程生命周期状态，也不是持久
所有权。本地 `conflictingLease` 不能替代 Authority 中的 `Acquire/Validate`。

## 已完成的拆分

1. Gate 调用在 `handle`、`metadata.changes` 和兼容 HTTP 计划复验前移出 `s.mu`；
   返回后短锁复查 closed、session/handle/plan 身份。
2. `volume`、heartbeat、getattr、lookup、entry_version、readlink、xattr 读、
   readdir 和已绑定 `file.stat` 在短锁登记 session/句柄后释放状态锁执行。
   getattr/file.stat 通过临时 shared-file 引用防止 close 穿透，详见
   [状态只读并发](server-read-concurrency-20261123.md)。

这两步只证明等待/只读路径不再占状态表，**不证明写吞吐提升**。Store 的 allocation/
key 锁和 Authority 的全局提交 gate 仍然串行。

## 风险与缺失的机制

- `s.mu` 当前顺带承担许多线性化；直接替换为 `RWMutex` 不安全。每个普通请求都会
  更新 session，纯读者也发生写。
- 直接把句柄指针拿出 map 后解锁会有 UAF：`closeSession` 可删除 handle 并在
  `f.refs==0` 时 `CloseLocal`。
- 直接把 direct commit 移出锁会破坏 snapshot/Acquire、Validate/metadata prepare、
  Store publish/post-commit Sync 的顺序。
- `renew` 在持久推进 epoch 后不能回滚；即使后续 STS 签发失败，也必须安装新 epoch
  并清空旧票据。
- `Prepare` 成功而后续失败必须显式释放 reservation；`Publish` 成功后才可标记对象。
- 取消只停止等待，不回滚已持久化的 Authority decision、Store Apply 或可见元数据。
- `Close` 失败必须保留文件/句柄供新 context 重试；不能留下 Add/Wait 竞态。

## 安全拆分顺序

1. **短状态锁与 operation pin。** 将 map 锁与长操作分离，为 session、handle、
   file、plan 增加引用/代次；Close/Quiesce 先拒绝新操作、再排空已 pin 操作。
2. **只读与 heartbeat。** 已完成；继续补关闭竞争、负查询和正 TTL 回归。
3. **per-plan 数据路径。** `read.plan`/`write.plan`/`direct.read` 使用 plan 锁、handle
   pin、计划撤销代次；签发与发布必须原子或明确失败。
4. **per-lease 对象路径。** `direct.lookup/prepare/publish/renew_object` 增加 lease
   锁，保持 reservation/canonical Ref/STS 失败清理。
5. **Acquire/Renew。** `direct.begin/append/renew` 保留 inode lock 覆盖
   snapshot→durable Acquire 和 Renew→本地 epoch 安装。
6. **Commit。** 最后才移除外层 `s.mu`；保留 core inode gate、Authority admission、
   metadata CAS 和 post-commit Sync。
7. **同步与生命周期。** session close/reap、file sync、FS sync、Quiesce、Close 使用
   独占 drain barrier，不与普通 RPC 并行穿透。
8. **命名空间 mutation。** create/remove/rename/link/unlink/setattr/open 需要
   parent/inode/lease 联合锁和资源所有权，不能只靠外层锁移除。

## 确定性测试要求

- Gate 等待不阻塞同一 Server 的状态 `TryLock`（已覆盖）。
- 阻塞 core `ReadDirectory` 时独立 `Lookup` 必须完成（`e903556` 已覆盖）。
- session close 与 direct prepare/renew/commit 双向竞争，无 reservation、plan、
  lease 或 handle 泄漏。
- Close/Quiesce 与已准入 HTTP body/WriteAt 的排空；capture 前不再接受新 mutation。
- Validate 与 metadata prepare 之间插入 Revoke/Fence 时不得发布旧映射。
- post-commit Sync 失败保持结果不确定语义，不自动重放。
- 所有 lifecycle/取消测试运行目标 race；真实多进程、SIGKILL、RF3/Authority 矩阵
  另行执行，不能用包内 fake 替代。

## 明确未完成

本报告对应时点，`Server.handle` 仍可能在 `s.mu` 下覆盖 Store/Raft/Sync；不存在
完整的 per-object operation pin/drain 框架，也没有把单锁替换为分片锁。任何未来
吞吐数字都必须来自同一数据集、同一拓扑和干净提交的 before/after，并区分只读并发、
写提交串行和客户端进程并发。
