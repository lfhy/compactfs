# files `rename` 状态锁边界（2026-11-24）

## 结论

普通 inode 路径的 `rename`（`core.Access.Rename`）不再在 `Server.mu` 内执行。短锁内
完成 closed/Quiesce、session/principal/closing、session 预算、源 `retiring` 与活动
direct lease 探测、目标查询、目标 `retiring`/lease 探测，并把 refs=0、Nlink<=1 的
目标 cache entry 标记 `retiring`。随后取得 mutation pin、释放 `Server.mu`，在锁外
依次执行：

1. 已标记目标的 `CloseLocal`（只持该 `sharedFile.mu`），失败清除 `retiring`、保留
   cache 并中止；
2. 源 shared file 的 `Sync(ctx, true)`（只持源 `sharedFile.mu`，并保持到 namespace
   提交完成）；
3. 真实 core `Rename`。

一个等待 CloseLocal、源 Sync、Store、Authority 或 core 拓扑门的 rename 不再阻塞无关
lookup、create 或另一个已准入操作。Quiesce/全局同步由同一个 mutation counter 覆盖
close、sync 和提交，不会在中间 capture。

本步只改变 `rename` 的锁边界；条件/版本化 `rename_entry` 已在上一步独立提交。它不
改变 Writer Lease 的跨操作语义、Raft/Authority 提交、HTTP 数据计划、卷格式或确认
边界。

## 线性化与语义

`rename` 由 inode 指定源、由 `parent`/`name` 指定目标，线性化点是 core 事务提交：

- 源是 inode 的 canonical name；若提交时该 inode 已没有名字，core 返回 `ENOENT`，
  准入时的探测不构成名字身份证明。
- 目标在最终事务内重新解析；普通 rename 原子替换目标并退休其 quota/raw 引用，已有
  owner 的旧目标仍可按 orphan 语义使用。
- 目标 `Lookup` 只用于决定 retire 哪个 idle cache；若另一 Writer 在提交前替换该名字，
  本请求可能已关闭旧 inode 的 idle cache，这不是数据丢失：旧 inode 只要仍有链接或
  owner 就会被后续 open 重新打开。
- 活动 direct lease 在准入时探测：源或目标有 lease 时返回 `EAGAIN`。准入后新到的
  lease 不在本步全程 fence，直接写提交仍按 core 的外部版本复核处理。

### 源 Sync 与 stale-name tail flush

局部句柄缓存整个 entry。实现先在源 `Sync(ctx, true)` 下把源刷到请求的持久化边界，
并保持源 `sharedFile.mu` 直到 core `Rename` 返回。HTTP direct 写路径按
`Server.mu -> f.mu` 获取，本路径只在释放 `Server.mu` 后取得 `f.mu`，因此：

- 在“源 Sync 完成、rename 尚未提交”的窗口内，新的 direct 写无法插入；
- rename 提交后，后续 tail flush 通过已移动的 inode 属性落盘，不会把旧名字重新发布。

目标 close 被安排在源 Sync 之前：close 失败会在任何 namespace 工作前中止；随后若源
Sync 失败，只意味着被替换 inode 的 idle cache 已关闭而 namespace 未变，后续 open 会
重新打开它。

## 准入与失败

1. 短锁检查 closed、Quiesce、session principal/closing 与新 session 预算。
2. 探测源 `retiring` 与活动 direct lease。
3. `Lookup(q.Parent, q.Name)`：若存在且 inode 不同于源，探测目标 `retiring`/lease，
   并在 refs 为零、Nlink 不大于一时标记 `retiring`。
4. `beginMutationLocked` 预占捕获门禁，然后释放 `Server.mu`。
5. 目标 close；失败时重新短锁清除 `retiring`、保留 cache，不执行提交。
6. 源 Sync；失败返回错误，cache 与 namespace 保持可重试状态。
7. 锁外调用 `core.Rename`；返回后执行 `endMutation`。

`CloseLocal` 失败时 namespace entry 原样保留，重试可以重新退役同一 cache。core 返回
错误时直接映射错误；若 namespace 已提交而后续本地 metadata sync 失败，结果仍按未知
提交处理。请求取消只停止 core 等待，不能撤销已提交 rename。session close 可在锁外
调用期间推进；已准入 rename 仍可完成，与 remove/unlink/rename_entry 一致。`rename`
不发布 handle，不需要 open/create_data 的最终 session epoch 复核。

## 锁序

```text
Server.mu
  -> 标记 idle 目标 sharedFile.retiring
  -> 释放 Server.mu
     -> 目标 sharedFile.mu -> CloseLocal
     -> Server.mu（只删除同一 cache entry）
     -> 源 sharedFile.mu（保持到提交结束）-> Sync
     -> core.Rename: topologyMu -> namespace mutationMu -> Store/Authority
  -> endMutation 重取 Server.mu
```

不得在持有任 sharedFile.mu 时重新获取 `Server.mu`：目标 close 完成后才做 cache
簿记，源 `sharedFile.mu` 只在 `Server.mu` 已释放后获取。direct handle 路径仍按
`Server.mu -> f.mu` 获取；本路径不引入反向嵌套。

## 真实回归

WebSocket + bbolt + Local backend 测试：

- 真实 `core.Rename` 阻塞时，无关 lookup 和 `create_data` 在 2 秒内完成；mutation pin
  非零，释放后源名字消失、目标名字指向同一 inode。
- 已准入 rename 使 `beginQuiesce` 等待；barrier 期间新 rename 返回 `EBUSY`，reader
  lookup 继续。
- 300 ms deadline 取消后 mutation pin 归零，源/目标均未变；同一 inode 随后重试成功。
- refs=0 单链接目标 cache 的真实 `CloseLocal` 阻塞时，lookup 与独立 `create_data`
  仍完成；目标处于 `retiring`，第二个 rename 进入同一目标返回 `EAGAIN`，释放后 cache
  删除且目标指向被移动的 inode。
- 注入一次 `CloseLocal=EIO` 时 rename 不提交：源和目标均为原 inode，cache 保留并清除
  `retiring`；第二次 rename 成功。
- 源 `Sync` 阻塞时 lookup 与 `create_data` 继续，且源 `sharedFile.mu` 仍被持有（证明
  锁覆盖到提交）；释放后 rename 成功。
- 带打开句柄的源在 rename 后继续写入并 Sync：旧名字保持 `ENOENT`，新名字读到完整的
  pre/tail 内容，证明 tail flush 不会复活旧名字。

负控：把 `s.mu` 的解锁移回 core 调用之后，`TestRenameReleasesStateLock` 在
`Server.mu` 上阻塞并以 15 s 超时失败；恢复锁外提交后立即通过。

验证命令：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^TestRename' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -run '^(TestRename|TestRenameEntry)' -count=1
```

## 未覆盖边界

- 没有多进程/跨主机延迟、网络分区、Raft 选主、Leader kill 或掉电证据。
- 未测试准入后新 direct lease 与 rename 的重叠；当前契约明确预检不是全程 fence。
- `CloseLocal` 失败后的 cache 只保留到后续 open/rename 重试，没有独立的后台重试 owner。
- FUSE/NBD 的 rename 组合语义不在本步重新验证；它们复用同一 `Access.Rename`/
  `RenameEntryFlags` 路径。
