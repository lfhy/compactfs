# files `rename_entry` 状态锁边界（2026-11-24）

## 结论

`rename_entry` 不再在 `Server.mu` 内执行真实 `core.RenameEntryFlags`/
`RenameEntryCAS`/`RenameEntryPathCAS`。短锁内完成 closed/Quiesce、session/
principal/closing、session 预算、rename flag 与 capability 校验、源/目标当前查询、
NoReplace/Exchange 形状检查、`retiring` 探测、活动 direct lease 探测和两个 dentry 的
版本预检；若目标是无引用的最后链接缓存文件，则标记 `retiring`。随后取得 mutation
pin、释放 `Server.mu`，在锁外依次执行：

1. 已标记目标的 `CloseLocal`（只持该 `sharedFile.mu`），失败清除 `retiring`、保留
   cache 并中止；
2. 源 shared file 的 `Sync(ctx, true)`（只持源 `sharedFile.mu`，并保持到 namespace
   提交完成）；
3. 真实 core 条件/普通 rename 或 Exchange。

一个等待 CloseLocal、源 Sync、Store、Authority 或 core 拓扑门的 rename 不再阻塞无关
lookup、create 或另一个已准入操作。名额与 Quiesce 仍由同一个 mutation counter 覆盖
close、sync 和提交。

本步只改变 `rename_entry` 的锁边界。普通 `rename` 仍使用原状态路径，单独提交。它不
改变 Writer Lease 的跨操作语义、Raft/Authority 提交、HTTP 数据计划、卷格式或确认
边界。

## 线性化与语义

`rename_entry` 按已认证 namespace 的源/目标 `parent`/`name` 操作，线性化点是 core
rename 事务提交时重新解析并重验的 dentry 对：

- 普通 `rename_entry` 不带 token，移动或替换的是 **core 提交时**这些名字指向的
  entry；准入 `Lookup` 只用于 flag 形状检查、retire 决策与 typed 预检，不是身份证明。
- 条件请求在最终事务内比较源与目标 token，可选 ancestry 交给 `RenameEntryPathCAS`。
  预检命中后另一 Writer 仍可提交新版本，最终 CAS 必须失败并保留新 entry。冲突同时
  保留 `meta.ErrVersionConflict` 与 `ESTALE`。
- `NoReplace` 在准入先拒绝已有目标；最终事务仍以 flags 重新判断。
- `Exchange` 保留两侧 shared DataFile，不把目标当作可替换 inode 关闭；源和目标为
  同一 inode 时也不重复关闭或加锁。
- 同一 inode、无条件 token 的 rename 仍是纯命名移动：跳过源 Sync 与目标 retire，
  只把 core 提交移出状态锁。

### cache entry 属于准入时观察到的 inode

idle retirement 只针对准入 `Lookup` 返回的目标 inode，且仅当 `refs == 0` 与
`Nlink <= 1`，并只用于非 Exchange。若另一个 Writer 在 core 提交前替换该名字，本请求
可能已关闭旧 inode 的 idle cache；这不是数据丢失：旧 inode 只要仍有链接或 owner 就会
被后续 open 重新打开，替换后的新 inode 完全不受影响。

同一 inode 的源/目标共享同一个 `sharedFile`，因此实现只对**不同** inode 的目标做
retire，并在 close 前再次比较 `dst.Inode != source.Inode`，避免自锁与重复
`CloseLocal`。

### 源 Sync 与提交顺序

局部句柄缓存整个 entry。源 `Sync(ctx, true)` 用于在 rename 提交前把源刷到请求的
持久化边界；实现保持源 `sharedFile.mu` 直到 core 提交返回，使 HTTP direct 写不能在下
刷之后、提交之前插入一次使用旧名字的 tail flush。目标 close 被安排在源 Sync 之前：
close 失败会在任何 namespace 工作前中止；随后若源 Sync 失败，只意味着被替换 inode 的
idle cache 已关闭而 namespace 未变，后续 open 会重新打开它。两者都在同一 mutation pin
内，Quiesce/全局同步不会在中间捕获。

## 准入与失败

1. 短锁检查 closed、Quiesce、session principal/closing 与新 session 预算。
2. 校验 rename flags、`entry_versioning`/`entry_path_versioning` capability 与
   ancestry 形状；`SourceExpected` 必须非零且仅在条件请求中出现。
3. 条件请求先做源/目标 `checkExpectedVersion` 预检（只读，不是提交点）。
4. `Lookup` 源和目标，应用 NoReplace/Exchange 形状检查，探测两侧 `retiring` 与活动
   direct lease。
5. 仅对 refs 为零、Nlink 不大于一的**不同**目标 inode 在短锁内设置 `retiring`。
6. `beginMutationLocked` 预占捕获门禁，然后释放 `Server.mu`。
7. 目标 close；失败时重新短锁清除 `retiring`、保留 cache，不执行提交。
8. 源 Sync（同一 inode 无 token 时跳过）；失败返回错误，cache 与 namespace 保持
   可重试状态。
9. 锁外调用 core rename/Exchange/条件 CAS；返回后执行 `endMutation`。

`CloseLocal` 失败时 namespace entry 原样保留，重试可以重新退役同一 cache。core 返回
错误时直接映射错误；若 namespace 已提交而后续本地 metadata sync 失败，结果仍按未知
提交处理。请求取消只停止 core 等待，不能撤销已提交 rename。session close 可在锁外
调用期间推进；已准入 rename 仍可完成，与 remove/unlink/link/xattr 一致。`rename_entry`
不发布 handle，不需要 open/create_data 的最终 session epoch 复核。

## 锁序

```text
Server.mu
  -> 标记 idle 目标 sharedFile.retiring
  -> 释放 Server.mu
     -> 目标 sharedFile.mu -> CloseLocal
     -> Server.mu（只删除同一 cache entry）
     -> 源 sharedFile.mu（保持到提交结束）-> Sync
     -> core rename/CAS: topologyMu -> namespace mutationMu -> Store/Authority
  -> endMutation 重取 Server.mu
```

不得在持有任 sharedFile.mu 时重新获取 `Server.mu`：目标 close 完成后才做 cache
簿记，源 `sharedFile.mu` 只在 `Server.mu` 已释放后获取。direct handle 路径仍按
`Server.mu -> f.mu` 获取；本路径不引入反向嵌套。

## 真实回归

WebSocket + bbolt + Local backend 测试：

- 真实 `RenameEntryFlags` 阻塞时，无关 lookup 和 `create_data` 在 2 秒内完成；
  mutation pin 非零，释放后源名字消失、目标名字指向同一 inode。
- 已准入 rename 使 `beginQuiesce` 等待；barrier 期间新 rename 返回 `EBUSY`，reader
  lookup 继续。
- 300 ms deadline 取消后 mutation pin 归零，源/目标均未变；同一对名字随后重试成功。
- refs=0 单链接目标 cache 的真实 `CloseLocal` 阻塞时，lookup 与独立 `create_data`
  仍完成；目标处于 `retiring`，第二个 rename 进入同一目标返回 `EAGAIN`，释放后 cache
  删除且目标指向源 inode。
- 注入一次 `CloseLocal=EIO` 时 rename 不提交：源和目标均为原 inode，cache 保留并清除
  `retiring`；第二次 rename 成功。
- 源 `Sync` 阻塞时 lookup 与 `create_data` 继续，且源 `sharedFile.mu` 仍被持有（证明
  锁覆盖到提交）；释放后 rename 成功。
- 条件 CAS 在最终事务阻塞：两个准入预检已命中旧 token，另一 Writer 重命名源后释放，
  最终 CAS 返回版本冲突，移动后的 entry 保留、目标未受扰动。

负控：把 `s.mu` 的解锁移回 core 调用之后，`TestRenameEntryReleasesStateLock` 在
`Server.mu` 上阻塞并以 15 s 超时失败（goroutine dump 指向 `RenameEntryFlags`）；
恢复锁外提交后立即通过。

验证命令：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^TestRenameEntry' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -run '^(TestRenameEntry|TestRename)' -count=1
```

## 未覆盖边界

- 没有多进程/跨主机延迟、网络分区、Raft 选主、Leader kill 或掉电证据。
- 未测试准入后新 direct lease 与 rename 的重叠；当前契约明确预检不是全程 fence。
- `CloseLocal` 失败后的 cache 只保留到后续 open/rename 重试，没有独立的后台重试 owner。
- 普通 `rename`（inode 路径）仍走原状态门禁，不在本步范围内。
