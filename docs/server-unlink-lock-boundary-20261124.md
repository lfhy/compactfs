# files `unlink` 状态锁边界（2026-11-24）

## 结论

`unlink` 不再在 `Server.mu` 内执行真实 `core.Access.Unlink`/`UnlinkEntryCAS`/
`UnlinkEntryPathCAS`。服务端在短锁内完成 closed/Quiesce、session/principal/closing、
session 预算、`retiring` 探测、当前 dentry 查询、typed kind 校验、活动 direct lease
探测和条件版本预检；若目标是无引用的最后链接缓存文件，则标记 `retiring`。随后取得
mutation pin、释放 `Server.mu`，在锁外只持 `f.mu` 执行 `CloseLocal`，成功才在短锁内
删除同一 cache entry，最后锁外提交 namespace 删除或条件 CAS。一个等待 CloseLocal、
Store、Authority 或 core 拓扑门的删除不再阻塞无关 lookup、create 或另一个已准入操作。

本步只改变 `unlink` 的锁边界。`rename`、`rename_entry` 仍使用原状态路径。它不改变
Writer Lease 的跨操作语义、Raft/Authority 提交、HTTP 数据计划、卷格式或确认边界。

## 线性化与语义

`unlink` 按已认证 namespace 的 `parent`/`name` 操作，线性化点是 core namespace 事务
提交时解析到的当前 dentry：

- 普通 `unlink` 不带版本 token，因此删除的是 **core 提交时**该名字指向的 entry。
  准入时的 `Lookup` 只是 typed-kind 预检；若期间发生替换，最终事务会重新解析并重验
  类型，不能把预检当成名字身份证明。
- 条件 `unlink`（`UnlinkEntryCAS`/`UnlinkEntryPathCAS`）在最终事务内比较 dentry token
  和可选 ancestry。准入预检与最终 CAS 之间存在窗口：预检命中后另一 Writer 仍可提交
  新版本，最终 CAS 必须失败并保留新 entry。冲突同时保留 `meta.ErrVersionConflict`
  与 `ESTALE`。
- 普通非最后链接删除只移除一个名字，inode、其他别名与已有 owner 保持不变；最后链接
  且没有 owner 时进入既有 orphan/删除流程。
- 丢失响应的普通 `unlink` 不会自动重放；需要可重放删除的调用方必须携带 expected
  version。条件 mutation 永不自动重试。

### cache entry 属于准入时观察到的 inode

idle retirement 只针对准入 `Lookup` 返回的 inode，且仅当 `refs == 0` 与 `Nlink <= 1`。
若另一 Writer 在 core 提交前把该名字替换成另一个 inode，本请求可能已关闭旧 inode 的
idle cache；这不是数据丢失：旧 inode 只要仍有链接或 owner 就会被后续 open 重新打开，
替换后的新 inode cache 完全不受影响。因此不能把 retired entry 描述成“被删除名字的
当前目标”。

## 准入与失败

1. 短锁检查 closed、Quiesce、session principal/closing 与新 session 预算。
2. 校验 `UnlinkKind`、capability 与 ancestry 形状；`SourceExpected` 必须为空。
3. 条件请求先做 `checkExpectedVersion` 预检（只读，不是提交点）。
4. `Lookup` 当前 entry，校验 typed kind，检查 `retiring` 与活动 direct lease。
5. 若 refs 为零且 Nlink 不大于一，在短锁内设置 `retiring`。
6. `beginMutationLocked` 预占捕获门禁，然后释放 `Server.mu`。
7. 对标记的 idle entry 只持 `f.mu` 执行 `CloseLocal`；失败时重新短锁清除
   `retiring`、保留 cache，并且不执行 namespace 删除。成功后重新短锁，仅在 cache 仍
   指向同一 shared file 时删除条目。
8. 锁外调用 `fs.Unlink` 或条件 CAS；返回后执行 `endMutation`。

`CloseLocal` 失败时 namespace entry 原样保留，重试可以重新退役同一 cache。core 返回
错误时直接映射错误；若 namespace 已提交而后续本地 metadata sync 失败，结果仍按未知
提交处理。请求取消只停止 core 等待，不能撤销已提交删除。

Quiesce/filesystem sync 会等待已准入 unlink 的 close 与 core 提交全部完成，barrier
期间新 unlink 返回 `EBUSY`。session close 可在锁外调用期间推进；已准入 unlink 仍可
完成，与 remove/link/xattr 等锁外 namespace mutation 一致。unlink 不发布 handle，
不需要 open/create_data 的最终 session epoch 复核。

## 锁序

```text
Server.mu
  -> 标记 idle sharedFile.retiring
  -> 释放 Server.mu
     -> sharedFile.mu -> CloseLocal
     -> Server.mu（只删除同一 cache entry）
     -> core.Unlink/CAS: topologyMu -> namespace mutationMu -> Store/Authority
  -> endMutation 重取 Server.mu
```

`fs.Unlink` 不读取 handles、plans、leases 或 references，也不发布 shared file，因此
不需要持状态锁。idle close 只对 refs=0 且将失去最后链接的 entry 设置 `retiring`；
open 会等待该 owner 完成，namespace mutation 返回 `EAGAIN`，而普通 lookup 不受阻。

## 真实回归

WebSocket + bbolt + Local backend 测试：

- 真实 `fs.Unlink` 阻塞时，无关 lookup 和 `create_data` 在 2 秒内完成；mutation pin
  在此期间非零，释放后名字删除成功。
- 已准入 unlink 使 `beginQuiesce` 等待；barrier 期间新 unlink 返回 `EBUSY`，reader
  lookup 继续。
- 300 ms deadline 取消后 mutation pin 归零，目标仍存在；同一名字随后重试成功。
- refs=0 单链接 cache entry 的真实 `CloseLocal` 阻塞时，lookup 与独立 `create_data`
  仍完成；entry 处于 `retiring`，同一名字的第二个 unlink 返回 `EAGAIN`，释放后 cache
  与 namespace entry 均删除。
- 注入一次 `CloseLocal=EIO` 时 unlink 不执行 namespace 删除，cache 保留并清除
  `retiring`；第二次 unlink 成功关闭并删除。
- 条件 CAS 在最终事务阻塞：准入预检已命中旧 token，另一 Writer 重命名该 entry 后释放，
  最终 CAS 返回版本冲突且移动后的 entry 保留。

负控：把 `s.mu` 的解锁移回 core 调用之后，`TestUnlinkReleasesStateLock` 的 lookup
探测在 `handleStateRead` 的互斥锁上阻塞并以 20 s 超时失败；恢复锁外提交后立即通过。

验证命令：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^TestUnlink' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -run '^TestUnlink' -count=1
```

## 未覆盖边界

- 没有多进程/跨主机延迟、网络分区、Raft 选主、Leader kill 或掉电证据。
- 未测试准入后新 direct lease 与 unlink 的重叠；当前契约明确预检不是全程 fence。
- `rename`/`rename_entry` 慢路径仍在原状态锁内，各自保留 idle close 逻辑；本步未抽成
  跨操作 lock-free retirement 框架。
- 没有物理 Store 故障注入或 RAID/EC 删除恢复证据。
