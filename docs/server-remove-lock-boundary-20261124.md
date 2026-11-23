# files `remove` 状态锁边界（2026-11-24）

## 结论

`remove` 不再在 `Server.mu` 内执行真实 `core.Access.Remove`。服务端在短锁内完成
closed/Quiesce、session/principal/closing、session 预算、`retiring`、当前属性查询和
活动 direct lease 探测；若目标是无引用的单链接缓存文件，则标记 `retiring` 并在锁外
执行 `CloseLocal`。cleanup 成功后重新短锁删除 cache entry，再取得 mutation pin 并
在锁外提交 inode-only namespace 删除。一个等待 DataFile close、Store、Authority 或
core 拓扑门的删除不再阻塞无关 lookup、create 或另一个已准入操作。

本步只改变 `remove` 的锁边界。`unlink`、`rename`、`rename_entry` 仍使用原状态路径。
它不改变 Writer Lease、Raft/Authority 提交、HTTP 数据计划、卷格式或确认边界。

## 线性化与语义

`remove` 请求只携带 inode，没有 parent/name/expected version。它的线性化点是 core
namespace 提交时删除该 inode 的当前 canonical link：

- 单链接普通文件在最后一个 owner 已释放时删除 inode；仍有 core handle 时按既有
  orphan 规则保留，等待最后 close/release。
- 多硬链接 inode 只删除提交时的 canonical link，其他别名仍引用同一 inode。
- 删除无法回滚且结果可能未知。调用方不能用 inode-only `remove` 自动重放：单链接
  重试可能得到 `ENOENT`，多链接重试可能再删除另一个 canonical link。需要可重放删除
  时应使用带 expected version 的 `unlink` CAS。
- `fs.GetAttr`、idle `CloseLocal` 与 lease 探测仍是准入时操作；准入后新到的 direct
  lease 不在本步被全程挡住。core 已打开 handle 会保留 orphan，后续写入不会丢失活动
  数据。若产品要求删除期间冻结新 lease，必须单独增加 per-inode removing/fencing 状态，
  不能把当前探测称为跨操作 fence。

## 准入与失败

1. 短锁检查 closed、Quiesce、session principal/closing 与新 session 预算。
2. 检查目标 shared file 是否正在 retire；活动 direct lease 返回 `EAGAIN`。
3. 读取 `GetAttr`；若 refs 为零且 Nlink 不大于一，在短锁内设置 `retiring`。
4. `beginMutationLocked` 预占捕获门禁，然后释放 `Server.mu`。
5. 对标记的 idle entry 只持 `f.mu` 执行 `CloseLocal`；失败时重新短锁清除
   `retiring`，保留 cache 供重试，并且不执行 namespace 删除。成功后重新短锁，仅在
   cache 仍指向同一 shared file 时删除条目。
6. 锁外调用 `fs.Remove`；返回后执行 `endMutation`。

`GetAttr` 失败或 idle close 失败时不会进入 core 删除，缓存保持可重试。core 返回错误
时直接映射错误；若 namespace 已提交而后续本地 metadata sync 失败，结果仍按未知提交
处理，不能宣称未删除。请求取消只停止 core 等待，不能撤销已提交删除。

Quiesce/filesystem sync 会等待已准入 remove 的 close 与 core 提交全部完成，barrier
期间新 remove 返回 `EBUSY`。session close 可在锁外调用期间推进；已准入 remove 仍可
完成，与本服务其他锁外 namespace mutation 一致。remove 不发布 handle，也不需要
open/create_data 的最终 session epoch 发布复核。

## 锁序

```text
Server.mu
  -> 标记 idle sharedFile.retiring
  -> 释放 Server.mu
     -> sharedFile.mu -> CloseLocal
     -> Server.mu（只删除同一 cache entry）
     -> core.Remove: topologyMu -> namespace mutationMu -> Store/Authority
  -> endMutation 重取 Server.mu
```

`fs.Remove` 不读取 handles、plans、leases 或 references，也不发布 shared file，因此
不需要持状态锁。idle close 只对 refs=0 且将失去最后链接的 entry 设置 `retiring`；
open 会等待该 owner 完成，namespace mutation 返回 `EAGAIN`，而普通 lookup 不受阻。

## 真实回归

WebSocket + bbolt + Local backend 测试：

- 真实 `fs.Remove` 阻塞时，无关 lookup 和 `create_data` 在 2 秒内完成；mutation pin
  在此期间非零，释放后删除成功。
- 已准入 remove 使 `beginQuiesce` 等待；barrier 期间新 remove 返回 `EBUSY`，reader
  lookup 继续。
- 300 ms deadline 取消后 mutation pin 归零，目标仍存在；同一 inode 随后重试成功。
- refs=0 单链接 cache entry 的真实 `CloseLocal` 阻塞时，lookup 与独立
  `create_data` 仍完成；entry 处于 `retiring`，释放后 cache 与 namespace entry 均删除。
- 注入一次 `CloseLocal=EIO` 时 remove 不执行 namespace 删除，cache 保留并清除
  `retiring`；第二次 remove 成功关闭并删除。

验证命令：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^TestRemove' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -run '^TestRemove' -count=1
```

## 未覆盖边界

- 没有多进程/跨主机延迟、网络分区、Raft 选主、Leader kill 或掉电证据。
- 未测试准入后新 direct lease 与 remove 的重叠；当前契约明确探测不是全程 fence。
- `unlink`/`rename`/`rename_entry` 慢路径仍在原状态锁内，并各自保留 idle close
  逻辑；本步未抽成共享的跨操作 lock-free retirement 框架。
- 没有物理 Store 故障注入或 RAID/EC 删除恢复证据。
