# files `remove` 状态锁边界（2026-11-24）

## 结论

`remove` 不再在 `Server.mu` 内执行真实 `core.Access.Remove`。服务端仍在短锁内完成
closed/Quiesce、session/principal/closing、session 预算、`retiring`、当前属性查询、
活动 direct lease 探测和 idle `sharedFile.CloseLocal`；随后取得 mutation pin，释放
`Server.mu`，在锁外提交 inode-only namespace 删除。一个等待 Store、Authority 或 core
拓扑门的删除不再阻塞无关 lookup、create 或另一个已准入操作。

本步只改变 `remove` 的锁边界。`unlink`、`rename`、`rename_entry` 仍使用原状态路径；
idle `sharedFile.CloseLocal` 也仍在本步短锁内。它不改变 Writer Lease、Raft/Authority
提交、HTTP 数据计划、卷格式或确认边界。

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
3. 读取 `GetAttr`；若 refs 为零且 Nlink 不大于一，沿用原路径持 `f.mu` 执行
   `CloseLocal`，成功后才从缓存删除。
4. `beginMutationLocked` 预占捕获门禁，然后释放 `Server.mu`。
5. 锁外调用 `fs.Remove`；返回后执行 `endMutation`。

`GetAttr` 或 idle close 失败时不会进入 core 删除，缓存保持可重试。core 返回错误时
直接映射错误；若 namespace 已提交而后续本地 metadata sync 失败，结果仍按未知提交
处理，不能宣称未删除。请求取消只停止 core 等待，不能撤销已提交删除。

Quiesce/filesystem sync 会等待已准入 remove 完成，barrier 期间新 remove 返回
`EBUSY`。session close 可在 core 调用期间推进；已准入 remove 仍可完成，与本服务其他
锁外 namespace mutation 一致。remove 不发布 handle，也不需要 open/create_data 的最终
session epoch 发布复核。

## 锁序

```text
Server.mu
  -> sharedFile.mu（现有 idle CloseLocal）
  -> 释放 Server.mu
     -> core.Remove: topologyMu -> namespace mutationMu -> Store/Authority
  -> endMutation 重取 Server.mu
```

`fs.Remove` 不读取 handles、plans、leases 或 references，也不发布 shared file，因此
不需要持状态锁。短锁内 `CloseLocal` 仍是本步已知慢点，后续 retire/close 切片应使用
`retiring` 在锁外关闭并处理失败重试。

## 真实回归

WebSocket + bbolt + Local backend 测试：

- 真实 `fs.Remove` 阻塞时，无关 lookup 和 `create_data` 在 2 秒内完成；mutation pin
  在此期间非零，释放后删除成功。
- 已准入 remove 使 `beginQuiesce` 等待；barrier 期间新 remove 返回 `EBUSY`，reader
  lookup 继续。
- 300 ms deadline 取消后 mutation pin 归零，目标仍存在；同一 inode 随后重试成功。

验证命令：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^TestRemove(ReleasesStateLock|QuiesceAdmission|CancellationRecovers)$' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -run '^TestRemove(ReleasesStateLock|QuiesceAdmission|CancellationRecovers)$' -count=1
```

## 未覆盖边界

- 没有多进程/跨主机延迟、网络分区、Raft 选主、Leader kill 或掉电证据。
- 未测试准入后新 direct lease 与 remove 的重叠；当前契约明确探测不是全程 fence。
- `unlink`/`rename`/`rename_entry` 与 idle `CloseLocal` 慢路径仍在原状态锁内。
- 没有物理 Store 故障注入或 RAID/EC 删除恢复证据。
