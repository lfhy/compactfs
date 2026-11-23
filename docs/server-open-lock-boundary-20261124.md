# files `open` 状态锁边界（2026-11-24）

## 结论

`open` 不再在 `Server.mu` 内等待 `core.OpenData`。状态锁只完成会话、预算、
Quiesce 和关闭代次准入，随后在锁外打开真实 DataFile，最终用短锁重新校验并发布
handle。一个正在打开的 inode 不会再因为 core 拓扑/namespace 等待而阻塞无关
lookup、create 或 create_data。

`create_data` 当时仍保持原有长锁路径；后续已由[create_data 锁边界](server-create-data-lock-boundary-20261124.md)单独改造，本记录其余结论不变。本步不改变 direct lease、Raft/Authority 提交或持久 handle 所有权语义。

## 准入与发布

1. `Server.mu` 下检查 closed、Quiesce barrier、principal、closing 会话和 session
   budget，并 touch session。
2. 取得当前 `sessionEpoch` 后检查 `handles + references + pendingHandles` 的统一
   `MaxHandles` 预算；成功时 `pendingHandles++`，并调用
   `beginMutationLocked` 记录一个在锁外继续的 mutation。
3. 若目标 inode 已有非 retiring 的共享文件，在同一短锁内直接挂接 handle；否则释放
   `Server.mu` 并调用真实 `FileSystem.OpenData`。
4. 取得 DataFile 后重新获取状态锁，复核 closed、session 存在、epoch 指针、principal
   和 closing。失败时关闭尚未发布的 DataFile，不安装 handle。
5. 若期间另一 opener 已发布同一 inode 的共享文件，就复用它并关闭本次重复打开的
   wrapper；否则发布新 `sharedFile`、handle 和 `refs++`。
6. `defer` 同时释放 `pendingHandles` 和 mutation pin。Quiesce/全局同步会等待已准入
   open 发布后再捕获状态；barrier 期间新 open 返回 `EBUSY`。

清理未发布 DataFile 使用保留调用方值、但脱离已取消截止时间的 5 秒 context；
`CloseLocal` 的同步结果不能由已过期的请求 context 驱动。

## 取消、关闭与重试

- 请求在 core 打开前取消：不产生 DataFile；pending 预算和 mutation pin 归零。
- core 已返回 DataFile、但发布前取消或 session 已被关闭：新 DataFile 被关闭，handle
  和共享文件均不安装。
- session close 与 open 可并发：close 轮换 epoch 后，迟到 open 的发布复核失败并清理。
- 失败清理可能受 5 秒上限影响；清理错误不发布 handle，但不会把未知清理状态伪装成成功。

## 空闲缓存淘汰

历史 `create_data` 路径在缓存文件数达到 `MaxHandles` 时会找 `refs == 0` 的 victim，
并在状态锁内 `CloseLocal`。`open` 新路径保留防御性淘汰，但把耗时的
`CloseLocal` 移到 `Server.mu` 外：

1. 短锁找到 victim，设置 `retiring=true`，阻止新 opener 附着。
2. 只持 `f.mu` 调用 `CloseLocal`；失败则清除 retiring，保留 victim 供后续重试。
3. 成功后重新获取状态锁，只有 map 仍指向同一对象时才删除。

`remove`、`rename`、`rename_entry` 和 `unlink` 在解析出目标 inode 后，如果看到
`retiring`，返回 `EAGAIN`。这些路径不能持 `s.mu` 等待 `f.mu`：evictor 持有
`f.mu` 关闭后才会重取 `s.mu`，等待会形成反向锁环。客户端重试时，淘汰已经完成或
清除了 retiring，原 namespace mutation 才能按正常顺序执行。

`getattr` 对 retiring 缓存项回退到 namespace 查询，避免读路径等待文件关闭；该查询只
代表已发布的 namespace 元数据，不承诺包含正在 `CloseLocal` 中刷写的属性。

## 锁序

保持 `Server.mu -> sharedFile.mu`。eviction 的慢路径只持有 `sharedFile.mu`，完成
`CloseLocal` 后才重新获取 `Server.mu`。open 自身不持 `s.mu` 调用 core，等待 retiring
的状态只允许在 `s.mu` 外短暂重试。

## 回归

新增真实 Local + WebSocket 服务测试：

- blocked 真实 `OpenData` 期间，无关 lookup 与 create_data 在 2 秒内完成。
- admitted open 让 `beginQuiesce` 等待；barrier 期间新 open 返回 `EBUSY`，lookup 继续。
- 300 ms 截止时间取消 open 后预算/pin 归零，重试成功。
- core 返回后取消会关闭未发布 DataFile，状态表不出现 handle 或共享文件。
- open 在途时关闭 session，迟到发布返回 `EBADF` 且不留下资源。
- 8 个真实并发 opener 经过 core barrier 后共享一个 `sharedFile`，refs 正确。
- `MaxHandles=3` 时第 4 个 open 在 core 前获得 `EMFILE`；pending 预算也与
  `inode.retain`/`create_data` 共用。
- 受控 `CloseLocal` 阻塞时 lookup 继续；retiring victim 可被识别。
- retiring victim 上 unlink、remove、rename 和 rename_entry 均快速返回 `EAGAIN`，
  namespace 名称保持不变；CloseLocal 放行后 unlink 重试成功。
- eviction CloseLocal 失败会清除 retiring、保留缓存对象，后续 open 重试成功。

负向对照在原始 `e4763de`：阻塞 open 时无关 lookup 在 2.022 秒后以
`context deadline exceeded` 失败，确认旧路径存在状态锁串行化。

目标测试与包级门禁：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^TestOpen' -count=5
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -run '^TestOpen' -count=3
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -count=1
```

本机分别约 `3.697s`、`3.515s`、`9.393s`、`26.596s`，全部通过。最终证据在
`git archive 8f91085` 的干净副本叠加本步四个 files 文件后重跑：目标普通/race
约 `3.697s`/`3.515s`，files 普通约 `9.885s`、race `26.596s`；整仓 54 包
`go test -p=2 ./...`、`go vet ./...` 和 `CGO_ENABLED=0` Pure Go build 均通过。

## 未覆盖边界

- 证据是单机 WebSocket/Local + bbolt，不是跨主机、网络分区、掉电或 Raft fencing
  证据，也没有把本步当作集群吞吐结论。
- `create_data`、remove/rename/unlink 的其余慢路径仍在原 `Server.mu` 内；本步只消除
  open 对它们的阻塞，并让 namespace mutation 与 retiring eviction 保持 fail-closed。
- `core.OpenData` 和取得两把锁后的 core 关闭仍可能不响应 context；本步只保证服务端
  状态锁不在 core 等待期间持有。
