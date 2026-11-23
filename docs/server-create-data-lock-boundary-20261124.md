# files `create_data` 状态锁边界（2026-11-24）

## 结论

`create_data` 不再在 `Server.mu` 内完成真实 `core.CreateData`。服务端先用短锁
准入会话、关闭/Quiesce、handle 预算和 mutation pin，然后在锁外提交 core 的
“创建目录项并发布首个 DataFile”原子操作，最后用短锁复核 session epoch 并发布
handle。core 在 dentry 提交前取得 topology read gate，直到首个 handle 可见才释放，
因此 rename/unlink/inode removal 不能插入 create 与 open 之间；也不再按名称重新
lookup。一个等待 core 元数据/拓扑门的创建不会阻塞无关 lookup、第二次独立
create_data 或 session close。

本步只改变 files 服务端的锁边界和发布协议。它不改变 core namespace 事务、磁盘
格式、direct lease、Writer Lease、Raft/Authority 提交、HTTP 数据计划或确认边界，
也不构成跨节点 fencing 证据。

## pending handle

`create_data` 在进入 core 前分配 handle ID，并将 `pendingHandles` 加一。所有
handle、inode reference 和 open 共用的准入检查都包含该 reservation，因此并发请求
不能在创建返回前突破 `MaxHandles`。`inode.retain` 和另一 `create_data` 同样会看到
已被预留的槽位并返回 `EMFILE`。

成功后在同一 `Server.mu` 区间内把 reservation 原子替换为真实 handle，不会出现预算
瞬时下降的窗口。失败、取消或迟到 session close 通过 deferred 清理归还 reservation。

## 发布协议

1. 短锁检查 closed、Quiesce、principal、closing 会话和新 session 预算。
2. touch session 并保存当前 `sessionEpoch`；检查
   `handles + references + pendingHandles < MaxHandles`。
3. 在 core 调用前生成 handle ID，调用 `beginMutationLocked`，增加
   `pendingHandles`，然后释放 `Server.mu`。
4. 锁外调用真实 `FileSystem.CreateData`。core `CreateFile` 在提交目录项前取得
   `topologyMu` 读锁，在配额、长度属性和首个 core handle 都发布后才释放；拓扑写者
   不能把 create 拆成“目录项已提交、按名称打开却失败”。创建失败时不留下目录项；
   成功返回的数据文件已绑定首次创建的 inode，不再按名称 lookup。
5. 最终短锁复核 closed、session 存在、epoch 指针、principal 和 closing。
6. 若并发的 open 已为这个新 inode 发布 `sharedFile`，则挂接 handle 并关闭本请求的
   重复 DataFile；否则发布本请求的 DataFile、handle 和 `refs++`。
7. 在两个锁内状态更新完成后释放 mutation pin。Quiesce/全局同步因此能等待创建发布
   后再捕获；barrier 期间新的 create_data 返回 `EBUSY`。

未发布 DataFile 使用保留调用方 context value、但脱离已取消 deadline 的 5 秒清理
context。`CloseLocal` 的同步不能由已经过期的请求 deadline 驱动。

## 并发与失败语义

- session close 可在 core 创建期间完成。迟到发布看到轮换后的 epoch 后返回 `EBADF`，
  不安装 handle；已线性化的 namespace entry 保留。
- 请求在 core 前取消不会创建目录项；core 返回后、发布前取消会关闭 DataFile，并释放
  pending 预算和 mutation pin。关闭失败不会被伪装成成功，但当前错误路径没有可重试
  清理队列，底层 DataFile 可能由实际适配器继续持有；调用方必须把 create 结果视为
  不可自动重放。
- open 可在新目录项可见后先发布该 inode。create_data 最终复用它，不建立第二个
  shared DataFile。创建返回的句柄和先前 open 的句柄共享同一 `refs` 计数。
- 另一个 writer 可以等待 core create+open 的 topology read gate，成功后 rename 或
  unlink 新 inode；create_data 返回的句柄仍指向同一 inode，而不是旧名称。
- 达到文件缓存上限时沿用 open 的锁外 eviction：设置 `retiring`，只持 `f.mu`
  执行 `CloseLocal`，成功后才重取状态锁删除仍在 map 中的同一对象。失败保留 victim
  供后续重试。namespace mutation 遇到 retiring 目标继续快速返回 `EAGAIN`。
- 若 eviction 找不到可关闭的 victim，create_data 返回 `EMFILE` 并关闭未发布
  DataFile；目录项已创建的事实按上述线性化规则保留，不会伪造回滚成功。

## 锁序

保持 `Server.mu -> sharedFile.mu` 的获取方向。真实 `CreateData` 和
`OpenData` 不持 `Server.mu`；retiring eviction 的 `CloseLocal` 不持 `Server.mu`；
`remove`、`rename`、`rename_entry` 和 `unlink` 不在 `s.mu` 下等待 `f.mu`。

## 真实回归

新增 core memory-engine 回归：持 `fs.openMu` 将已提交长度属性的 `CreateFile` 停在首个
handle 注册点，确保 namespace mutation 锁已不能代替 topology gate；随后分别启动 rename、
rename-over、unlink 和 inode `Remove`。四者都必须等待 topology read gate，不能返回；
释放 handle 门禁后 mutation 才执行，返回的句柄仍可 `Stat` 原 inode。临时移除
`CreateFile` 的 topology read gate 后，四例都会立即报告 mutation 在发布会前完成，证明
测试不是被 `mutationMu` 空过的假 PASS。

新增 WebSocket + bbolt + Local backend 测试：

- 真实 core `CreateData` 阻塞时，无关 lookup 和第二次 `create_data` 在 2 秒内完成。
- admitted create_data 使 `beginQuiesce` 等待；barrier 期间新 mutation `EBUSY`，
  reader lookup 继续。
- 300 ms deadline 取消后 pending handle 与 mutation pin 归零；同一名称重试成功。
- core 返回后请求取消且 `CloseLocal` 返回 `EIO`：操作不伪成功，server handle/files
  和 pending 预算均为零；测试再显式关闭底层 DataFile。
- core 已创建、session 已关闭时，迟到发布返回 `EBADF`，状态表无 handle/共享文件，
  且已线性化的 namespace entry 仍可读取。
- `MaxHandles=1` 时，in-flight create_data 使第二个 create_data 和 inode.retain
  均返回 `EMFILE`。
- 并发 open 在 create_data 返回前发布同一 inode；最终只有一个 shared file、
  两个活动句柄和 `refs=2`，两个关闭后引用归零。
- core create+open 返回后、server 发布前另一 writer rename 成功；create_data 的
  句柄仍 Stat 到同一 inode 的新名称。

验证命令：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/core -run '^TestCreateFilePublishesHandleBeforeTopologyMutation$' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/core -run '^TestCreateFilePublishesHandleBeforeTopologyMutation$' -count=1
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^TestCreateData' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -run '^TestCreateData' -count=1
CGO_ENABLED=0 GOWORK=off go test ./fs/core ./fs/cluster/files -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/core ./fs/cluster/files -count=1
```

## 未覆盖边界

- 测试是单机、loopback WebSocket、bbolt 和 Local backend，没有跨主机延迟、网络分区、
  Raft fencing 或掉电证据。core topology test 使用真实 Namespace/memory engine，
  不是 WebSocket 端到端故障矩阵。
- `remove`/`rename`/`unlink` 仍在原状态路径内跨 core/Store/Authority 执行；本步只
  移除了 `create_data` 对它们的阻塞。
- core `CreateFile` 在提交 metadata 事务期间持有 topology read gate，会阻止
  rename/unlink/remove；这是避免 create+open 分裂的正确性代价，尚未做高频 create
  与 topology mutation 的正式性能对比。
- core `CreateData`、eviction 已取得 `f.mu` 后的 `CloseLocal`，以及 session close
  取得两把锁后的 core 关闭，仍可能不响应请求 context。
- 未发布 DataFile 的关闭失败会返回失败且不发布 handle，但没有可重试/持久化清理
  所有权；本步只保证不伪成功、server 预算与表项归零，不保证适配器底层句柄立即释放。
- `MaxHandles` 到达文件缓存上限时仍可能出现“namespace entry 已创建、handle 因
  eviction 失败未发布”的确定性错误；调用方按 create 结果未知/不可重放处理，不能
  自动重复创建同名文件。
