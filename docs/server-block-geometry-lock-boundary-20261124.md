# files `block.geometry` 状态锁边界（2026-11-24）

## 结论

`block.geometry` 不再在 `Server.mu` 内调用 `core.EnsureBlockGeometry`。状态锁只负责
会话准入、原有 Quiesce 规则和可写请求的 mutation pin；几何校验/首记录提交及其末尾的
`SyncMetadata` 在锁外执行。`f.mu`、handle 表、plan 表和 lease 表都不参与该路径，
也没有新增 direct lease 探测。

由此消失的是**偶然串行**：一个 volume 打开时的几何校验/元数据 fsync 不再阻塞同
namespace 的 lookup/getattr/readdir/file.stat，也不再阻塞其他 inode 的 create、
create_data、xattr 等短锁路径。几何记录本身的原子性来自 inode 键和确定性字节，不
来自 `Server.mu`。

## 为什么 `SyncMetadata` 不阻止拆分

`fs/core/block_geometry.go` 的顺序是：

1. `namespace.Get(inode)` 读取 entry，校验 `Kind == file`、正数 512 对齐的 `Size`
   与 entry 长度一致、`ChunkSize()` 可表示；
2. 以 inode 为键、以 `"CBV1"` + size + chunk size + 512 生成固定 20 字节记录，先
   `engine.View` 比对；
3. 缺失时查询 `RestoreOrigin`，恢复卷只比对原 inode 的记录；
4. 只有 `!readOnly && len(entry.Chunks) == 0` 才 `engine.Update` 写入首记录；
5. 最后 `return f.SyncMetadata(ctx)`。

`core.FileSystem.SyncMetadata`（`fs/core/access.go`）先按需收割已 detach 的 orphan，
再调用引擎的 `Sync`。bbolt 引擎（`fs/meta/bolt.go`）的语义是：

- `Update` 一旦进入 writer 队列，就等待 writer 回调的最终结果，即使请求 context 被
  取消；注释明确“一旦排队，只有 writer 知道回调提交还是回滚”，因此**几何记录可能
  在 RPC 返回错误前已经提交**。
- `Sync` 先 flush 已接受的更新，再在 `syncMu` 下 `db.Sync()`；并发 `Sync` 由
  `syncMu` 串行，重复 fsync 是安全且廉价的。

因此拆分不需要服务器侧所有权对象或回滚：

- 记录值完全由 `(inode, entry.Size, chunk size)` 决定，两个并发的首次写入写出**相同
  字节**；bbolt 串行化写事务，后写覆盖同值记录仍是同一结果。请求不同 `size` 时在
  步骤 1 就被 `entry.Size != size` 拒绝，不会进入写。
- inode 分配器只前进（`meta.Snapshot.NextInode`），inode 不会复用，删除文件后遗留的
  几何记录不可能被将来的 inode 继承。
- `Update` 已提交但 `SyncMetadata` 失败/取消时，RPC 返回错误，但重试会命中
  `engine.View` 的相等记录、跳过写、再执行一次 `SyncMetadata`；重试是幂等的。
- pin 必须覆盖**整个** core 调用（含末尾 `SyncMetadata`），否则 barrier 可能在
  “几何记录已提交但还未 fsync”时宣告完成。实现用 `defer s.endMutation()` 覆盖全部
  返回路径，包括错误和取消。

## 准入与提交

1. `Server.mu` 下拒绝已关闭服务；随后调用原有
   `blockedByQuiesce("block.geometry", q.ReadOnly)`：barrier 期间可写请求 `EBUSY`，
   只读请求继续（与旧通用路径完全相同的顺序和错误码）。
2. 按原顺序校验 principal、closing 会话与 `MaxHandles` 新会话预算，并 touch session。
3. 仅当 `!q.ReadOnly` 时 `beginMutationLocked`；失败按 `EBUSY` 返回。
4. 复制标量 `inode`/`size`/`readOnly`，释放 `Server.mu`，锁外调用
   `EnsureBlockGeometry`；写请求在返回前 `endMutation`。
5. 返回值仍是 `failure(err)`，errno 映射、成功空响应与不可重放语义不变。

只读请求**不**计入 mutation，也不被 barrier 拒绝：它不能创建也不能修改首记录，末尾的
`SyncMetadata` 只是把已接受的元数据 flush + fsync，和 barrier 自己执行的边界同类。
这条豁免在本次拆分前就存在（旧代码同样允许只读 `block.geometry` 在 Quiesce 下运行），
本次只是让它在锁外执行。注意只读调用同样可能触发 orphan 收割；收割只删除已 detach、
零引用的数据，且旧路径在 barrier 下已有同样行为。

## Quiesce / 全局同步排空

`beginMutationLocked`、`beginQuiesce` 与 `endMutation` 都在同一把 `Server.mu` 下推进：

- barrier 只能在此前已安装 `quiescing=true` 的状态下开始等待；任何更早被准入的可写
  几何校验已经计入 `mutationOps`；
- `Quiesce`/`fs.Client.Sync` 在 barrier 下先等 `mutationOps==0`，之后才逐文件
  `f.mu` Sync 与 FS Sync，因此不会漏掉“core 调用已返回但末尾 fsync 未完成”的窗口；
- 失败或取消的几何校验不会留下计数：`endMutation` 与 `beginMutationLocked` 一一对应。

## 并发与原子性边界

- 记录以 inode 为键、值确定，单条 `engine.Update` 是线性化点；`Server.mu` 不是。
- 几何校验读取的是 `namespace.Get` 的快照；并发的 `file.truncate`/`file.setattr` 和
  其他服务进程的写入在本次改动前就不受 `Server.mu` 串行（handle-data 路径早已持
  `f.mu` 在锁外调用 core）。因此本改动没有引入新的 lost update 类别：并发改变长度
  只会让后续打开以 “stored block geometry differs” 或 “invalid stored block
  volume” 失败关闭，既不会改写数据，也不会静默接受新几何。
- 不获取 `f.mu`：`block.geometry` 从不读取共享 `DataFile`，几何记录也不缓存到
  `sharedFile`，因此不需要与同 inode 的句柄操作排序。
- 角色门禁未变：`mutation()` 仍把 `block.geometry` 视为写方法，只有
  `read_only=true` 时允许 reader；不可写请求依然需要 `client`。
- 首次打开一个尚无记录的卷时，并发的只读校验可能先于写请求的 `engine.Update` 看到
  `ENOENT`，需要调用方重试；旧代码在只读请求先取得 `s.mu` 时同样会这样，本次只是不再
  保证两者的锁先后，不改变“只有可写且无 chunk 的请求能创建首记录”的规则。

## 回归

新增真实 WebSocket + Local 后端测试（`fs/cluster/files/block_geometry_operation_test.go`）：

- `TestBlockGeometryReleasesStateLock`：暂停真实 `EnsureBlockGeometry` 期间，无关
  `lookup` 与 `create_data` 在 2s 内完成；放行后几何成功、mutation pin 归零，只读校验
  可再次通过。
- `TestBlockGeometryQuiesceAdmission`：可写几何调用让 `beginQuiesce` 等待；barrier 期间
  可写请求 `EBUSY`，reader 的只读校验仍成功（验证豁免未收紧）；放行后 Quiesce 才完成。
- `TestBlockGeometryCancellationRecovers`：取消在飞调用返回错误且 `mutationOps` 归零；
  同一 session 重试成功并可通过只读校验。
- `TestBlockGeometryRetryAfterAcceptedFailure`：包装器让第一次调用完成真实 core 提交后
  再注入失败（模拟回复丢失/同步失败）；只读校验证明记录确实已被接受，重试再次通过，
  验证不会创建第二条或产生不同几何。
- 负向对照：临时恢复旧的内联持锁 `case "block.geometry"` 后，
  `TestBlockGeometryReleasesStateLock` 在 2.01s 失败于
  `lookup while block.geometry is blocked: lookup: context deadline exceeded`。

执行结果（共享 worktree，HEAD `fd9c614` 加本步改动）：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run 'TestBlockGeometry' -count=5
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -run 'TestBlockGeometry' -count=5
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -count=1
```

分别约 `0.602s`、`1.824s`、`8.510s`、`25.446s`，全部通过。共享 worktree 随后出现另一
代理未完成的 `fs/cluster/authority/snapshot_image.go`，与 `local_snapshot.go` 重复声明
`decodeSnapshotJournal`，连 `fs/cluster/files`（测试夹具依赖 authority）也无法链接；
该文件不属于本步，未修改。

为区分本步与共享树污染，最终门禁在 `git archive HEAD`（`fd9c614`）的干净副本叠加本步
3 个文件后重跑：目标普通/race 各 5 次约 `0.595s`/`1.810s`，files 包普通/race 约
`8.480s`/`25.740s`，整仓 54 个包 `ok`、0 个 `FAIL`，`go vet ./...` 与
`CGO_ENABLED=0` 纯 Go build 均通过。

## 未覆盖边界

- 证据是单机 WebSocket/Local + bbolt，不是跨主机、网络分区、掉电或 Raft fencing 证据；
  也没有把该改动回填为集群吞吐结论。
- `EnsureBlockGeometry` 内部仍可能等待 bbolt 提交、orphan 收割或 histogram/history 锁；
  本改动只保证这段等待不占 `Server.mu`，不声明 core 调用本身可取消。取消只能让调用在
  已接受更新之前返回；已排队/已提交的更新按 bbolt 原有语义完成。
- 只读调用不 pin 是有意保留的 barrier 豁免；如果将来把只读路径也纳入捕获一致性，需要
  先重新定义 blk 只读打开在 capture 期间的语义，而不是简单加 pin。
