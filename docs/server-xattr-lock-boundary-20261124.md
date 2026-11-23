# files `setxattr`/`removexattr` 状态锁边界（2026-11-24）

## 结论

`setxattr` 与 `removexattr` 不再在 `Server.mu` 内调用 `core.SetXattr` /
`core.RemoveXattr`。状态锁只负责会话准入、原有的 active direct lease 探测和
capture 计数；单条属性记录的提交在锁外执行。`f.mu` 依然不参与该路径。

由此消失的是**偶然串行**：一个慢属性提交不再阻塞同 namespace 的
lookup/getattr/readdir/file.stat 等只读准入，也不再阻塞其他 inode 的
create/symlink/retain 之类的短锁路径。元数据写者之间仍按 namespace 存储自身的
`meta.Namespace.mutationMu` 串行——那是原子性的权威点，不是本层锁的副作用。

## 准入与提交

1. `Server.mu` 下拒绝关闭中的服务、已安装的 Quiesce barrier、错误 principal、
   closing 会话与超额新会话，并 touch session（与旧通用路径顺序一致）。
2. 保持原有 lease 门禁：若该 inode 已有共享 `sharedFile` 且存在活动 direct
   写 lease，返回 `EAGAIN`，不进入 core。
3. `beginMutationLocked` 为锁外提交计入 mutation：capture barrier 期间新请求
   返回 `EBUSY`；已准入的提交会被 `Quiesce`/全局 `sync` 排空。
4. 复制 `inode`/`name`/`value`/`flags` 后释放 `Server.mu`；锁外调用
   `SetXattr`/`RemoveXattr`，`endMutation` 在返回前执行。
5. 失败不需要回滚映射：xattr 没有服务器侧句柄、计划或引用表项，客户端收到错误
   后可直接重试，重试成功才改变属性。

## 原子性来源

- `fs/meta/xattr.go` 的 `Namespace.mutateXattr` 取 `n.mutationMu` 写锁，并在同一
  临界区内核对存在性、名字/值合法性、`XATTR_CREATE`/`XATTR_REPLACE` 语义与
  最终写入。`SetXattr`/`RemoveXattr` 两条 RPC 都汇入该函数，因此单条属性变更
  不会因为离开 `Server.mu` 而变成读改写竞态，也不会丢更新。
- 版本令牌由 meta 随属性变更推进；`version_integration_test` 覆盖 xattr 推进
  条件版本。
- 该拆分不改变 core 上层的 history 语义：启用 WithHistory 时 `mutateXattr` 仍
  先取 `f.history.topology` 并写检查点，只是这段等待不再占用 `Server.mu`。

## direct lease 门禁未放宽

- 探测仍在 `s.mu` 下完成，`EAGAIN` 语义、角色门禁与错误码不变；
  `TestDirectLeaseBlocksXattrMutation`（既有回归）继续覆盖 set/remove 被活动
  lease 拒绝、读者仍可读取旧值。
- 残留窗口是有意保留且良性的：探测之后、提交之前到达的新 direct 写 lease 可以
  与本提交重叠。lease 保护的是数据窗口；属性提交只推进 inode 版本，`direct.commit`
  在外部元数据准入处复核版本，冲突时 fail closed 返回版本冲突而不是覆盖
  更新的元数据；只有持久 lease 撤销才映射为 `ESTALE`。本提交没有扩大 lease
  范围，也没有把探测改成异步。

## 回归

新增真实 WebSocket + Local 后端测试（`fs/cluster/files/xattr_operation_test.go`）：

- `TestXattrMutationReleasesStateLock`：暂停真实 `SetXattr` 期间，无关
  `create_data`、同 inode 的另一条 `setxattr`、`lookup` 与 `getxattr` 都在 2s
  内完成；放行后值可读回，mutation pin 归零。
- `TestXattrMutationQuiesceAdmission`：已准入提交让 `beginQuiesce` 等待；
  barrier 期间新 `setxattr`/`removexattr` 返回 `EBUSY`；提交完成后 Quiesce 才
  返回。
- `TestXattrMutationCancellationRecovers`：取消在飞提交返回错误且不消耗
  mutation 预算（`mutationOps` 归零），随后同一 session 重试成功，读回新值，
  `removexattr` 后再次读取得到 `ENODATA`。
- 负向对照：临时恢复旧的内联持锁 case 后，
  `TestXattrMutationReleasesStateLock` 在 2.01s 失败于
  `create while setxattr is blocked: create_data: context deadline exceeded`。

执行结果：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run 'TestXattrMutation' -count=5
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -run 'TestXattrMutation' -count=5
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -count=1
```

结果分别约 `0.596s`、`1.721s`、`8.460s`、`25.127s`，全部通过；整仓
`go test ./...`、`go vet ./...` 与 `CGO_ENABLED=0` 纯 Go build 也通过。

## 未覆盖边界

- 本改动按设计**不**获取 `f.mu`：xattr 与同 inode 的 handle 数据操作可以并行，
  尚无基准证明该并行对吞吐的实际收益。
- `core.SetXattr`/`RemoveXattr` 本身仍可能等待 namespace 引擎提交、history
  topology 锁或 backend I/O；本改动只保证这段等待不占 `Server.mu`，不声明 core
  调用可取消。
- 证据是单机 WebSocket/Local 故障注入，不是跨主机网络分区、物理掉电或 Raft
  fencing 证据；也未把该改动回填为集群吞吐结论。
