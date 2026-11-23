# files `link` 状态锁边界（2026-11-24）

## 结论

`link` 不再在 `Server.mu` 内调用 `core.Link`。状态锁只负责会话准入、原有 Quiesce
拒绝、活动 direct lease 探测和 mutation pin；新 dentry、inode/目录时间戳与 change
记录在锁外由 `meta.Namespace.Link` 的 `mutationMu` 原子提交。`f.mu` 不参与该路径。

由此消失的是**偶然串行**：一个慢 link 提交不再阻塞同 namespace 的 lookup/getattr/
readdir/file.stat，也不再阻塞其他 inode 的 create、create_data、xattr 等短锁路径。

## 原子性来源

- `meta.Namespace.Link`（`fs/meta/links.go:201`）在同一 `mutationMu` 临界区内完成
  目标/父目录存在性、目录类型、重名、Nlink 上限校验，写入 dentry、inode 与父目录
  时间戳，发布 RAM 状态并记录 change；线性化点是该锁和底层存储事务，不是
  `Server.mu`。
- `core.Link`（`fs/core/links.go:11`）只在启用 `WithHistory` 时先做 journal
  checkpoint，然后调用一次 namespace；它不读写 handle、plan、reference 表，也不缓存
  entry，因此不需要 `f.mu`。
- 返回 Entry 经原有 `stripEntry` 去除 chunk 列表，`Nlink` 来自发布后的 namespace
  快照（`setSnapshotNlinks` 按 dentry 数重算）。

## 准入与提交

1. `Server.mu` 下拒绝已关闭服务，调用原有 `blockedByQuiesce("link", q.ReadOnly)`：
   capture、filesystem sync 或 metadata sync barrier 期间返回 `EBUSY`。
2. 按原顺序校验 principal、closing 会话与 `MaxHandles` 新会话预算，touch session。
3. 保留原有 direct lease 门禁：目标 inode 存在共享 `sharedFile` 且 `liveLease` 为真
   时返回 `EAGAIN`，不进入 core。
4. `beginMutationLocked` 计入 mutation（barrier 期间 `EBUSY`），复制标量
   `inode/parent/name` 后释放 `Server.mu`；锁外调用 `fs.Link`，`defer endMutation`
   覆盖成功、失败和取消。
5. 失败或取消不会遗留 pin 或半发布名字：core 事务失败即未写入 dentry；客户端本来
   就不能自动重放不可重放的 mutation，未知结果需要调用方自行判定（重试可能得到
   `EEXIST`，与本次改动前一致）。

## direct lease 窗口

探测仍在 `s.mu` 下完成，`EAGAIN` 语义、角色门禁和错误码不变。探测之后、提交之前
到达的新 direct 写 lease 仍可与 link 重叠，这是有意保留的良性窗口：link 只推进
inode 与目录版本，`direct.commit` 会在完整外部版本复核处 fail closed（版本冲突），
不会用旧基线覆盖更新的元数据。本改动没有扩大 lease 范围，也没有把探测改成异步。

## 与 unlink/remove/rename 的并发

- `meta.mutationMu` 线性化 link 与 unlink/remove/rename：最终名字集合与 Nlink 仍是
  某个合法串行顺序的结果，不会出现非法 dentry 或丢 inode。
- 服务器侧 unlink 在 `Nlink <= 1 && refs == 0` 时执行 `CloseLocal` 并从 `s.files`
  删除缓存；那只是关闭本进程的 core File 句柄，不删除 namespace 数据。并发 link 只会
  改变最终的 Nlink/名字集合，缓存缺失时后续 open 会重新打开。
- 本步不改变 unlink/remove/rename 自身仍在长锁内的现状，也不声称它们已可并发。

## 回归

新增真实 WebSocket + Local 后端测试（`fs/cluster/files/link_operation_test.go`）：

- `TestLinkReleasesStateLock`：暂停真实 `Link` 提交期间，无关 `lookup` 与
  `create_data` 在 2s 内完成；放行后回复 inode/Nlink=2/name 正确，按名字 lookup 得到
  同一 inode。
- `TestLinkQuiesceAdmission`：已准入 link 让 `beginQuiesce` 等待；barrier 期间新 link
  返回 `EBUSY`，reader 的 lookup 继续成功；放行后 Quiesce 才完成，mutation pin 归零。
- `TestLinkCancellationRecovers`：用 300ms 请求 deadline 让服务端 handler 在真正阻塞
  期间收到 context 取消（RPC frame 携带 deadline，`fs/cluster/rpc.go` 以
  `context.WithDeadline` 派生 handler ctx，客户端本地放弃不会发送取消帧）。包装器在
  放行后再次检查 `ctx.Err()`，因此取消确定发生在 core 提交之前；错误返回后 pin 归零，
  同名重试成功且 Nlink=2。
- `TestDirectLeaseBlocksLink`：`direct.begin` 持有 inode 写 lease 时另一客户端 link
  返回 `EAGAIN`；关闭该句柄（撤销 lease）后 link 成功且 Nlink=2，证明探测语义未放宽。
- 负向对照：临时恢复旧的内联持锁 `case "link"` 后，
  `TestLinkReleasesStateLock` 在 2.01s 失败于
  `lookup while link is blocked: lookup: context deadline exceeded`。

执行结果：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run 'TestLink|TestDirectLeaseBlocksLink' -count=5
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -run 'TestLink|TestDirectLeaseBlocksLink' -count=5
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -count=1
```

共享 worktree（`3a8e8d0` 加本步改动）分别约 `2.106s`、`3.374s`、`9.142s`、
`26.324s`，全部通过；同树 `go test ./...` 为 54 包 `ok`、0 `FAIL`，`go vet ./...`
与纯 Go build 通过（该树同时含另一代理未提交的 authority snapshot 改动，不能单独归因
本步）。取消用例额外做目标 `-count=50`（`20.975s`）与 `-race -count=10`（`5.765s`）
压力复跑，未再出现取消/提交竞态。

为排除该共享改动，最终门禁在 `git archive 3a8e8d0` 干净副本叠加本步 3 个 Go 文件后
重跑：目标普通/race 各 5 次约 `2.115s`/`3.382s`，files 包普通/race 约
`9.140s`/`26.534s`，整仓 54 包 `ok`、0 `FAIL`，`go vet ./...` 与
`CGO_ENABLED=0` 纯 Go build 均通过。

## 未覆盖边界

- 证据是单机 WebSocket/Local + bbolt，不是跨主机、网络分区、掉电或 Raft fencing 证据；
  也没有把该改动回填为集群吞吐结论。
- `core.Link` 仍可能等待 history journal/topology 锁或底层引擎提交；本改动只保证这段
  等待不占 `Server.mu`，不声明 core 调用本身可取消。已进入存储事务的提交仍按引擎原有
  语义完成。
- link 与并发 truncate/write 的 inode 版本关系仍由 direct/外部版本复核保证；本步没有
  新增版本字段或 CAS 语义。
