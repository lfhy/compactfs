# files `inode.release` 状态锁边界（2026-11-24）

## 结论

远端 retained inode 的 `inode.release` 不再在 `Server.mu` 内调用
`core.InodeReference.Close`。状态锁只用于校验服务、会话、句柄所有权与
capture barrier，并计入一次 mutation；实际引用关闭在锁外执行。成功后再次
短锁核对身份并删除映射，失败则保留映射，客户端可在同一 session/handle 上重试。

该改动只缩短 reference close 阻塞同 namespace 状态表的时间。它不改变 inode
保留/释放的持久化语义、最后 metadata owner 释放触发 orphan reap 的语义、会话
关闭顺序或客户端缓存行为。

## 准入与提交

1. `Server.mu` 下拒绝关闭中的服务、Quiesce barrier、错误 principal、closing
   或超额 session，以及不匹配的 handle。
2. 先验证 reference 的 principal/session/handle 归属，再 touch session；未知
   handle 不会制造一个空 session。
3. `beginMutationLocked` 为锁外关闭计入 mutation。若 capture barrier 已安装则
   返回 `EBUSY`；已准入的 release 会让 `Quiesce` 等待其结束。
4. 复制 `remoteReference` 后释放 `Server.mu`，在锁外调用 `Close(ctx)`。
5. 成功后短锁重新核对 principal/session，再删除引用；失败不删除，保持原
   session/handle 可重试。
6. 已准入 release 与 session close 可能同时关闭同一个 core reference。core
   reference 自身以互斥锁和幂等关闭保护，映射删除只在成功后发生。

## 回归

新增真实 WebSocket + Local 后端测试：

- `TestInodeReleaseReleasesStateLockAndCancels`：暂停 reference Close 时无关
  Create/Lookup 仍进展；取消返回错误、引用和 session 保留；随后重试成功并清零
  mutation pin。
- `TestInodeReleaseDrainsBeforeQuiesce`：已准入 release 在 capture 前被排空。
- `TestInodeReleaseRejectsQuiesce`：barrier 期间新 release 返回 `EBUSY`，解除后
  可成功。
- `TestInodeReleaseUnknownHandleDoesNotCreateSession`：缺失 handle 返回
  `EBADF`，不新增 session。

执行结果：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run 'TestInodeRelease' -count=3
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -run 'TestInodeRelease' -count=5
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -count=1
```

结果分别约 `0.348s`、`1.728s`、`8.116s`，全部通过。

## 未覆盖边界

- `core.InodeReference.Close` 本身可能继续等待 `topologyMu`、存储 I/O 或
  orphan 清理；本改动只保证这段等待不占 `Server.mu`，不声明 core close 可取消。
- 本回归是单机 WebSocket/Local 故障注入，不是跨主机网络分区、物理掉电或
  Raft fencing 证据。
- 客户端 `mutation()` 未把 `inode.release` 计入需要失效的元数据版本；这是原有
  行为，本提交没有扩大缓存失效协议。
