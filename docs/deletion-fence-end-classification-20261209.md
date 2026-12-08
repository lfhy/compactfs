# 删除围栏 End 的状态分类与关停阻塞修复（2026-12-09）

基线：`250bb9b4`（三进程删除围栏测试已证明 begin/status/publication/end，但旧 leader
仍不参与选主切换）。本步属于 W4b-3 的前置修复：让 GC 收尾在 leader 已经失效时
**立即失败**，而不是把 graceful shutdown 串行拖到 30s 清理预算。

## 一、真实现象

持有在线 GC 的 leader 被 SIGSTOP、其余两 Meta 选出新 leader 后，SIGCONT 旧 leader
并 SIGTERM 关停，进程 10 秒内没有退出；测试 fixture 只能补杀并记录
`meta-1 did not exit after terminated`。

SIGQUIT goroutine dump 给出唯一阻塞链（meta-1）：

```
goroutine 1  [select]  fs/cluster.(*RPCServer).Close
  ← fs/cluster/files.(*Server).Close
  ← cmd/server.closeNamespaceOwned → namespaceServices.Close
  ← closeMetaFileRuntime → Authority.Close
goroutine 525 [select]  cmd/server.endDeletionFenceWithRetry
  ← freezeWithDeletionFence.func17.1 ← Store.GC（RPC handler 仍存活）
```

原因：旧 leader 上的 GC 在 defer 里调用 `EndDeletionFence`。失去 leader 角色后该方法
返回 `ErrNotReady`，而 `endDeletionFenceWithRetry` 把 **所有** `ErrNotReady` 当作
“cut 暂不稳定”做 10ms→250ms 退避重试；30s cleanup deadline 内不可能成功。RPC
handler 因此一直占着 Files RPC server 的 WaitGroup，`RPCServer.Close` 无法 join，
`Authority.Close` 与进程退出全部被推迟。

代码注释原本就写着“lost leader 立即失败”，实现与新分类不一致。

## 二、修复

`Authority.EndDeletionFence` 在 Authority gate 内先做三档分类：

| 本地状态 | 返回 | 语义 |
| --- | --- | --- |
| `role != leader` | `ErrNotLeader` | 本实例不能再提案，重试无意义 |
| 未 `Active` / 未 `Ready` | `ErrNotReady` | 需要恢复/激活，重试无意义 |
| `Pending` 或 `last/committed/applied` 不一致 | `ErrUnstableCut` | 唯一的可重试 cut 变化 |

`endDeletionFenceWithRetry` 只重试 `ErrUnstableCut`。没有放宽任何自动清除语义：
mismatch、closed journal、lost leader 仍然硬失败，围栏保持 active，必须
operator 用精确 `id+epoch` 结束。

## 三、验证

- `fs/cluster/authority`：真实两节点复制 fixture 中，follower 的 `EndDeletionFence`
  返回 `ErrNotLeader`（且不是 `ErrNotReady`/`ErrUnstableCut`），journal
  `last/applied/head_hash` 不变，不产生提案。
- `cmd/server`：`newMetaGateNetwork` 的真实三 voter TCP weighted 集群里，对 follower
  调用 `endDeletionFenceWithRetry` 在 1s 内返回 `ErrNotLeader`，leader 上的围栏
  保持不变并可被精确 end；旧实现会在 5s context 上耗尽。
- 三进程生命周期：修复后 `TestMetaDeletionFenceReplicatesAcrossProcesses`
  `-count=3` 全部 PASS（3.47s / 3.25s / 3.25s），SIGTERM 后旧 leader 正常退出；
  server 侧日志明确记录
  `... remains active ... metadata authority is not the active leader`。

## 四、边界

- 本步只修 End 的状态分类与有界重试；不改变 begin、围栏格式、apply 语义或快照字段。
- 仍要求 operator 显式结束围栏；没有 TTL、没有自动 rollback。
- 同宿主多进程证据；跨物理机、物理掉电与 24h retention 仍 OPEN。
