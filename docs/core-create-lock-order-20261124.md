# core create 锁序（2026-11-24）

## 结论

`FileSystem.CreateFile` 先取 `topologyMu.RLock`，再取 `quotaSync.RLock`。两者都在
一次 `Namespace.CreateSizedAdmitted` 事务前后覆盖，创建成功后在同一 topology 读锁
下发布首个 Handle。顺序不能交换。

本步只修 mutex 获取顺序。namespace 事务、quota 准入/回滚、卷格式、确认边界、
Raft/Authority 提交和导出协议都没有改变。

## 死锁环

四个真实代码路径构成一个环：

| 位置 | 持锁 | 等待 |
| --- | --- | --- |
| `fs/core/file.go` `CreateFile` | `quotaSync`（读） | `topologyMu`（读） |
| `fs/core/orphan.go` 收割 | `topologyMu`（写） | 打开 `h.mu` 或 staging `state.mu` |
| `fs/core/writeback.go` 写回错误 | `h.mu` | `quotaSync`（写，`reconcileQuota`） |
| `fs/core/staging.go` staging 错误 | `state.mu` | `quotaSync`（写，`reconcileQuota`） |

reaper 需要 `topologyMu` 写锁才能收割已无引用的 orphan；它对单个 inode 的进度检查
需要 `h.mu`/`state.mu`。写回或 staging 错误路径在这两个锁内调用 `reconcileQuota`，
后者要 `quotaSync` 写锁。反过来，如果 create 先拿 `quotaSync` 再等 `topologyMu`，
就形成 `quotaSync → topologyMu → h.mu/state.mu → quotaSync`。

触发条件不需要高频写：一个已 unlink 但仍打开、且有在途失败写回的 inode，加一次
并发 create 即可。mutex 等待不受 context 取消影响，因此表现为挂起而不是错误。

固定为 `topologyMu → quotaSync` 后，create 与 reaper 的获取方向一致；reaper 与
写回路径的 `topologyMu → h.mu → quotaSync` 链也不再被 create 反向闭合。

## 回归测试

`TestCreateFileWaitsOnTopologyBeforeQuotaBarrier` 直接测锁序：

1. 测试先拿 `topologyMu` 写锁，启动 `CreateFile`；
2. 用 `quotaSync.TryLock` 证明 create 在等 topology 时没有占着 quota barrier；
3. 启动 `reconcileQuota`，证明它不必等 create 的 topology 等待；
4. 释放 `topologyMu`，create 必须正常完成。

负控：把两行锁获取换回旧顺序后，同一测试在约 3.16 s 处失败。

```text
--- FAIL: TestCreateFileWaitsOnTopologyBeforeQuotaBarrier (3.16s)
    create_topology_test.go:414: CreateFile held the quota barrier while waiting for the topology gate
FAIL	github.com/lfhy/compactfs/fs/core	3.162s
```

恢复新顺序后，`-count=5` 全部通过（约 0.76 s）。

## 未覆盖

- `TryLock` 探针验证的是顺序，不是完整的三线程交错；reaper/写回路径的端到端
  故障注入仍由各自的 staging/writeback 测试覆盖。
- 本步不引入跨进程或跨节点锁，也不改变 Lease/Fencing 语义。

