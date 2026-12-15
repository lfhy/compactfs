# 兼容 HTTP 写入的完整前台区间

本步为 `local-export` 的兼容 `write.plan` + `file.write` 路径补上最后一段前台
调度区间：服务端在读取正文前调用可选 `core.ForegroundWriteActivity`，直到该次
`DataFile.WriteAt` 完成并写回 ACK 后才释放。此前 core 只覆盖 raw 准入/提交，
正文传输本身不刷新 quiet window，后台编码可能在两次远端写之间插入。

实现边界：

- `FileSystem.BeginForegroundWrite` 只增加/减少原子前台计数并刷新活动时间，
  不获取任何全局锁，不改变命名空间、CAS、Lease/Fencing、Sync、fsync、ACK 或
  崩溃恢复。
- 计数仅影响 `stagedQueue` 的本地延迟；`UnderPressure` 仍可绕过延迟退休 pin，
  不会与 raw 准入形成等待环。
- 非 staging core 返回空操作；其它 Access 实现不实现该可选接口时保持原行为。
- HTTP 取消/失败路径的 defer 与正常路径共用幂等 release，不会下溢计数。

验证：`fs/core`、`fs/cluster/files` 受影响包测试通过；新增 HTTP 活动区间回归。
本步没有重跑 FIO、固定副本、RAID/EC 或长测，也不产生吞吐结论。
