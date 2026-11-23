# files namespace create 状态锁边界（2026-11-24）

## 结论

`create`、`mknod`、`symlink` 不再在 `Server.mu` 内执行 core 元数据提交。
状态锁只负责服务、会话、Quiesce 与 mutation barrier 的准入；实际的 namespace
create 在锁外运行。这三种操作只新增目录项，不读取 open handle、transfer plan
或 writer lease 表；同名冲突由 namespace/meta 的原子提交处理。

该改动不改变 Gate、认证、writer 角色、协议字段、metadata 格式或持久化边界。

## 准入与 barrier

1. `Server.mu` 下检查服务 closed、Quiesce、session principal/closing 和会话
   上限，然后 `touchSession`。
2. `beginMutationLocked` 为锁外元数据提交计入 mutation。
3. 释放状态锁后调用 `Create`、`CreateDevice` 或 `Symlink`。
4. 成功/失败响应仍保留原 `reply.Entry` 与 errno 映射。
5. 已准入提交会被 filesystem sync/Quiesce 排空；barrier 期间新 create 返回
   `EBUSY`。因此 capture 不会跨过仍在提交的目录项创建。

## 回归

`namespace_create_operation_test.go` 使用真实 WebSocket/Local 后端：

- `TestNamespaceCreateReleasesStateLock`：阻塞真实 `Create` 时，无关
  `create_data`、`symlink` 和 `lookup` 均在 2 秒内完成；放行后目录项可见，
  mutation pin 归零。
- `TestNamespaceCreateDrainsBeforeQuiesce`：在飞 create 使 Quiesce 等待；
  barrier 期间新 create 返回 `EBUSY`；放行后 create 成功且 barrier 完成。
- `TestSymlinkAndDeviceCreatePaths`：新路径保留 symlink kind/uid/gid/target
  以及 char-device 的 rdev，随后可 lookup。

目标普通 `-count=5`、race `-count=5` 和 files 全包分别约 `0.577s`、
`1.747s` 和 `7.999s`，全部通过。独立整仓门禁结果记录在提交说明和研发笔记。

## 未覆盖边界

- 本测试是单机 WebSocket/Local 故障注入，不是跨主机网络分区、物理掉电或
  Raft fencing 证据。
- 会话可在已准入 create 提交期间关闭；提交照常完成，客户端仍需按“结果未知
  的 create 不自动重放”处理。该语义与原通用路径一致。
- rename/unlink/link/remove/open/create_data 仍需访问 lease、shared file 或
  handle 表，继续保留串行路径。
