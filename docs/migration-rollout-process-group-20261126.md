# Migration rollout process-group cancellation (2026-11-26)

`MigrationRollout` 的 stop、fence、start、confirm 和 rollback command 都是 operator
提供的直接 argv。Linux 上每个命令启动前设置独立 process group；其 operation context
超时或上层取消时，协调器向该 group 发送 `SIGKILL`，避免命令派生的 helper 继续持有
输出描述符或执行生命周期动作。`WaitDelay` 仍保留为异常 pipe 生命周期的最后边界。

`TestMigrationRolloutCancelsCommandProcessGroup` 启动真实 test binary 子进程，再由它
派生孙进程；150ms operation timeout 后验证孙进程不再存活。普通和 `-race` 均通过，且
既有 MigrationRollout 成功/重试/rollback 测试继续通过。非 Linux 构建保留 `os/exec`
默认取消，当前 process-group 证据仅限 Linux。成功命令不会自动杀掉其脱离 group 的
daemon；operator 仍须为 stop/start 提供真实服务生命周期和 drain/fence 证明。

这项修复只约束本机外部命令的取消与清理，不证明命令内容真的完成 Meta/Auth/native
drain、旧 writer 的跨节点 fence、WAL/native 转换、跨目录原子性、跨物理机网络或掉电
恢复；这些仍需真实 operator 演练和独立证据。
