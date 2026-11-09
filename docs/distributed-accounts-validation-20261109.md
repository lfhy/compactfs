# 跨物理机账号与服务回归

2026-11-09 在本机与免密 SSH 主机 `192.168.41.100` 上运行真实产品进程和 FUSE。本机运行三个对等 Gateway、独立 Auth、单 Meta 和两个 Data，远端运行第三个 Data；bulk 通过产品 HTTP 直接跨机，SSH 仅负责分发与进程生命周期。两台物理机上的三个 Data 用于协议回归，不代表三个独立物理故障域。

使用 raw、1MiB chunk、8MiB 确定数据集，direct/proxy 两种路由；确认边界为 RF3 对象持久化及 Meta 本地 namespace/placement 同步，本轮没有 Meta standby。完整条件、二进制 BLAKE2b、数据校验、工作目录及检查项见[JSON](distributed-accounts-validation-20261109.json)。逐负载墙钟只记录功能回归耗时，不能作为持续带宽指标。

通过的场景：

- 三网关对等 join、公共/端口实例 TOML 和重启后 peers 恢复。
- 两个 AK 共享同一空间，不同空间相同路径与 inode 隔离；reader 拒绝修改，错误 SK 和空间声明在挂载发布前失败。
- Auth SIGKILL 时新认证与新 STS 拒绝，重启后恢复；Gateway 和 Meta SIGKILL 后重新注册、重挂并校验原数据。
- 在线创建空间与两组 AK，配额拒绝增长；轮换和禁用在 `--wait` 全节点持久 ACK 后拒绝已有会话的新操作，重新启用和增加配额后新认证可读写。
- 空间改名保持稳定 ID、数据和旧客户端配置，Meta 重启后仍可重挂；管理员自轮换使用新配置完成撤销确认，旧管理员认证失败，新管理员仍可管理。

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
python3 scripts/verify-gateway-cluster.py \
  --remote-host 192.168.41.100 --local-address 192.168.68.254 \
  --namespaces --accounts --mib 8 --report /data1/cpfs-crosshost-new-report.json
```

脚本使用新的归属目录，仅卸载和停止自身创建的挂载、进程；保留运行证据。主备真实进程隔离与自动切换由 `cmd` 的 `TestMetaSupervisorRealFenceReplacementAndClientReconnect` 单独覆盖，需设置 `CPFS_SUPERVISOR_BINARY`；RF3 修复和迁移见[两物理机维护报告](cluster-maintenance-validation-20261109.md)。

收尾阶段使用包含完整传输门禁及停机所有权的构建再次通过上述全部检查，原测量保留；新 hash、原始报告及最终代码检查见[收尾验证](distributed-release-validation-20261109.md)。
