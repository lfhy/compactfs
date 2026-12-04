# Meta HashiCorp iptables/netns majority isolation（2026-12-04）

本步在当前 HEAD `6d84b2d2` 运行已有的真实 Linux 多进程门禁 `TestMetaHashiCorpIptablesNetworkIsolationNetNS`，没有修改产品代码。测试以 root 在三个独立 network namespace 中启动三 Meta HashiCorp Raft 进程和三 Data 进程，iptables 只丢弃测试拥有的 HashiCorp Raft 端口；HTTP/诊断端口保持可达。所有目录和短 TMPDIR 位于 disk4，用户 `/data1`、engine2 和其他服务未触碰。

普通执行命令为 `CGO_ENABLED=0 GOWORK=off go test ./cmd/server -run '^TestMetaHashiCorpIptablesNetworkIsolationNetNS$' -count=1 -v`，耗时 9.072s；race 执行为 `CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server -run '^TestMetaHashiCorpIptablesNetworkIsolationNetNS$' -count=1 -v`，耗时 9.653s。普通与 race 的完整日志分别保存在隔离根，SHA-256 为 `5ec6b9017717c7f5273b9ac0a3f288fb87c9ed5af9cfd8fefb24645c9b57b760` 和 `3e17019ce6bebb3b428db7678bc921af6a29dc6bbe4f15cb2cecd137fb87ff11`。测试使用的当前产品 ELF `bin/compactfs` SHA-256 为 `587662de849141ad634130462001db7273a27b332b343aaf9341c1d2575d4807`。

测试依次隔离一个 follower、两个 follower、旧 leader 的 HashiCorp Raft 端口，并核对：

- 进程和 Data 副本仍存活，隔离 follower 的 HTTP 状态仍可访问；少数派不能确认新写入。
- 替代 leader 在多数派上提交后，旧 writer 在 lease 到期前收到 fencing/`ESTALE`，旧 mapping、namespace watermark 和基线对象保持不变。
- 恢复并重启隔离成员后，新 leader 的 replacement cut 被追齐；旧 leader 的 live stale 写仍被拒绝，原计划在 native admission 前被拒绝。
- 最终 `Last=Committed=Applied=50` 且 head hash 收敛；测试退出和资源清理成功，内部 namespace 工件已删除，外层原始日志保留。

这是真实同宿主 namespace/iptables 证据，证明当前产品在受控多数派丢失和恢复窗口中的 fail-closed 行为；它不是跨物理机、掉电、正式性能或完整 operator drain/fence 资格。weighted Auth 仍缺旧进程存活的 veth 隔离后 stale mutation 窗口，下一步单独补测，不把本步 Meta 结果外推到 Auth 或跨机。
