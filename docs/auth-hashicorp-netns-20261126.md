# Auth HashiCorp network namespace gate (2026-11-26)

新增的 Linux opt-in gate `TestAuthHashiCorpNetworkIsolationNetNS` 在自有
bridge/veth 和三个 named network namespace 中启动三个真实 `AuthServer` 子进程，
使用真实 TCP/mTLS HashiCorp transport。测试只管理 `/srv/compactfs-xfs/disk4`
下的临时目录和本次创建的网络设备，不改宿主 firewall/routes，也不触碰 `/data1`。

验证顺序为：

1. 单 follower veth down 后，HTTP/Raft 均不可达但该进程仍存活；两节点多数派继续提交 namespace；恢复后日志状态和 catalog 收敛。
2. 双 follower veth down 后，旧 leader `/healthz` 失去 ready，namespace mutation 被拒绝；恢复网络后继续选主。
3. 终止旧 leader、由剩余成员选出替代 leader并提交新 namespace；旧 Auth 进程以同一 state path 重启，`/replicaz` 的 `Last/Committed/Applied/HeadHash` 追到重启前提交点，catalog 保留已提交对象。

真实运行命令：

```bash
COMPACTFS_AUTH_HASHICORP_NETNS=1 \
CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=0 GOWORK=off \
go test ./cmd/auth -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -v
```

该轮 PASS（约 5.97s）。同一 harness 使用 `CGO_ENABLED=1 GOWORK=off go test -race`
复跑 PASS（约 7.14s）；race 覆盖测试控制面和 Auth 子进程。两轮结束后 owned
process、bridge 和 namespace 均清理干净（`ip netns list` 为空）。

这是同一宿主 Linux 内核的真实多进程网络隔离证据，不能升级为跨物理机交换机故障、
整机掉电、native/WAL target-state 迁移或 HashiCorp 生产切换资格；这些仍需外部
operator 的 stop/fence/start/rollback 和真实跨机/掉电演练。
