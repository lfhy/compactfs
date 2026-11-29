# Meta HashiCorp 独立 Raft 端口 iptables 门禁（2026-11-30）

本步新增 `TestMetaHashiCorpIptablesNetworkIsolationNetNS`。它在三个自有 Linux network namespace 中启动真实 Meta/Data 进程，HashiCorp mTLS Raft 使用每成员独立端口，HTTP 仍使用共享服务端口。测试只在每个自有 namespace 建立带随机 token 的 iptables chain，并用 `-w 5` 在 INPUT/OUTPUT 上丢弃目标 HashiCorp 端口；没有修改宿主机规则、没有关闭 veth，也没有使用进程内 relay。

测试覆盖：

- 单 follower 的 HashiCorp 端口双向 DROP；该 follower 进程仍存活且 `/replicaz` HTTP 状态可读，leader 与另一成员提交新文件，而隔离成员的 `Last/Committed/Applied/HeadHash` 保持原 cut。
- 两 follower 同时隔离；leader 失去 `Active`，新 mutation 被拒绝且 leader 的四项 cut 不变。DROP chain 的 packet counter 必须大于零。
- 放行后三个成员四项 watermark 精确收敛；随后隔离仍存活的旧 leader，替代者选主，旧 leader 恢复连接后的第一笔 direct 写 fail-closed，追赶后重启读回与 native admission 继续通过。

验证绑定：

- 测试源码 SHA256：`530e8afdf223e24669d21f728e6f965fb90fdb602d7936cc2e2bc9be15bcc722`。
- 产品 ELF `/root/compactfs/bin/compactfs` SHA256：`abfcb34b19305bd093fc705c0ce9bfe2a377b8b24f2a12fa092e09014af47263`，来源 HEAD `655e49cd`。
- 按提交前硬约束重新 `CGO_ENABLED=0 GOWORK=off go build -trimpath` 后的最终 ELF SHA256 为 `5a641f0b0ee7bd18e16d409cf9a5879d5c7a2d709adbe1c6f1ef6c5e1a1b20c9`；上述运行记录保留实际测试时使用的旧构建哈希。
- 普通运行：`CGO_ENABLED=0 GOWORK=off`，disk4 隔离根 `cpfs-iptables-run-20261130-4`，9.440 秒，PASS。
- race 运行：`CGO_ENABLED=1 GOWORK=off go test -race`，disk4 隔离根 `cpfs-iptables-race-20261130`，9.385 秒，PASS。
- 所有临时数据和 `TMPDIR` 位于 `/srv/compactfs-xfs/disk4`；测试需显式设置 `COMPACTFS_META_HASHICORP_IPTABLES_NETNS=1`，不会默认运行。

这是真实同宿主 Linux namespace/veth/iptables 的进程证据，证明范围不超过该环境；它不能替代跨物理机网络隔离、物理掉电、默认 engine 切换或完整 weighted WAL/native migration/rollback。weighted Raft 与 HTTP 共用 `--listen`，因此本测试不对 weighted 端口做伪造的“Raft-only” DROP。
