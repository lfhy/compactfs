# MigrationRollout HashiCorp 全成员状态读回（2026-12-05）

`MigrationRollout` 的 state8 `target_confirming` 阶段在调用 whole-transition collector 前，使用已有认证控制端点逐一读取 target manifest 中的每个 HashiCorp 成员。读回只发送空的 `authority.migration.status` 请求，不写 Raft、不发送 barrier，也不授予 serving。

协调器先把 endpoint 返回的 `Status` 绑定到 manifest 中的 NodeID、PeerNodeID、incarnation、epoch、cluster 和 `hashicorp-raft` consensus，再由 `ValidateHashiCorpMemberStatusSetWithOptions` 校验固定成员集合、稳定 `Last == Committed == Applied`、无 pending、统一 term/LeaderID 和唯一 leader。只有 elected leader 同时 `Ready`、`Active`、`VotingReady` 且无 pending 时才把它交给原 whole collector；followers 的 `Active=false` 是正常状态。明确的 RPC `CodeUnavailable` 只允许有界重连（最多 32 次，25--250ms 退避），其他错误直接失败闭合。

本步修复了“只看到一个 leader 就开始全员采集”的窗口：少数派、split term/leader、身份错配或未稳定 follower 不会被当作完整 target 状态。采集器之后仍重新认证 leader、逐员取本地证据并做最终窗口校验，因此本读回不能替代 whole proof、WAL/native materialization、owner drain/fence、started rollback 或 serving authorization。

验证包括 `cmd/cluster` 正常测试和针对 leader 选择/不完整、split term、split leader、unstable frontier 的回归；Linux 三成员产品转移测试仍是 disk2/disk4 opt-in 的同宿主证据，未通过的环境运行不写成 PASS。跨物理机、掉电和正式性能资格保持未闭合。
