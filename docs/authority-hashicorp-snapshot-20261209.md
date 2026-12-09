# HashiCorp Authority 运维快照：产品 `server snapshot create` 接线（2026-12-09）

## 问题

`Authority.CreateHashiCorpSnapshot` 已存在，且真实 HashiCorp 三进程启动/重启测试
会直接调用它；但产品 `server snapshot create` 的 admin handler 无条件调用
`CreateLocalSnapshot`，后者明确要求 weighted Raft，因此 HashiCorp 引擎上的
运维快照命令只会返回 `local Authority snapshot requires weighted Raft`。

## 实现

- `utils/hashicorpraft.Node.SnapshotInfo(ctx)`：先强制一次 upstream snapshot，
  再通过带校验的 `callbackSnapshotStore.List/Open` 读回最新 durable 文件。
  `Open` 会再次校验 envelope、成员配置、FSM 身份和 index/term；返回的
  `Bytes`/`SHA256` 覆盖实际编码的 snapshot envelope，`Generation` 来自 envelope。
- `Authority.CreateHashiCorpSnapshotInfo(ctx)`：沿用原有 acquire、migration-fenced
  兼容、active leader、`VerifyLeader` 检查，返回 `HashiCorpSnapshotInfo`；
  `CreateHashiCorpSnapshot` 保留为只返回 error 的兼容包装。
- `AdminSnapshotHandler` 按 `a.cfg.Engine` 分派：HashiCorp 走新方法，其他引擎保持
  `CreateLocalSnapshot`。`server snapshot create` 的 CLI 校验和输出字段不变：
  generation、last_index、last_term、commit、applied、bytes、sha256。

没有修改 snapshot envelope、Raft 配置、卷格式、wire 方法或数据路径。

## 验证

`TestAdminSnapshotHandlerHashiCorpCreatesSnapshot` 在真实单 voter HashiCorp
Authority 上启动 Raft、提交一个 domain 事务，经 `AdminSnapshotHandler` 创建两次
快照：首次返回非零 generation/index/term、commit/applied 覆盖 index、正 bytes 和
64 位 SHA-256；第二次 index 不回退。

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run TestAdminSnapshotHandlerHashiCorpCreatesSnapshot -count=1
CGO_ENABLED=0 GOWORK=off go test ./utils/hashicorpraft -count=1
```

边界：单进程真实 HashiCorp 引擎，不是三进程跨机备份、不是远端 snapshot 安装，
也不做 WAL compaction 或 24h retention；跨机、掉电和正式性能仍 OPEN。
