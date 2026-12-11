# HashiCorp membership transfer error classification（2026-12-11）

## 问题

`server membership transfer` 在 `authority.membership.transfer` 返回错误后会无条件进入
最多 10 秒的 `authority.membership.observe` 恢复。服务器明确拒绝的 typed
`cluster.RPCError`（leader gate、权限、错误 plan 等）因此被十秒观察掩盖，真实的
确定性错误不会立即返回。

## 修复

`membershipTransferOutcomeAmbiguous` 只把以下结果视为可恢复的模糊 outcome：

- 没有 typed `cluster.RPCError`；
- 调用方 context 尚未结束。

typed `RPCError` 原样立即返回。只有缺失、断流或无法解析的响应仍在独立的有界恢复
窗口中观察目标 leader；恢复继续验证提交的 successor/前驱 plan、revision/digest/
member count 和目标 `LeaderID`，EOF 本身仍不等于成功。

## 验证

- `TestMembershipTransferOutcomeClassification` 覆盖 typed error、live-context
  transport loss 与已取消 caller。
- `TestMembershipTransferTypedRPCErrorDoesNotEnterObservation` 使用真实 RPC server
  返回 `conflict`，要求 CLI 立即返回同一错误、observe 调用数为 0。
- 既有成功 transfer 的观察与错误 leader 负例继续运行。
- focused normal PASS 0.136s，focused race PASS 1.202s；整仓
  `go test ./... -count=1`、`go vet ./...` 与 pure-Go trimpath build PASS。
- 首次整仓并行测试命中一次既有测试夹具端口碰撞：`fs/replica`
  `TestEventualMultiPeerOfflineRetentionAndDurableRestart/native` 在
  `127.0.0.1:35789` 报 `bind: address already in use`，随后又报告
  `unauthenticated: unexpected RPC server identity`。该包单独复跑 PASS 19.339s，
  随后完整整仓复跑通过；原始失败未从记录中删除，本变更也不宣称关闭测试夹具端口
  竞态。

此变更只影响 CLI 错误分类，不改变 membership mutation、Raft 配置、审计、TLS、
RPC wire、卷格式、Sync、RF3、Lease/Fence/CAS 或默认 engine。生产默认仍是
`weighted-raft`；跨机、物理掉电、24h、K8s/operator、HSM/KMS、远程审计和正式
性能仍 OPEN。
