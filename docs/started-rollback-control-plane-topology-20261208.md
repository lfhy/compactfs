# started-rollback 全生命周期的进程拓扑决策（2026-12-08）

## 结论

> **2026-12-08 修订：** 下文 `--authority-control-only` 是当时选定的方案，但**尚未实现、
> 也未采用为当前事实**。后续真实进程试验证明：停止全部 target 后可沿用相同 state roots
> 重启现有三 Meta，durable fence 使运行态 inactive，而 Authority quorum 仍可完成
> authenticated exact-token End。该窄边界见
> [`started-rollback-restarted-fenced-end-20261208.md`](started-rollback-restarted-fenced-end-20261208.md)。
> 完整 target-stop RPC→target-proof→quarantine→End 仍 OPEN；控制面专用模式保留为未来选项。

`prepare → owner-proof` 已经绑定当前 HEAD（见
[`migration-started-rollback-product-cb5a13b0-20261208.md`](migration-started-rollback-product-cb5a13b0-20261208.md)）。
继续推进 `target-proof → quarantine → end` 的阻塞不是测试断言，而是**进程拓扑**：

- 停 target 的真实语义是取消 `MetaServer.Run` 并发布 stopped marker
  （`cmd/server/meta_restart.go:91` 调用
  `clusterruntime.RunWithHashiCorpTargetStopResponseAndStopped`，
  后者在 `cmd/cluster/hashicorp_target_stop_lifecycle.go` 中 cancel 运行上下文）；
- 同一个 `MetaServer.Run` 在启动 Files 之前先 `cm.Open` Authority 并启动 Raft
  （`cmd/server/meta_raft.go`：`authority` → `StartHashiCorpRaft` → `meta.Open`/store/Files），
  因此每个 target 进程同时是 Authority voter；
- `started-rollback-end` 必须通过 runtime descriptor 的 `Authority.Endpoint` 对
  `/v1/control` 做 authenticated End（`cmd/server/migration_started_rollback.go`），
  该端点必须存活且有 quorum。

把三个 target 全部停掉会同时移除 End 所需的 2/3 quorum。用 `-count` 或放宽断言绕过会
把“没有执行 End”包装成 PASS，因此不改测试语义。

## 选定方案

新增**显式 opt-in 的 Meta Authority 控制面模式**（建议名
`--authority-control-only`），只服务 Authority + admin `/v1/control` + `/replicaz` +
`/healthz`，不打开 native metadata、placement store、Files、writer lease 或任何 serving
路径。硬性门禁：

1. 启动时必须已存在 **durable migration fence + hold**（从 `authority.MigrationFence()`
   读取）；没有 fence 直接拒绝启动，避免把控制面模式当 serving 旁路；
2. 不接受 activation/serving grant；`/nodes/`、文件 RPC 一律不可达；
3. admin 认证、cluster ID、TLS 与现有 `cluster.Config` 完全一致；
4. 只允许在 rollback/迁移恢复时显式启用，默认关闭。

运维序列因此变成：prepare → owner-proof → target-proof（停 serving）→ quarantine →
用 retained（或 quarantine）Authority 根启动三节点控制面 → authenticated End →
`closed`，再按旧集群恢复。这只证明同宿主真实进程；跨机、掉电仍 OPEN。

## 实施顺序（下一步）

1. `cmd/server` 增加 flag 与 preflight（必须 durable fence；拒绝 serving 相关 flag 组合）；
2. 把 `MetaServer.Run` 的 Authority 启动段抽成可复用入口，控制面模式在 Files 段之前返回，
   只挂 admin/replicaz/healthz，关闭顺序与现有 Authority/Raft 清理一致；
3. 单进程测试：有 fence 时启动成功、未授权写/文件 RPC 不可达、End 可释放 hold；
   无 fence 时启动失败；
4. 真实三进程控制面 + 现有 target stop 生命周期：target-proof → quarantine → End →
   `closed` checkpoint，全部使用真实产品 ELF 与 authenticated RPC；
5. 保持同宿主标注；跨物理机与掉电继续 OPEN。

## 明确不做

- 不把“只停 Data/只停部分成员”当作 complete target proof；
- 不恢复已被 quarantine 移动的目录来“假造 quorum”；
- 不用进程内 mutex、TTL 或本地代次替代 End 的 consensus 语义。

