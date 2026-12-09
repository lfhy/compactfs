# HashiCorp effective membership projection for migrated targets (2026-12-09)

本记录闭合的是生产切换路上的一个具体冷启动缺陷，不是完整的
weighted→HashiCorp 生产迁移或跨机资格。

## 缺陷

`hashicorp-target.json` 是迁移时发布的不可变原始 target 集合（例如三成员），
而在线 `authority.membership.add` 后 live plan 可以是四成员。旧代码：

- `cmd/cluster.resolveHashiCorpPeerNodeID` 要求 target manifest 成员数等于
  `Hashicorp.Members`，新成员无法冷启动；
- `fs/cluster/authority.validateHashiCorpTargetManifestForRuntime` 只比较原始
  target 成员；
- `hashicorpSnapshotPeersIfPresent` 只从 target manifest 生成 producer map，
  `Node.ValidateOptions` 又要求该 map 覆盖整个 effective plan，四成员 plan 与
  三成员 map 必然失败。

因此在线 AddVoter 成功后，迁移 target 上的进程无法用有效 plan 冷重启，也无法
让新成员参与 snapshot 生产/恢复。

## 实现

- `utils/hashicorpraft.MembershipMember` 增加可选
  `PeerNodeID`/`Incarnation`/`Epoch`；全部为空表示 legacy plan，任一存在则要求
  整个 plan 的每个成员都携带完整且唯一的 producer identity。
- successor 校验禁止现有成员的地址、producer identity 或 epoch 漂移/丢失。
- `BuildMembershipPlanWithIdentities` 与 `server membership-plan
  --member-identities` 允许 operator 为 plan 中新增成员写入身份；identity JSON
  必须精确覆盖 `--members`。
- `Node.Open` 在 plan 完整绑定身份时从 plan 生成
  `SnapshotPeerNodeIDs`；`Node.InstallMembershipPlan` 在线安装后同步刷新 FSM 的
  producer binding（`callbackFSM` 使用本地 RWMutex 保护该本地映射，不参与分布式
  一致性判断）。
- `cmd/cluster.resolveHashiCorpPeerNodeID` 与
  `validateHashiCorpTargetManifestForRuntime` 以 live plan 为 effective set：
  target manifest 中仍被 plan 保留的成员必须地址/身份/证书 pin 完全一致；
  plan-only 成员必须有完整身份；plan 与 target 至少一个成员重叠。target 文件
  本身仍不可变。
- `hashicorpSnapshotPeersIfPresent` 从 effective plan 生成完整 producer map；
  plan-only 成员缺少身份时 fail closed。

## 验证

- `TestMembershipPlanBindsAddedMemberIdentity`：plan digest 绑定新成员身份；
  不完整、重复、篡改身份均被拒绝。
- `TestAuthorityConfigCheckedUsesEffectivePlanForAddedMigratedVoter`：真实
  migrated Authority 目录 + 三成员 target manifest + 四成员 plan，meta-4
  `join_existing` 可装配出 `PeerNodeID=raft:meta-4` 与四成员
  `Hashicorp.Membership`；同一 plan 去掉 meta-4 身份则被拒绝。
- `TestHashiCorpSnapshotPeersFollowEffectiveMembershipPlan`：三成员 target +
  四成员 plan 的 snapshot producer map 为四成员；plan-only 成员无身份时拒绝；
  target manifest 文件保持三成员不变。
- `TestMembershipPlanInstallRefreshesSnapshotProducerBinding`：在线安装带身份
  successor 后 FSM producer map 更新为完整 planned set。
- 受影响包：`utils/hashicorpraft`、`cmd/cluster`、`cmd/server`、
  `fs/cluster/authority` 通过；真实四 Meta + 三 RF3 Data 的 fresh-cluster
  membership 产品回归复跑 `PASS 6.45s`（binary SHA
  `93e0b186...`，disk4 隔离根）。

## 仍 OPEN

- 真实 migrated 三成员 target 上在线 AddVoter 到四成员后，四进程全部冷重启并
  完成 started-rollback 的产品级演练；本次只闭合 assembly/preflight 与
  snapshot projection 的 focused 测试。
- 生产 supervisor/审批审计、证书热轮换、>3 成员 started-rollback、跨机、物理
  掉电、24h retention、正式性能。

