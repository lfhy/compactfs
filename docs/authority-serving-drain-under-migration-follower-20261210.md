# 迁移 hold 下的 follower serving drain（2026-12-10）

基线为 `4f402f32`（`fix(authority): resume interrupted HashiCorp root publication`）。
本步把 serving drain 的 under-migration 控制面从 retired leader 扩展到健康、
已应用且仍为当前 voter 的 follower，并提供同一 exact hold 下的 End。它没有改变
卷格式、Raft/FSM 命令字节、Sync、RF3、Lease/Fencing 或确认边界。

## 解决的问题

迁移 fence 安装后会退役 serving generation。此前 under-migration drain 只能由
当前 retired serving leader 自记录；对 follower 使用 `server drain begin
--migration-id --token` 会 fail closed。operator 因而无法在 started-rollback
hold 存续期间按成员预先排除 follower，也不能在 hold 尚未释放时清除该记录。

本次仍不使用 `Active` 旁路：hold 必须已应用，leader 必须是非 active 的稳定
cut，follower 必须健康、已应用、仍是当前 voter，且精确观察到同一 leader term。

## Authority 原语

`fs/cluster/authority/serving_drain.go` 新增：

- `BeginServingDrainForMemberUnderMigration(ctx, operation, target)`：
  - 先以 immutable migration id、operation token 与 fence digest 验证
    caller 名称的 hold 就是 leader 已应用状态；
  - leader 必须为 `Role=Leader`、`Ready`、`Active=false`、
    `Activation!=0`、`Last=Committed=Applied` 且无 pending；
  - target 必须是与 leader 不同的当前 voter，cluster/engine/epoch 相同，
    incarnation 非空，`Role=Follower`、`Ready`、`VotingReady`、`Active=false`、
    无 pending，`Term` 与 `LeaderID` 精确匹配 contacted leader，且 applied
    前缀合法、不超过 leader；
  - 在同一个 v2 `phase=preserving` 记录中绑定 target 的 incarnation、
    consensus epoch、term、activation、applied 与 head hash；
  - 提案后再次验证 exact hold，防止提案窗口内 hold 改变。
- `EndServingDrainUnderMigration(ctx, operation, nodeID, id, epoch)`：
  - 先验证 exact hold；
  - 要求 contacted 进程是 ready、非 active、稳定 applied 的当前 leader；
  - exact id/epoch 清除一个记录，重复 exact End 幂等；
  - 不清除 migration fence/token，不激活 serving，也不推进应用序列。
  - follower 的 preserving 记录可以没有 activation；End 不把 activation 当作
    hold-aware 通道的替代门禁。

两者的普通 lane 保持原行为：health/follower drain 仍要求 active stable leader，
retired leader self-drain 仍要求 exact hold。

## 产品 RPC 与 CLI

- 新内部 Meta-to-Meta 方法：
  - `authority.serving_drain.begin_member_under_migration`
- 新 authenticated admin 方法：
  - `authority.serving_drain.end_under_migration`
- `server drain begin --expect-node <follower> --migration-id <id> --token <token>`
  现在把 `Follower=true` 的请求发给该 follower。
- `server drain end ... --migration-id <id> --token <token>` 选择 hold-aware End；
  两个 flag 仍须同时出现，缺失/空值或未配对的 flag 在 dial 前拒绝。

follower 先用自身 applied state 调用 `MigrationFencedOperation` 验证 exact
migration id、operation token 与 canonical owner evidence。验证失败时，错误映射为
`conflict`，不会转发或写 drain。成功后，follower 只转发自己的精确 `Status()`；
leader 从自己的 applied hold 重新解析 operation，再独立校验 target 的
cluster/engine/epoch、term/leader、applied 前缀与当前 voter 集合。内部方法只接受
Meta service identity，admin 不能直接把它当旁路调用。

End 必须走当前 applied leader。CLI 的 `--server`/discovery 语义没有放宽为多成员
批量操作；transport error 仍要求先查询 status，不接受盲目重放。

## 生命周期顺序

在 migration hold 存续期间：

1. 对每个目标 follower 执行 exact `begin ... --expect-node --migration-id --token`。
2. 每个成员查询 applied status，确认 `phase=preserving` 的 exact node/id/epoch。
3. supervisor 停止/重启该 follower；若它后来当选，虽然仍可投票和复制，但 Files
   不得发布，`/healthz` 保持非 200，直到 exact End。
4. 在释放 migration hold 前，对每个记录执行 hold-aware exact End。释放 hold 本身
   不清除 drain，也不隐式恢复 serving。
5. 若 hold 已按精确协议结束并重新激活，剩余记录仍可使用普通 exact End；不能把
   “hold ended” 当作 drain ended。

## 验证

源码测试：

- `TestWeightedAuthorityFollowerServingDrainUnderMigration`：真实三 voter weighted
  Authority。错误 fence digest 不写记录；leader-self target 被拒；follower target
  记录 v2 preserving 并复制到每个成员；重复 begin 返回
  `ErrServingDrained`；错误 hold 的 End fail closed；exact End 只清除记录并保留
  fence/token/retired cut。
- `TestServingDrainFollowerPreServingExclusionUnderMigration`：真实 mTLS/RPC 两跳
  路由。follower 验证 exact hold 后转发自己的 status；leader 收到 exact target；
  错误 token 为 `conflict` 且不返回伪造 drain。
- `TestServingDrainCLIParsesStrictIdentity` 与
  `TestServingDrainCLIBeginUnderMigrationHoldThroughProductRoute`：严格 CLI 参数、
  exact begin 与 hold-aware End。
- `TestServingDrainForwardRoutesEndUnderMigration`：内部 forward 路由接受
  hold-aware End，保留 exact payload，并使用 `forwarded:` admin principal 与
  Meta 服务身份门禁；不会把它误当成 target-bearing begin。
- `TestMetaServingDrainUnderMigrationHoldExternalProcessLifecycle`：真实产品 ELF，
  三个 weighted Meta + 三个 RF3 Data。leader 与 follower 先后在同一个 applied hold
  下被记录；drained leader SIGKILL 后 replacement 在 term 2；原成员同根重启、
  复制 replacement 的 cut，随后 replacement 被移除并由 drained 成员在 term 3
  当选；replacement 保留两条 drain；两轮 exact End 后 fence/token 仍在；第三成员
  停机时 hold End 仍被 all-voter capability barrier 拒绝；rejoin 后 token-free hold
  End、fence clear、reactivation 与新写/旧文件读回完成。

本步实测：

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority ./cmd/server -count=1
  fs/cluster/authority  152.492s PASS
  cmd/server             64.722s PASS

CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_RESTART_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaServingDrainUnderMigrationHoldExternalProcessLifecycle$' -count=3
  PASS 15.177s

CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority -count=1
  PASS 240.975s
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server -count=1
  PASS 68.372s
```

真实进程测试使用的 `bin/compactfs` 在测试前从当前源码重新构建。提交前全仓
`CGO_ENABLED=0 GOWORK=off go test ./...`、`go vet ./...` 与
`CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .` 均通过。

## 边界

这是同宿主 loopback 的 product-process 证据，不是跨物理机、物理掉电、24h、
K8s/operator 或正式性能资格。仍未覆盖：

- mixed-version rolling upgrade；旧二进制不能安全混跑 v2 preserving 记录；
- 真实 `>3`/`>4` 成员的 under-migration follower drain 编排；
- 跨机 supervisor、长分区、网络攻击面与远程/HSM 审计；
- 物理 RAID/EC、掉电与控制器缓存语义；
- 生产默认 engine 切换；默认仍为 weighted Raft。

本步只新增控制面 API/RPC/DTO 与测试，没有改变持久卷格式，也没有削弱
Sync/RF3/Lease/Fencing/CAS 或“确认即持久”边界。
