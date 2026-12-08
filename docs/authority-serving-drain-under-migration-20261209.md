# 迁移 hold 下的 serving drain（Authority 原语，2026-12-09）

基线：`main` `acab07d5`，本步只新增 Authority 原语、测试与文档；没有修改
serving-drain 命令/快照格式、卷格式、Sync、RF3、Lease/Fencing 或确认边界。

## 要解决的边界

`server drain begin` 原来要求被联系的成员是 **active** 的稳定 leader。
started-rollback 的 `owner_drained` 检查点之后，迁移 fence 已经退掉 target 的
serving generation（`Status.Active=false`，但 migration 管理面仍然可达），
所以产品 drain 只能 fail closed。此前的结论是：把 drain 与 rollback 组合需要
把 drain 带进 fence/hold，而不是绕过 `Active` 检查。

## 本步实现

`fs/cluster/authority/serving_drain.go`：

- 新增 `Authority.BeginServingDrainUnderMigration(ctx, operation, evidence)`。
- 它先验证调用者给出的是**当前已应用的 hold**：
  - `operation.MigrationID` 合法、operation token 合法；
  - FSM 已应用的 `MigrationFence` 的 migration id 与 token 完全匹配；
  - `validateMigrationOperationFenceDigest` 通过（token 与 fence 内容绑定）。
- 然后要求：
  - `Role=Leader`、`Ready`、`Last=Committed=Applied`、无 pending；
  - **`Active=false`** 且 `Activation != 0`（必须是已被 fence 退掉的 serving
    generation，不能用这条路径给健康成员补一条 drain）。
- 记录的 drain 绑定当前 retired cut 的 node/incarnation/consensus epoch/term/
  activation/applied/head hash；它仍是控制记录，不消耗应用序列、不重新激活
  serving。
- `EndServingDrain` 的既有语义不变：被 fence 的 leader 可以释放**自己**的
  exact 记录，不需要 activation。

普通的 `BeginServingDrain` 行为完全不变：active 检查保留，fenced 成员仍然得到
`ErrNotReady`。新路径只接受“已应用 hold + 精确 token + 已退役成员”，因此不是
`Active` 的旁路。

## 测试

- `TestBeginServingDrainUnderMigrationRequiresExactAppliedHold`：真实单节点
  HashiCorp Raft（`migrationFenceFixture`）。安装 fence+hold 后，普通 drain
  仍 `ErrNotReady`；错误 token、错误 migration id 均 `ErrMigrationOperationNotFound`
  且不写记录；精确 hold 记录 drain 并绑定 retired cut；重复 begin 得到
  `ErrServingDrained`；exact self End 成功。`-count=3` PASS 5.494s。
- `TestBeginServingDrainUnderMigrationWeightedEngine`：真实单节点 weighted
  Raft，同一路径记录 drain 并 self End；说明该能力不依赖 HashiCorp adapter
  的 suspension 状态。`-count=2` PASS（两个用例合计 3.496s）。

同宿主单进程 Authority；不是跨机、掉电或正式性能证据。

## 产品接线

产品控制面新增 `authority.serving_drain.begin_under_migration`，请求体严格只有
`migration_id` 与 `token`（拒绝未知字段、重复键、空值、调用者自带的 fence /
evidence）：`AdminServingDrainHandler` 用 contacted process 的
`MigrationFencedOperation` 从 FSM 已应用状态解析不可变 fence、operation 与
canonical owner evidence，再调用 `BeginServingDrainUnderMigration`。方法同时加入
`isMigrationAdminMethod` / `isServingDrainAdminMethod`，因此仍走 admin 认证与
serving-control bypass，但不会被误当成普通客户端 RPC。

CLI `compactfs server drain begin --migration-id <id> --token <token>` 只在两个
参数同时出现时选择该 lane；缺一个或只给一个直接参数错误，普通 `begin` 的
空对象语义不变。错误映射：migration operation not found / held / mismatch /
evidence unavailable 均为 `conflict`；非 admin 为 `permission_denied`；非
admin 角色的 CLI 配置在 dial 前就拒绝。

测试：

- `TestAdminServingDrainHandlerBeginUnderMigrationRequiresExactAppliedHold`
  （authority）：非 admin、空/缺字段/未知字段/重复键/自带 evidence 全部拒绝且
  不写记录；错误 token、错误 migration id、非法 id 均为 `conflict` 且不写
  记录；精确 hold 得到绑定 retired cut 的 applied drain，`Last/Applied/HeadHash`
  与前一致且 `Active=false`；重复 begin 为 `conflict` 且不返回伪造 drain；
  exact End 清除。`-count=3` PASS 4.690s，race PASS 2.788s。
- `TestServingDrainCLIBeginUnderMigrationHoldThroughProductRoute`
  （cmd/server）：真实单节点 weighted Authority + 产品 RPC/CLI 路由；fence 后
  普通 `begin` 仍 `unavailable`；带精确 hold 的 CLI `begin` 返回 applied drain
  与 canonical evidence；错误 token 为 `conflict`；CLI exact `end` 清除。
  `-count=3` PASS 0.658s，race PASS 1.383s。
- 整包：`fs/cluster/authority` 150.227s、`cmd/server` 57.487s；`go test ./...`、
  `go vet ./...`、`CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .`
  全部通过。

## 仍 OPEN

- 真实三进程 supervisor 编排：begin（hold 下）→ stop/restart → replacement
  status → rollback/clear fence → exact End → reactivation → write/read。
- started-rollback 组合门禁、>3 成员编排、follower drain 转发、cross-host、
  物理掉电、24h 与正式性能。

