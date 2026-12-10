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

## 真实三进程生命周期

`TestMetaServingDrainUnderMigrationHoldExternalProcessLifecycle`（`cmd/server`）
把 hold-aware drain 接到真实产品进程上：三个 weighted Meta（priority
100/60/0）+ 三个 RF3 Data，全部是真实 `compactfs` 二进制，经本进程拥有的
loopback relay 运行在 disk4 隔离根。

1. 先写入并读回 baseline，再用 started-rollback 同一 owner-barrier RPC
   `BeginWithFence` 安装 operator fence+hold；三个 Meta 都应用同一 fence 并
   退役 serving，普通 `drain begin` 仍被拒绝，hold-aware `begin` 记录 drain，
   fence 下的发布被 `EBUSY` 拒绝。
2. SIGKILL drained leader `meta-1`，`meta-2` 在 term 2 成为 fenced leader；
   `meta-1` 从同一 durable roots 重启，重新应用 fence+hold+exact drain。
3. 在删除 replacement 之前，测试显式等待重启成员复制到 replacement 的
   `Last/Committed/Applied`。这不是等待宽松：priority-0 voter 可能持有最新
   tail 但永不竞选，若此时杀掉 leader，选举会被正确拒绝且没有 leader。
   本步的旧版只等 `VotingReady`，会在该窗口超时失败；诊断输出现在包含
   `last/committed`。
4. SIGKILL replacement，drained `meta-1` 在 term 3 当选；`/healthz` 保持 503，
   Files 不发布。exact `server drain end` 只清除该成员记录，migration
   fence、operation token、`Active=false` 全部保留。
5. 在 replacement 仍停机时调用 `MigrationAuthorityOperationRPC.End`：all-voter
   `migration-operation-hold/v1` capability barrier 必须 fail closed
   （`unavailable: metadata authority requires recovery and activation`），hold
   原样保留。随后从同一 roots 重启该成员，确认它复制到 term 3 的
   `Last/Applied`。
6. 再次 End operation 成功，返回 exact token-free fence；`server
   migration-fence clear --migration-id` 精确清除 fence。drained 成员
   `Active=true`、`/healthz` 200，重新发布 Files；新写入的
   `hold-after-clear.bin` 与 fence 前 baseline 都完整读回。

`-count=3` PASS 5.11/4.91/4.78s（包 14.811s）；其中一轮由 `meta-2` 赢得重启后
的合法选举，生命周期同样完成。focused race PASS 6.060s。

这是同宿主真实多进程 + 真实 Raft/FSM/Data 的证据，不是 external supervisor、
跨物理机、掉电、24h 保留或正式性能资格。

## 迁移 hold 下的 follower drain（2026-12-10 补充）

此前 follower drain 在 migration hold 下仍 fail closed。现在 `--expect-node` 指向
健康 applied voter follower 时，同一 hold 也支持 begin/end：

- follower 先在自身 applied state 上用 `MigrationFencedOperation` 验证 exact
  migration id、operation token 与 canonical owner evidence，再把自身精确
  `Authority.Status()` 经 Meta service identity 转发给稳定 leader。
- leader 从自己的 applied hold 重新解析 operation，并再次校验 target 的
  cluster/engine/epoch、exact leader term、`Ready/VotingReady`、非 active、
  applied 前缀与当前 voter 集合；随后提交 v2 `phase=preserving`。
- retired leader 必须是非 active、稳定、已应用且 `Activation!=0` 的 cut；这条路径
  不接受 active leader 代替 hold-aware leader-self drain。
- `server drain end ... --migration-id --token` 走
  `authority.serving_drain.end_under_migration`。它要求同一 exact hold、ready
  非 active 稳定 leader 与 exact node/id/epoch；只清除记录，保留 fence/token 和
  `Active=false`。follower preserving 记录可没有 activation，End 不以 activation
  代替 exact hold 检查。

真实产品 ELF 的三 weighted Meta + 三 RF3 Data 生命周期现在在同一 hold 下分别
记录 retired leader 与一个健康 follower，随后执行 leader SIGKILL、term 2
replacement、原成员重启与追赶、term 3 drained 成员当选、两轮 exact End、
all-voter hold End 负向门禁、rejoin、token-free hold End、fence clear、reactivation
和写入/读回。`-count=3` PASS 15.177s；Authority 整包 152.492s、server 整包
64.722s，focused race 240.975s/68.372s。产品 binary 在测试前从当前源码重建。

新增的内部方法为 `authority.serving_drain.begin_member_under_migration`，新增 admin
方法为 `authority.serving_drain.end_under_migration`。旧实现不认识的调用不会被
当作普通 begin/end；旧持久记录仍可读取，卷格式不变。旧二进制不能安全混跑 v2
preserving 记录，mixed-version rolling upgrade 仍须显式门禁。

## 仍 OPEN

- external supervisor 编排（由独立管理器执行 stop/restart，而不是测试进程）。
- started-rollback `>3` 成员编排、hold 下多于一个 follower 的逐成员演练、rollback
  期间 target quarantine/End 与 Meta drain 的统一协议。
- mixed-version rolling upgrade；旧二进制无法安全消费 v2 preserving 控制记录。
- cross-host、物理掉电、24h 与正式性能。

