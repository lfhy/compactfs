# HashiCorp 首启 activation transition 持久意图（2026-12-04）

本步增加独立的 durable activation intent primitive：在目标仍处于 serving hold、所有成员完成原 seed bootstrap 且尚无 activation release/attempt/Complete 时，只扫描一次原 completed inventory，将规范原字节、raw SHA、语义 SHA、原 hold 时间与完整静态工件链固定到不可变意图。后续 Prepare/Resume 复用这份原记录，不再以已经合法推进的 live `raft.db` 或 snapshots 重新生成或比较历史清单。

这为修复生产 coordinator 的激活后恢复冲突提供所需底层接口；原 coordinator 尚未接线，不能把本步写成完整修复或生产切换完成。`state8/proof5`、`release_pending`、whole-target proof 的生产 serving consumer 和 started target 的 fresh-fenced rollback 仍 **OPEN**。API 不认证原 source fence，也不取得 fresh quorum、产品 Complete 或 serving 权限。

父提交为 `eeff0839`。本步新增三个 Authority 实现文件、一个独立边界测试文件，以及 Meta/Auth 两个真实产品辅助测试文件；原 process fixture 的发布和业务断言保留，历史 Inspect 改为加载新意图中已经发布的原 inventory，原 publishers 继续作精确重试验证。本轮主树冻结 **1,704 个 Go/module 输入**。原始证据根为 `/srv/compactfs-xfs/disk2/cpfs-activation-intent-20261204-85oz7846`。机读摘要见 [JSON 记录](hashicorp-activation-transition-intent-20261204.json)。

## 接口与发布顺序

| 公开接口 | 当前职责 |
| --- | --- |
| `PrepareHashiCorpFirstStartActivationTransition(ctx, path, spec)` | 首次收集并持久发布 v1 intent；已有意图须精确匹配原参数、工件和根目录，修复原 file/parent Sync，绝不刷新 inventory 或时间 |
| `LoadHashiCorpFirstStartActivationTransitionIntent(path)` | 有界读取不可变意图并严格解码；不会据此授予认证或 serving 权限 |
| `MarshalHashiCorpFirstStartActivationTransitionIntent(intent)` | 校验完整规范链、预算、自摘要与身份绑定，输出 canonical JSON |
| `DecodeHashiCorpFirstStartActivationTransitionIntent(raw)` | 拒绝未知/重复/尾随和非 canonical JSON、内部链/原摘要失配，失败返回零意图 |
| `ResumeHashiCorpFirstStartActivationTransition(ctx, path, authorityDirectories, stateDirectories)` | 只消费原意图，先持久原外部 inventory，再完成每个成员 receipt/inventory/target，最后逐员发布原 activation release；成功返回固定摘要、成员数和 `ActivationReleased=true` |

实现位于 [执行与 API](../fs/cluster/authority/hashicorp_first_start_activation_transition.go)、[首次收集和当前静态链核验](../fs/cluster/authority/hashicorp_first_start_activation_transition_capture.go)、[严格 codec/路径与预算](../fs/cluster/authority/hashicorp_first_start_activation_transition_codec.go)。没有新增 RPC、CLI action、TOML/storage option 或跨包依赖。

`path` 是调用方选定的独立 operator 意图文件，API 没有新的隐式默认路径。真实夹具使用各自隔离根下的 `activation-transition-intent.json`，外部 inventory 为 `completed-inventory.json`。完整的 NodeID→Authority root 和 NodeID→state root 映射随意图持久绑定，成员集合必须精确等于 target；state root 必须满足原 runtime root-set 约束。路径必须绝对、clean、无 symlink，意图和外部支持文件不得覆盖成员运行目录、source image 目录或彼此覆盖；合法的 `authority-root/hashicorp` 关系沿用原 root validator。

首次 Prepare 只发布 intent，不发布外部 completed inventory、member conversion receipt/inventory、activation release、Complete、serving plan 或 grant。Resume 在第一份 release 前完成**全部成员**的转换证据并逐项完成 file/parent Sync。逐目录发布不具备跨目录事务原子性：取消、发布或 Sync 失败可能留下原意图、全部/部分证据，或部分 release；错误结果始终为零，但零结果不代表零副作用。后续只按同一原意图精确恢复，不能删除原文件、刷新期望或把 unknown 当作未执行。

相同文件已经存在时也重建原 file/parent Sync。原 no-replace publisher 拒绝任何不同字节；返回 `ActivationReleased=true` 只表示这次本地全员精确发布与持久操作完成，不表示运行中的所有成员已经 ready、产品 callback 已结束、quorum 当前可用、跨机复制或掉电资格。该 primitive 不等待或生成产品 Complete，不采集 whole proof，不准备/发布 serving plan 和授权。

## 原清单、时间与来源绑定

意图格式为 `compactfs-hashicorp-first-start-activation-transition-intent` v1。它保留八份共同规范工件：Authority migration、HashiCorp target、conversion receipt、原 seed inventory、首次 completed inventory、restore bundle、activation hold 和将来要发布的 activation release；每员保存原 restore sidecar、serving hold、serving-history origin、engine identity 与 completed bootstrap。意图的 member Complete 必须为空，不能把未来产品完成或另一捕获阶段塞进首次意图。

`CompletedInventorySHA256` 沿用现有语义摘要，只覆盖 target digest 和有序 member rows，**不覆盖 CreatedAt**。因此本步另保存原 completed inventory canonical bytes 与 `CompletedInventoryRawSHA256`，同时把 `inventory.CreatedAt`、`intent.ReleasedAt`、`release.ReleasedAt` 固定为原 activation hold 的 `CreatedAt`。重试不得传 `time.Now()`、替换时间或只用不含时间的语义摘要认定原字节相同。独立测试即使同步重算内外摘要，也拒绝 inventory identity/bootstrap/time、混入 Complete、根目录或 source 大小的失配。

完整 member identity 绑定原 target 的 cluster/node/peer/incarnation/epoch/group/generation/static configuration；原 seed、sidecar、bundle、hold、serving leaf/origin 与 completed inventory 的 identity/bootstrap SHA 互相校验。source 固定为独立保留的 CPFSAIM1 image artifact 原字节、image SHA/bytes、原路径及 receipt 的 Last/head/source cut；Prepare 和 Resume 重新读取这份原 source payload、验证 artifact 和 receipt 对应关系，但**不把 payload 或凭据复制到 intent**。原 image/receipt/seed/bundle 和每员静态记录发生漂移时拒绝恢复。

这是受信本地操作者的可恢复发布计划。self SHA、原 receipt、目录字符串或离线 codec 都不提供运行时来源认证、原 source fence 当前有效、操作者排他权或跨进程 never-served 保证。不能防特权删除全部原意图/历史、恢复旧 seed，或另一个受信操作者并发调用独立 grant publisher。未来 coordinator 仍须自己检查 durable source fence/native/membership、拥有固定采集与发布流程，并在首次 serving grant 前固定 authenticated whole proof 和 serving plan。

## 有界性、所有权和失败测试

`MaxHashiCorpFirstStartActivationTransitionBytes=64MiB` 是共同预算：原 source payload（虽不存入意图）、所有保留原始工件、路径/根映射及最终 canonical JSON 共同计费，不能以多份各自未超过上限绕过。raw 在 nested decode 前有界读取，声明 image size 先检验剩余预算；Marshal/Decode 同样验证组合预算。返回值拥有独立字节和 map，error 不返回可用部分计划或完成结果。没有用全局锁、进程 mutex 或 TTL 代替分布式一致性。

[独立测试](../fs/cluster/authority/hashicorp_activation_transition_independent_test.go) 覆盖 Meta/Auth 两种 service、首次只发 intent、原文件精确重试、取消/nil context、intent file/parent Sync 故障、inventory/member/release file/parent Sync 故障、第二员 release 失败、第一份 release 后取消、完整全员 evidence 先于任意 release、支持文件/原 source/末员静态记录/路径/symlink/时间漂移、严格 codec 及合计预算拒绝。局部模拟 fixture 的后续 store 变化、显式 Complete 和 opaque proof grant 只验证精确重试策略；实际业务、选主和冷恢复由以下真实产品流程单独覆盖。

## 实际产品与原失败记录

[Meta helper](../cmd/server/activation_transition_process_linux_test.go) 和 [Auth helper](../cmd/auth/activation_transition_process_linux_test.go) 接入原实际 first-start process fixture，沿用真实 `MetaServer.Run`/`AuthServer.Run`、mTLS Raft、native callbacks 和原业务门禁。Meta 仍是三 Meta + 三 RF3 Data，Auth 仍是三 Auth。新 Prepare 的取消、重复和替代时间负控均要求无 release/attempt/Complete/grant；Resume 后继续原流程等待真实 Complete，后续 whole collector、opaque serving plan、业务/撤销、旧 lease fencing、failover、少数派拒绝、冷恢复和资源回收断言均保留。

每组测试在 `released`、实际 `business`、`reelected`、`cold` 四阶段重复原 Prepare/Resume，并比较 intent、外部/全员 inventory、receipt、target、release 及原静态记录的完整原字节；每阶段保留本地 runtime JSON 及 SHA map。`business` 阶段仅作一次旧 `ValidateHashiCorpTargetState` 负控，要求原历史 raw 清单与实际已推进的 Raft 不匹配，然后证明新恢复成功；此负控不参与授权或刷新，也没有修改旧 validator。

`focused-v1` 实际耗时 **14.020227s**、exit0。root 扩展独立 codec 边界时，`focused-v2` 将正确的测试字段 `member.Complete` 写成了不存在的 `member.ActivationComplete`，Authority 编译失败，整组 **9.159132s**、exit1；该轮实际 Meta/Auth 子测试正常完成。root 已修正测试变量并保留原失败、源和日志，未删除边界测试。`focused-v3` 实际耗时 **13.215513s**、exit0，本地独立边界测试 33 叶子，实际 Meta/Auth 分别 9.38s/7.08s。`focused-v3` 的全部 1,704 输入与最终主树门禁逐字节一致；下表为该源码的独立完整门禁实值。

| 最终门禁 | 实际耗时 | 结果 |
| --- | --- | --- |
| 受影响普通测试 + 实际 Meta/Auth | 98.335079s | exit0 |
| 受影响 race + 实际 Meta/Auth | 197.648140s | exit0 |
| `go test ./...` | 114.160965s | exit0 |
| `go vet ./...` | 1.668422s | exit0 |
| `go build -trimpath -o bin/compactfs .` | 4.170778s | exit0 |
| 原工件语义复验 | 普通/race 各 148 叶子，0 fail/skip | exit0 |
| 源码/ELF/进程/端口独立审计 | 四变体 / 26 次 child launch / 每变体去重共 30 端口 | LOCAL_EVIDENCE_AUDIT_COMPLETE |


最终审计只覆盖本轮 main QA 四组实际产品：共 4 份原 activation intent、16 份恢复阶段记录，每阶段精确核对 38 份不可变文件；4 个 business 负控均确认旧 raw 读回拒绝。原 whole collector 的 4 proof、20 nested observations、12 member observations 继续通过；16 条执行记录绑定 14 个唯一 package ELF，所属残留进程为 0。独立审计 JSON SHA-256 为 `3c864ecdc8b95ab3f1cca84bff22ca1969fe435bdc0554169596bd756a95edcf`；1,704 输入 manifest SHA-256 为 `46e29e077f5f442ccc329e60eb1c0010cfab97e853e7df385fc52be4b624bf7a`。各 focused 版本的独立日志、失败和 ELF 保留，未并入最终四变体资源计数。

普通测试/vet/build 使用 `CGO_ENABLED=0 GOWORK=off`，race 使用 `CGO_ENABLED=1 GOWORK=off`。完整日志、源输入 manifest、执行 ELF 和 product build 只留在本轮隔离根，不提交带身份原日志或凭据。

## 兼容、环境与继续工作

证据来自单宿主 linux/amd64 loopback 多进程，实际 Go 工具链 **1.26.0**，`go.mod` 最低 Go **1.25.0**。所有新增测试/证据写本次 disk2 隔离目录及本次独占短 `TMPDIR=/srv/compactfs-xfs/disk2/ai.qltejebc`；本步不操作 `/data1`、用户服务或 engine2。没有运行性能矩阵，不能据正确性测试耗时宣称文件吞吐改善或 old/current 资格。后续每个独立基准矩阵最多 1,000,000 个文件对象/操作记录，历史累计账本原样保留。

旧 state1..7、proof2..4、默认引擎、现有 RPC/wire、volume/WAL/snapshot 格式、native Sync/quorum、RF3、Lease/Fencing、Close 以及 Afero/FUSE/NBD 的确认边界保持。本步新的独立 operator record 有显式版本，不改变卷格式，不通过减掉 Sync 换取速度。

下一独立步骤仍须将原固定 activation intent 接入显式 coordinator state8：恢复先找原意图，发布精确证据/release并等待 genuine Complete；coordinator 亲自认证采集并持久固定 whole ProofSet；固定原 AuthorizedAt/completion member 和 serving plan，写持久 `release_pending` 后 Resume 原授权，最后证明完成才写 proof5/serving。部分 grant/业务/换主后只能复用原 proof/time/plan，不能重采或调用旧 live inventory exact readback。started/admitted target 的回滚必须具备 fresh fencing，不能退回旧离线目录移动流程。

完整 operator drain/fence/native/membership 切换、coordinator 恢复与 fresh-fenced rollback、busy 捕获可用性、正式 old/current 性能差距、在线 RAID/EC 故障重建期间写入及剩余门禁、跨物理机和物理掉电均继续 **OPEN**。
