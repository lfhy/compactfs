2026-12-04 writerlease_fences 只接受完整 canonical fence、fence/epoch 精确各+1 和无业务字段；只读已验证源 header 避免重复全 lease 分配/验证，reason 语法不证明调用来源。 见[实测记录](../../../docs/hashicorp-initialization-application-effects-20261204.md)。

2026-12-03 VerifySnapshot independently reconstructs all lease records plus fence/epoch/applied from the original snapshot and exact committed tail. Preserve absolute deadlines, including expired rows; do not consult a clock or mutate active RAM. SourceLast is global while Applied is domain-local; zero-tail equality still compares all contents. The DTO grants no lease or serving authority. See [online verification](../../../docs/hashicorp-online-native-verification-20261203.md).

2026-12-03 During real Authority startup, WAL-only reconciliation already owns the complete current lease state. Restore independently rebuilds the old SnapshotState plus the scoped committed tail and compares all leases, absolute expirations, applied/event epoch and fence; never rewind the active manager. Outside that scope fresh-state RestoreSnapshotState remains mandatory. See [cold replay record](../../../docs/hashicorp-native-cold-replay-20261203.md).

2026-12-02 `PrepareAcquireBatch` reuses one committed-state clone and one ratchet clock cut to plan K=1..8 ordered acquisitions for Files' bounded create batch. Capacity/conflict/duplicate/epoch exhaustion rejects the whole plan before any payload; the K records are bound to their exact `seq+1..seq+K` positions and become durable in the same weighted range as the namespace create. Each lease still requires its own ordered command and the original Fence/epoch/CAS/expiry rules; capacity errors are the only clean batch fallback. See [record](../../../docs/files-create-writerlease-batch-20261202.md).
2026-12-02 `PreparedAcquire` plans one server-ID-generated acquisition inside an ordered Authority callback using the same `planAcquisition` state/fence/epoch rules. It publishes only through the existing WAL-only FSM after exact sequence binding; payload stays unavailable until bound, no RAM lease or TTL-based fencing is introduced.

2026-11-29 新增显式 `AcquireAfterRelease(ctx, req, records)`：同一 Authority prepare 内按 ReleaseBatch 的完整 exact token 规则选择至多64项，仅在新 acquire 可完整规划时合入原 v1 Remove，一条 durable 决策后发布。只有 ErrIndeterminate 返回 planned token；其他失败零 Record 且 cleanup 不独立生效。旧 Acquire/ReleaseBatch/stager 不变，weighted Files 已显式消费，见[接线实测](../../../docs/files-release-acquire-screen-20261129.md)；正式与物理资格仍 OPEN。见[内核及独立 baseline reader 验证](../../../docs/writerlease-acquire-after-release-kernel-20261129.md)。

2026-11-29 借用RLock规划候选真实三对c1中位−0.5002864706287635%/1正，NOT_ADOPTED；scalar Acquire继续原cloneState后规划，Batch/Stage/时钟/fence/epoch与取消语义保持。保留330行oracle/真实取消晚Apply与重放测试，最终f9生产加测试六QA通过；组件分配收益不授E2E资格，见[报告](../../../docs/writerlease-acquire-borrow-screen-20261129.md)。

2026-11-28 `AcquireBatch` 是显式、最多64项的 weighted WAL-only consumer：在一次 Authority gate 内 clone committed lease state，使用同一个 ratchet now cut 顺序规划，冲突/容量/重复ID/epoch耗尽/取消都先整批拒绝；只有完整计划才返回原 v1 acquire payload。每项 Context（nil继承整批ctx）一直联动至调用完成，未知提交只返回用于 exact cleanup 的 planned Record，不能视为成功或自动单条重试。`New` 同时注册 scalar Stage 和 batch Stage；batch 在一次 Manager.mu 下私有验证原 owner/fence/epoch/range 边界，默认同步 journal Tx 后一次 Publish，失败 Discard 不提前更新 RAM。单条 Acquire/HashiCorp 仍沿原 scalar 路径，未接自动 collector，不授文件吞吐、跨机或掉电资格。事件/卷/snapshot 格式不变，真实本机测试覆盖64边界、过期容量、同 inode 冲突、selected取消、未知结果晚Apply与exact清理、snapshot restore后混合tail与两次重开。

2026-11-27 Acquire cohort候选未采纳：三对c1/c8中位观察−0.579312%/+0.518242%，未达预声明5%；36DB无可观察整轮事务减少/多请求合批证明，完整QA/产品/首审PASS不能称提速。候选6prod+5newtests仅留disk4，当前Authority/Acquire生产仍single。 见[未采纳筛选](../../../docs/writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 ReleaseBatchFunc仅隔离候选，c8+1.944%未达5%；当前API仍ReleaseBatch/原exact匹配/v1-v2事件，无新日志格式。 见[筛选](../../../docs/cleanup-gate-cohort-screen-20261127.md)。

2026-11-26 `New` 用显式 `Authority.RegisterWALOnly` 注册：Lease 状态全部由原 committed journal/同 cut snapshot 重建，fresh stable commit 将 Authority entry+Committed+Applied/domain/Hashi FSM 水位放入同一默认同步事务，随后才发布 RAM。普通 replay 仍用已验证 seq 幂等入口，fresh Stage 不跳过 epoch/fence/owner 校验。stage 只暂存有界 delta，借 Manager.mu 跨事务；Publish 更新 RAM 并解锁，Discard 只解锁，不调用 Authority 或执行 native I/O，原 Acquire prepare 的 clone 不变。格式/时钟/TTL/Lease Validate 与 namespace/placement/Auth 的独立 native 持久流程保持原值。详见[原子应用实现和验证范围](../../../docs/writerlease-wal-atomic-apply-20261126.md)。

# writerlease：持久 Writer Lease 与 Fence

继承[集群层约定](../AGENTS.md)和[根约定](../../../AGENTS.md)。

- Lease 事件与 Meta namespace/placement 进入同一个 Authority 加权 Raft 日志；Acquire/Renew/List/RevokeSelection/Validate 使用 leader 进程内线程安全的 ratchet 租约时钟，每次读取取 `max(previousEffective, wall, anchorWall+monotonicElapsed)`：wall 向后不回退，向前立即抬升，单调 elapsed 保证正常推进，suspend 仅推进 wall 时也会保守结束旧 TTL。新 Acquire 的绝对期限位于当前校正后的 wall 时间线；前跳造成的活动 lease 过期属于保守可用性损失，不改变 Fence/Admission 或双 writer 边界。Apply 按日志顺序重建，不依赖 follower 时钟。
- 范围是半开字节区间；不同窗口可并行，Exclusive（扩长、append、truncate 等）与同 inode 任意范围冲突。FenceAll 推进持久 generation 并清空旧 token，新服务激活后先调用。
- `Validate` 只读取 applied 状态，由严格元数据 Engine 在共享 Authority gate 内执行；不能从 Validate 再调用 Transact/Check，否则会递归取门禁。Release 失败可安全等待到期，但不得继续发布旧映射。
- Validate 同时核对 token 自带的 Fence，不能只比较 RAM 中的当前 generation。
- 产品管理只通过 `writerlease.revoke|fence|list` 认证 RPC，并强制 `admin` 角色；`node.*`/`authority.*`/`backup.*` 的装配方式不能绕过。`RevokeSelection` 在一个 Authority prepare 内选择并撤销，禁止上层 `Snapshot` 后逐条 Revoke；admin 的 exact revoke 必须携带非零 `{id, epoch, fence}`，`FenceRequest` 必须携带 list 观察到的 `expected_fence`。
- revoke 事件 version 2 保存已校验 targets，version 1 acquire/renew/release/fence 继续可读；未知 version/op 或 version/op 错配必须 fail closed。旧 binary 不能读取 v2 revoke，回滚使用升级前 Authority journal/备份。
- 无 native 模式升级：普通启动从 Raft Apply 重放；离线恢复验证调用 `Authority.ReplayDomain` 只重放 committed lease 事件，历史 domain 必须有真实 applied watermark。旧日志中没有事件即为空状态。日志压缩/快照仍需沿用 Authority 的现有边界。
- `SnapshotState` 是完整 domain 镜像，不只保存活动 lease：包含绝对 `Expires`、全局 `fence/epoch` 与 applied Authority 序号。`RestoreSnapshotState` 只接受 fresh manager，校验版本、容量、lease owner/range/fence/epoch 和 watermark 单调关系；重复恢复或回退镜像必须拒绝。恢复后仍须由 Authority 校验 apply 序号/domain watermark，不能先裁剪 WAL 再声称 recovery。
- `New` 自动注册 Authority snapshot participant。`CaptureSnapshot` 要求 cut 的 domain/applied 与完整状态精确相等，`RestoreSnapshot` 要求 payload applied 与 cut 相等且 manager 为 fresh；真实加权 Raft 测试已覆盖 snapshot 后 tail 只 Apply 一次、活动 lease/绝对期限恢复及已撤销 token 仍 stale。
- `AcquireBatch(ctx, []AcquireRequest)` 是 caller-owned 有界组，没有等待窗口或后台队列；重复ID在提案前拒绝，单次planning cut避免本批后项因前跳时钟清掉本批前项。完整组保留逐事件Authority序号/原v1编码，batch Stage的私有state只在所有事件验证、journal同步事务成功后替换。任一选中Context取消整组；仅 `authority.ErrIndeterminate` 可携带planned Records，后续清理必须复用 `ReleaseBatch` 的 exact owner/id/epoch/fence/Expires 匹配。非weighted引擎返回 `ErrNotReady`，不得顺序降级造成部分提交；现有 scalar入口继续单次Transact。
- 普通 `apply` 在 JSON/version 基本校验后，持 `Manager.mu` 对非零 `sequence <= state.applied` 做幂等完成；该序号必须来自 Authority 已校验 hash/decision 的日志，不能用此入口接收未经验证的请求。HashiCorp 启动 reconciliation 已修复 RAM/Authority 水位而旧 FSM index 尚未推进时，上游可重复回调同一事件；fresh manager 不跳过，新序号仍严格验证 epoch/fence/owner。不同 body 的旧序号须由外层 Authority hash 检查拒绝，零序号不走幂等分支。此修复不改变事件/快照格式、时钟或持久确认边界，见 [重放幂等边界](../../../docs/writerlease-replay-idempotence-20261126.md)。

- `ReleaseBatch(ctx, []Record)`供内部计划清理使用，最多64条；同一Authority prepare内匹配完整owner/id/epoch/fence/Expires，再去重，旧/伪造/缺失token忽略，全部stale或空批不写event。单目标沿用v1 release，多个目标复用已支持v2 revoke（先全部验证再删除），不增加日志/快照格式。nil只表示匹配目标的提交成功或无匹配，不表示每个输入都成功撤销；不能用该best-effort方法替代admin exact revoke。普通/race回归覆盖renew/旧token/重复顺序、64边界、expired清理、取消/closed不提前改RAM及真实weighted Authority重开重放。
