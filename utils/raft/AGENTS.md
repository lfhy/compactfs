2026-12-03 Weighted replication now treats a validated higher snapshot floor as a probe hint only, bounded by durable Commit/last and an owner-local search floor. Real lost-ACK old16-response loop and fixed2-response exact anchor/new two-voter quorum/full FSM/cold reopen pass normal/race; bad-hint controls retain quorum state. Main affected/race/full/vet/pure build pass, all1638 inputs frozen. ACK/Sync/format/default/API unchanged; no throughput or physical qualification. See [record](../../docs/raft-snapshot-forward-floor-20261203.md).

2026-12-03 Weighted follower term-conflict scanning now stops at the first log index S+1 above committed snapshot S. Real old16HTTP fixed-loop FAIL and fixed normal/race6-response convergence/cold-reopen PASS retained, plus original fixture failures. Full affected/race/repository/vet/pure build pass; no ACK/quorum/Sync/format/API or throughput claim. Other below-snapshot forward-hint recovery and full production/physical/performance acceptance remain OPEN. See [record](../../docs/raft-snapshot-conflict-floor-20261203.md).

2026-12-03 ReadBarrier records only peers actually skipped for readInflight. After a failed round, inspect those slots and capture changed under the SAME Node.mu; retry immediately only if one is free. Never reuse the retired ACK or move ordinary-failure notification capture earlier into a busy loop. Existing Call/Close ownership and fresh weighted quorum/Apply remain. See [record](../../docs/raft-read-peer-retirement-20261203.md).

2026-12-02 Deferred local append is qualified only for all positive-weight voters being campaign eligible or self strict-majority. Other configurations durably append scalar/full batch before replication, then persist ordinary hard Commit; do not weaken vote freshness or silently enable Priority0 campaigns. Original pending-atomic crash fixtures explicitly use all-eligible voters; new real HTTP ACK-block/SIGKILL regression retains100/0/0. See [record](../../docs/raft-pending-noncampaigner-recovery-20261202.md).

2026-12-02 `Node.AllVoterRequiredCapabilitiesBarrier` permits additional advertisements while requiring every named capability at its exact version from every positive-weight voter. It reuses the original fresh identity/config/term/lifecycle probes; no cache, TTL, quorum shortcut or wire change. Original `AllVoterCapabilityBarrier` retains exact-set equality. See [Authority source/target fence](../../docs/authority-fence-source-target-engine-20261202.md).

2026-12-01 `Config.Capabilities` and `Response.CapabilityVersion/Capabilities` add an additive weighted-Raft capability probe. `Node.AllVoterCapabilityBarrier` concurrently probes every configured positive-weight voter and waits for all responses; it requires exact capability names/versions, identity/config hash, current expected term and `VotingReady`, so old/missing/partitioned voters fail closed even when a majority is healthy. No result cache, TTL, global lock, quorum change, WAL/snapshot format change or confirmation-boundary change; existing responses omit the fields when capabilities are unset. Real HTTP three-voter normal/negative tests and race checks cover all-voter success, missing capability, old response, delayed healthy voter, partition and term mismatch. Weighted Authority uses the gate before migration-fence proposal; HashiCorp all-member capability probing remains open. See [`docs/weighted-capability-barrier-20261201.md`](../docs/weighted-capability-barrier-20261201.md).

2026-11-29 新增只读 `InspectDurableConfig`：直接以 bbolt ReadOnly 读取 weighted-raft.db hard state，严格 canonical JSON/unknown/trailing/checksum/identity 校验；`ConfigHashForMembers`/`ValidateConfigHash` 仅校验固定配置身份，不证明 quorum/liveness，不调用 Open、不创建/清理 WAL。见 `durable_config.go`。
2026-11-29 `Node.Members` 返回 Open 时已校验的固定成员副本，仅用于上层 source membership evidence capture；不修改节点、WAL 或 quorum/确认边界。

2026-11-29 fresh scalar piggyback 候选 NOT_ADOPTED，c1中位4.778374048790468%不能round到5%。主树pending/普通commit仍notify、ReadID保留LeaderCommit、replicationWanted仍bool；private owner-demand/cap及六测试归档未引入。原H测试保留，force=false缺口由候选pending-only真测试/负控闭合。 见[拒绝记录](../../docs/raft-commit-piggyback-screen-20261129.md)。

2026-11-28 可选 `Config.ApplyBatch` 在原 committed WAL 上交付受
`MaxBatchEntries`/`MaxBatchBytes` 限制、逐项校验的连续 command range；Entry/Data
独立拥有，callback 改输入不能改 WAL/cache 或推进索引。noop 和超过 batch byte
上限的合法单项保留必需的原 `Apply`。nil callback 保持原路径。成功须返回完整
count；错误先发布精确成功 prefix 再 fail closed，partial,nil 或非法 count 同样
fail closed，不隐式重试。坏后项/缺失后项先应用合法 prefix；snapshot/restore 与
整个调用保持原 applyMu 排序，取消/Close 仍 join callback，旧 snapshot+tail
可两次重开重放。WAL/Entry、quorum、Sync、确认边界不变；接口和实际边界回归见
`apply_batch.go`、`apply_batch_test.go`，不代表生产收集、跨机或吞吐资格。

2026-11-28 NoFreelistSync候选NOT_ADOPTED且源码/新兼容测试保留disk4；2新行为回归、完整门禁、36项syscall与889项A/B审计PASS只保各自范围，三对c1中位−0.0615%未达5%而撤回。生产仍持久化freelist，无新接口/格式；不扩展旧option-set兼容为任意旧bbolt。见[筛选](../../docs/raft-freelist-screen-20261128.md)。

2026-11-28 `advanceCommitLocked` 在一次 bbolt `View` 中完成下降的 current-term/quorum probe，逐项读取并 decode/校验 WAL raw、index、kind、size、term、checksum；缺失/损坏仍 fail-closed，之后沿原同步 hard-state commit、Apply/replication 通知。仅减少 read transaction setup，不改变 quorum、Sync、Apply、wire/卷格式或确认边界，未作端到端吞吐资格。见 [`docs/raft-commit-range-read-20261128.md`](../../docs/raft-commit-range-read-20261128.md)。

2026-11-28 weighted replication/read-barrier duplicate ACKs now skip
`advanceCommitLocked` when both `match` and `VotingReady` are unchanged; any
quorum-input change still takes the original WAL/checksum/current-term commit
path. `next`, quorum, term fencing, WAL, Sync, Apply and confirmation
boundaries are unchanged, with no end-to-end throughput qualification. See
[`docs/raft-duplicate-ack-advance-gate-20261128.md`](../../docs/raft-duplicate-ack-advance-gate-20261128.md).

2026-11-27 `persistStateLocked` 对从 `r.last+1` 或 truncate 点开始的连续追加 suffix 直接用已写入尾项发布 `last/lastTerm`；hard-state、非连续输入、snapshot base、truncate 无替换项在同一 bbolt Update 内校验尾项，损坏会回滚并 fail-closed。WAL/JSON、Sync/quorum/Apply/确认边界不变，尚无端到端吞吐资格。见[尾项优化](../../docs/raft-persist-tail-fastpath-20261127.md)。

2026-11-27 `persistStateLocked` 的非连续 tail 校验补齐 bbolt key 长度/大端 index、Entry index 和 `validateEntry`（Kind/Term/size/checksum）；合法 JSON 损坏、key/index 错配和非法 entry 均回滚同一 hard-state transaction 并 fail-closed。卷/WAL/Sync/quorum/Apply/确认边界不变。见[tail integrity](../../docs/raft-persist-tail-integrity-20261127.md)。

2026-11-27 `ReadBarrier` 在 captured `last==Commit` 且首次 committed-term 校验成功时，把该同一 index/term 传给本轮 fresh quorum，避免重复 bbolt `View`/JSON/checksum lookup；target 不同、任期/角色变化或首次 lookup 错误仍走原读取并 fail-closed。ReadID、quorum、WAL、Sync、Apply、snapshot 和 wire 不变，未作端到端吞吐声明。见[ReadBarrier term reuse](../../docs/raft-read-term-reuse-20261127.md)。

2026-11-27 `ProposeBatchInTerm` 在本机 Apply 完成后的 durable 证明改用一次按 expected range 的 bbolt read，仍受 batch count/entry limits 约束并逐项校验 index、语义和 checksum；expected checksum mismatch 在原位置返回 `ErrNotLeader`，缺失/损坏继续 fail-closed。WAL、quorum、Sync、Apply 顺序和确认边界不变，未作端到端吞吐声明。见[batch durable range read](../../docs/raft-batch-durable-range-read-20261127.md)。

2026-11-27 direct.prepare 同 RPC 读证明候选筛选未采纳：主树保持原 fresh Gate/fresh RF3 与1384/e5a，私有候选仅留disk4；局部轮数变化不作吞吐、事务或生产API结论。见报告 `docs/direct-prepare-read-proof-screen-20261127.md`。

2026-11-27 Acquire生产cohort筛选未过；本包当前仍B显式ProposeBatchInTerm，候选Proof/limits与Authority/Files接线未合入，不能将局部3Acquire单Tx称生产提速。 见[未采纳筛选](../../docs/writerlease-acquire-cohort-screen-20261127.md)。

# raft：通用固定成员加权共识

2026-11-27 `ProposeBatchInTerm` 是显式有界 opaque-command durable batch primitive：调用方提供一组独立命令，按现 `MaxBatchEntries`/`MaxBatchBytes` 总量及 `MaxEntryBytes` 单条硬限校验并 owned clone；无 linger、自动收集或 Authority 接线。仅同 term、VotingReady 且 `last==Commit==applied` 准入，否则零 indices/`ErrNotReady`；旧 API/noop 语义保持。复制仅在剩余 count/bytes 能容纳完整组时附 pending，否则先追 durable prefix；完整组尾 exact member/config/term/MatchIndex 且 VotingReady 的远端 voter ACK 加潜在 self 权重达 quorum 后，一笔默认同步 bbolt Tx 写所有 entry+hard Commit，成功才发布 self/Last/Commit，按原序 Apply 全部完成才返回成功。Apply 是可见的有序 prefix，不是业务事务回滚或跨域 speculative prepare 合同；中间错误 fail closed。原 term 取消先一次持久整组未提交 tail 再放 gate，返回所有非零 indices+ErrIndeterminate；换 term/snapshot/Close/fatal 退休整组，迟到 ACK 不能跨 owner/term；后任按原 Raft 语义可在新 term 覆盖数字 index。WAL/wire/Entry/snapshot 格式保持，未证明生产吞吐改善。

`batch_test.go` 用真实三节点 HTTP/独立 bbolt 覆盖 N=3 本机 Tx.ID 仅+1、真实远端 ACK 与本机事务提交前/后扣留、owned input/Call bytes、Apply 阻塞/中间失败、坏 member/config/term/完整范围/VotingReady/learner、整组取消不复用、准入 count/bytes/term、事务回滚、term/snapshot/Close 退休、落后 peer 先追 prefix 再整组、旧单条 WAL 与 snapshot+tail 两次重开及原 verified-proof 后 CompactWAL。`batch_crash_linux_test.go` 是三节点真实 HTTP 的事务前/后/成功后 SIGKILL、整组 all-or-none 和两次重放；只证明本机进程崩溃，不是物理掉电资格。精确逐 entry 独立同步负控与恢复正控、命令/env/hash/原 FAIL 均保留任务隔离 private 目录，root 全量/产品仍须独立验证。

2026-11-27 普通复制 worker 尚在退出交接时收到的 broadcast，为固定 peer 记录一位有界 wanted；worker 在同一 mu 下捕获最新 tail/pending/commit cut 时消费，退出先归还旧 inflight，再仅向该 peer 交接一次。没有新 kick 的错误不会自行重试，不新增全局 wake 或 changed signal，避免跨 peer/读等待自激。角色、可用性和当前 term 仍须复核；Close/fatal 不接班，原 exact ACK、quorum、Sync 与 Apply 不变。两个包内 nil 调度 hook 仅用于真实 HTTP 回归，均锁外运行且必须响应 Node 生命周期取消；生产 nil 退出路径只取原一轮状态锁。该修复为已复现的唤醒丢失边界，不构成吞吐改善结论。

2026-11-22 更新：本包已有界 InstallSnapshot/落后 follower 传输原语，以及手动 `Node.CompactWAL(ctx)` WAL 前缀回收 primitive；生产 Authority 已通过默认关闭、admin-only 的 `authority.raft.compact-wal` 与 `cpfs server raft compact-wal` 显式接入，启动、恢复和 snapshot 创建不会自动调用。跨路径 placement identity/rebase 等自动策略依赖仍需独立验收，本包不会自行裁剪 WAL。

继承[根约定](../../AGENTS.md)与 [utils 指南](../AGENTS.md)。公开包路径为
`github.com/lfhy/compactfs/utils/raft`，协议说明见[固定成员加权 Raft](../../docs/weighted-raft.md)。

- 本包拥有协议、bbolt WAL、选举/复制任务与取消；允许依赖 bbolt、xxh3 及父包持久化工具，不导入 fs、codec、cmd 或具体网络协议。父包 utils 仍仅依赖标准库。
- Config/Member/Request/Response/Status 与 opaque Apply/Call 是业务边界；Handle 的 from 由调用方认证。XXH3 用于完整性，不是身份认证。业务错误在上层适配，不在核心加入 namespace、placement 或备份 schema。
- 固定配置哈希覆盖排序后的 ClusterID/ID/Weight/Priority。选举和提交都必须取得严格大于总权重一半的持久 voter ACK；仅当前 term 日志推进 commit。Weight=0 是 learner，Priority=0 可投票但不参选；正优先级只影响等待，不能抢占稳定 leader。
- 投票先持久 term/votedFor；Append 校验 prev index/term，不能截断 committed prefix。错误或 Apply 失败关闭准入；不把损坏 WAL 当作空盘。
- `entryOptionalLocked` 的只读解码缓存固定最多 8 条，缓存 raw JSON 与 decoded Data 合计最多 1 MiB；超限合法 entry 仍完整读取和校验但不缓存。每次命中前仍在新的 bbolt `View/Get` 中读取当前 WAL，只有 index 与完整原文逐字节一致才复用已经通过 Unmarshal、index 和 checksum/语义校验的 entry；不从内存补成功、跳过磁盘完整性校验或预热未持久内容。raw 在事务内复制，miss 首次返回和每次 hit 返回的 Data 均不与缓存别名；缓存由 Node.mu 保护，Open 发布对象前仅单线程使用。覆盖写、尾部截断、InstallSnapshot 与 CompactWAL 无需依赖主动失效保证正确性；实际 Get 缺失、损坏或关闭错误仍返回。缓存不跨 Open 生命周期，不改变 JSON、校验、确认、重放或 snapshot 边界。
- Propose 等待 quorum durable commit 与本机 Apply。超时不回滚，已追加时返回非零 index 和 ErrIndeterminate。ProposeInTerm 在 proposal gate 内、追加前原子核对准备时 term。`ProposeInTermProof` 在同一 proposal gate/state mutex 下于本机 Apply 完成时返回 index、term、applied、leader/ready proof；Authority weighted adapter 用它替代 proposal 后的第二次完整 `Status()`。旧 `Propose`/`ProposeInTerm` 保持 index/error API；quorum、term fencing、native Apply 和确认边界不变。
- `ProposeInTermProof` 的普通 command 仅在 VotingReady 且 `last==Commit==applied` 时使用单条有界 pending：pending 不属于 WAL、公开 Last/Commit、durable match 或 decode cache。复制沿用 Append/backoff/InstallSnapshot，每个 Call 借用独立 Data；只接纳 exact member/config/term/MatchIndex 的成功 ACK，且只有 VotingReady voter 贡献权重。远端持久 ACK 加潜在 self 权重足够后，同一默认同步 bbolt transaction 写 entry 与 hard Commit；事务成功才发布普通 self/remote match 并通知 Apply，成功仍须等待本机 native Apply。它不批多个 command，不改变 wire/WAL/volume 格式，不关闭或减少事务内 Sync。旧 API、noop、恢复尾部继续原路径。
- pending 由 proposal gate 与 Node.mu 拥有，取消须在释放 gate 前于原 term 写成普通未提交尾部，再沿原提交/读屏障流程解决；换 term、Close 或 fatal 则丢弃未确认 pending，旧 ACK 不得重用。已发送 proposal 的失败返回非零 index 与 ErrIndeterminate。Close 仍 cancel/join Call 与 Apply 后关闭 WAL，不额外启动 pending goroutine；Call/Apply 必须响应其 context。`pendingCommitBefore`/`pendingCommitAfter` 仅为包内测试注入原子事务提交前/后断点，生产为 nil；回调在 Node.mu 下执行，不得递归 Node API。snapshot/compaction 只使用 durable applied prefix，晚到 ACK 对应已被 snapshot 覆盖的条目直接丢弃。
- ReadBarrier 每次使用新 quorum round，捕获完整 last，等待其 commit/apply。当前 term 无 commit 时先提交 noop；稳态以本轮新 ReadID 空 Append 确认精确 term/prefix，不复用旧 ACK、不增长 WAL。Status 不是准入证明。
- `CreateSnapshot` 只在已 `Apply` 的前缀捕获 opaque FSM payload，与 Apply 串行；文件、本地 bbolt anchor、长度与 XXH3 校验先持久，再从 `S+1` 重放完整保留的 committed tail。`RestoreSnapshot` 在 Start 重放前调用，快照本身不投票、不贡献 ACK、不授权读，也不得回退 fence/epoch。`MaxSnapshotBytes` 有界；损坏、半发布、身份/配置/term 不符或旧 generation fail closed。`PendingSnapshot`/`InspectPendingSnapshot` 可在不 Start、不执行 Restore/Apply 的前提下读取同一已验证 checkpoint；调用方仍须用最终 callback 再 Start，检查不会预留运行态。
- 落后 follower 的 `install_snapshot` 只由当前 term 的正权重可参选 leader 发起；接受方校验已认证 sender、cluster/config/node、term、snapshot index/term、generation、本地 durable commit 和 payload/chunk 长度与 XXH3。传输按 `MaxSnapshotChunkBytes`（默认受 `MaxBatchBytes`/1 MiB/`MaxSnapshotBytes` 约束）分块，写入私有 staging；只有全量 sync、长度/checksum 和 envelope 验证通过后才原子发布 snapshot 与 bbolt anchor/hard commit，再调用 `RestoreSnapshot`，设置 applied=`S` 并从 committed `S+1` tail 重放。最终 chunk 的 `SnapshotInstallTimeout` 默认 30s、上限 10m，RPC callback 必须对齐组装层的消息/context 上限。
- 相同 chunk 可按 offset 和原文 checksum 幂等重试；已完整安装的相同 generation 直接成功且不重复调用 native restore。冲突内容、跨已 staging 字节的重复、缺口、超限、取消和旧 term 均拒绝或丢弃私有 staging，active snapshot/WAL 不变。安装响应携带 generation 和最终 `MatchIndex=S` 只用于该传输确认，绝不设置 leader `match`/`peerVoting`、推进 commit、授予投票或充当 AppendEntries ACK；只有后续真实 append ACK 可恢复提交权重。active snapshot 已匹配而本地 commit 更高时，shortcut 仍保留 commit/applied/term/generation 并返回 `MatchIndex=S`，leader 只恢复到 `S+1`。
- 发布收尾不调用 `os.ReadFile`：全量 staging sync/close 后按声明的 `TotalBytes` 精确打开、stat、读取并拒绝 trailing data，再以同一 bytes 构造 envelope。`RestoreSnapshot` 的现有 API 仍要求一次完整 `[]byte`，因此单次安装至少物化一份 payload；硬上限是 `MaxSnapshotBytes<=1 GiB`，峰值还受 `MaxSnapshotChunkBytes`、header 和 JSON/base64 组装层影响，不随磁盘文件多余尾部无界增长。chunk 用显式 `WriteAt(offset=已 staging size)`，short write 会续写，零写或错误整次丢弃 staging；因此后续 offset>0 不会写到隐含文件位置，leader 会从 offset 0 重启并收敛。
- 发布顺序为完整 envelope temp、同目录 rename active snapshot、目录 sync、同一 bbolt 事务写 anchor/hard commit。文件已 rename/目录已 sync但 bbolt 尚未提交时，Open 会重验 envelope 并从文件补写 anchor/hard，durable commit 不回退；bbolt 已提交而 native restore 失败时节点 fail closed，Close/Open 后仍从该 snapshot 恢复，不能退回旧 WAL。Open 只清理未激活的 payload staging 与 `snapshot-install-envelope-*` temp，已 rename 的 active envelope 由上述校验接管；重试从头开始而不是信任半成品。
- `CompactWAL(ctx)` 不接收任意 through，只删除 `index <= S`，其中 `S` 是当前已 applied、durable commit 覆盖、且文件 header/长度/payload XXH3、bbolt anchor 与内存状态完全一致的 active snapshot `LastIncludedIndex`；必须保留 `S+1..last` 连续 tail，包括 committed-unapplied 与未提交尾部，不能把 `applied` 当回收上界。事务内同时删前缀并写独立 `weighted-raft-compaction-v1/marker`，任何错误整体回滚；重复调用幂等。marker 版本覆盖身份、回收 frontier 和当前 snapshot anchor checksum，并要求 compacted term 不大于 anchor term、同 index 时 term 精确相等；Open 对空值/坏 marker、缺 snapshot/anchor、stale generation、前缀残留或保留 tail gap fail closed；旧库无 marker 可兼容，但缺前缀必须由 snapshot 覆盖。CompactWAL 遇持久完整性错误使节点 fail closed，取消、瞬时 I/O 与可回滚事务错误除外。物理页只进入 bbolt freelist，不承诺文件缩小。成功 restore 与 committed tail 全量重放完成才在本进程记录 verified proof，`RestoreSnapshot` 非 nil 或新建 snapshot 本身不代表已验证；proof 不跨重启。该 primitive 的生产调用只经 `fs/cluster/authority` 的默认关闭 admin 门禁；启动、恢复和 snapshot 创建均不自动触发，在线成员变更仍不在本包。
- InstallSnapshot 本身只替换/截断与新 snapshot 冲突的未提交尾部，不删除仍在保留区间的 committed prefix，也不允许回退已有 durable commit；需要删除更早前缀时必须显式 `CompactWAL`。startup 可接受旧 snapshot 留下的已覆盖 WAL prefix 加新 snapshot base；新 `S+1..last` tail 必须完整。无 snapshot 的小落后先按 `MaxBatchEntries`/`MaxBatchBytes` 有界 Append；next 落到 snapshot base 或更早时改走 InstallSnapshot，单条合法大 entry仍可独占一批。
- Initialize 仅离线首次预建投票身份，拒绝覆盖；runtime 不可用 Bootstrap=true 掩盖丢盘。空盘恢复排除自身，取得存活 weighted quorum 对同 term/leader 的证明、当前 term commit、完整 native Apply 后，同事务持久 leader vote 与 VotingReady。
- InitializeFromCommands 只接收可信离线 opaque command 流，复制 bytes 后有界持久，再 commit 和 NOREPLACE 发布；流错误、取消和过大 command 不发布，yield 错误保持 sticky。不得调用业务 Apply/Call。原 voters 必须停止隔离；业务镜像校验由调用方负责。
- Start 先串行重放所有 committed commands，再启动选举；noop 不调用 Apply。调用方拥有 native DB，Apply 必须通过同事务 marker 幂等。Call/Apply 响应取消；Apply 不得递归 Propose、ReadBarrier 或 Close。Close 等待任务退出后关闭 WAL。
- 2026-11-22 真实强杀证据：Linux `TestRaftCompactWALCrash*` 以 `os.Args[0]` 启动子进程并 `SIGKILL`。`compactWALWithHook` 只给包内测试注入“事务提交后、内存 marker 发布前”回调，生产两处均为 nil。`before-commit` 场景验证前缀删除与 marker 一起回滚、snapshot+tail 恢复、重试成功；`after-commit` 场景验证 durable marker/已删前缀保留、数据正确、幂等重试与第二次重开水位。仍缺真实掉电、torn write、目录 fsync 失败证据，不能据此声称生产自动压缩或物理文件缩小。

- 移动或重命名不能改变 wire JSON、配置哈希、WAL bucket/key/checksum、文件名或持久确认边界。
验证：`CGO_ENABLED=0 GOWORK=off go test ./utils/raft ./fs/cluster/authority ./cmd/...`，以及
`CGO_ENABLED=1 GOWORK=off go test -race ./utils/raft ./fs/cluster/authority`。
真实 HTTP 测试覆盖加权分区、当前任期绑定、新轮读屏障、完整重放、空盘恢复、冲突尾部、坏日志、取消与并发关闭；离线导入覆盖流错误/取消/超限不发布和重放。本地 snapshot 测试覆盖 applied 边界捕获、Apply 阻塞、tail 恰好一次重放、restore 失败、payload/长度/过期 generation 拒绝及 anchor 缺失 fail closed。InstallSnapshot 的三节点 TCP/HTTP 测试还覆盖空盘与保留旧前缀的落后 follower、已安装 snapshot 被更新 generation 替换后重启、损坏/超限/取消/丢失 chunk ACK 重试、重复完整安装不重调 native restore、失败不发布半成品、snapshot response 不成为投票或 Append ACK，以及安装后真实 append 提交并应用新命令。崩溃复核另覆盖低于本地 commit、同 index 错 term、旧 generation、active snapshot shortcut 在更高本地 commit 下不回退、rename 后 bbolt 前崩溃、bbolt 后 restore 失败 Close/Open、Open 清理未激活 staging/envelope temp、staging 丢弃后真实 leader 从 offset 0 重启收敛，以及 `WriteAt` 短写/零写/错误和精确读取拒绝 trailing data。

`entry_cache_test.go` 覆盖 cold/hit Data 与借入 raw 独立性、warm 后覆盖/bitrot/坏 JSON/index/语义/删除/关闭、真实 Handle Append 冲突截断与末项非法整批拒绝、InstallSnapshot 删旧尾后重写、真实 CompactWAL 事务回滚和删除、重开 WAL 全量验证及条数/原文+Data 字节上限。直接 Handle 与本地 bbolt fixture 只证明这些代码边界，不是跨机网络或掉电资格。`BenchmarkWeightedRaftEntryRead` 对同一 payload 比较完整 checksum decode、真实 DB uncached/warm，以及轮读 9 条自然 cold miss；记录 allocs，运行必须显式固定 `-benchtime`/`-count` 且总操作数不超 1,000,000，不把 cache 清零计为生产 cold miss 成本。

2026-11-26 当前实现、真实事务ID/错误计票负控/强杀与产品恢复、实际性能观察及benchmark权重元数据限制见 [pending atomic commit](../../docs/weighted-pending-atomic-commit-20261126.md)。
2026-11-27 `Handle` 的 append 成功返回在 commit 不变时复用入口 `responseLocked` 的 CommitTerm lookup，仅刷新动态 role/leader/term/commit/ready；commit 推进仍重新校验 WAL。Entry checksum、quorum、Sync、Apply 和 wire 保持，见[response term reuse](../../docs/raft-response-committerm-reuse-20261127.md)。
2026-11-27 append 的 `PrevLogIndex == Commit` 路径复用同一 `responseWithCommitTermLocked` lookup；只有 lookup 成功才跳过重复 `termAtLocked`，错误仍二次读取并 fail-closed。见 [previous-term lookup reuse](../../docs/raft-append-prev-term-reuse-20261127.md)。
2026-11-27 `replicatePeer` 对一次 Append 的 durable 连续区间调用 `entriesRangeLocked`，在一个 bbolt View 内完成 entry cache/raw/index/checksum 校验；pending proposal 仍按原完整组规则发送，坏 entry fail-closed。该路径只减少读事务数量，不改变确认边界。
2026-11-28 `applyCommitted` 对 committed WAL 使用受 `MaxBatchEntries`/`MaxBatchBytes` 限制的 raw range prefetch：一次 bbolt `View` 复制连续原文，之后仍逐条在原顺序做 JSON/index/语义/checksum 校验和 native Apply；单条待应用项保留原读取路径，避免无可合并工作增加 raw copy。`applyMu`、snapshot/restore frontier 复核、错误 fail-closed 与 WAL/quorum/Sync/commit/applied 边界不变。预取切片遇到后续缺失项时先应用合法前缀再报告同一 fatal 错误，snapshot/restore 变化会丢弃旧切片。它只减少本地 read transaction 次数，未取得端到端性能资格。见[apply range prefetch](../../docs/raft-apply-range-prefetch-20261128.md)。
2026-11-28 `entry_cache_bench_test.go` 增加 `db-raw-range9` 对照：当前 HEAD 以 256B、`-benchtime=1000x -count=3` 测得九条 cold cycle 约 56.7 us、raw range 约 52.7 us；这是本地 WAL read/decode 微基准，不包含 Apply/quorum/fsync，不能写成端到端吞吐资格。
