# Weighted Raft 本机、有界 InstallSnapshot 与受控自动重启验证

日期：2026-11-22。环境见[分布式多写验证环境](multiwriter-environment.md)。本步记录 `utils/raft` 的本机 snapshot 保存/恢复、有界远端安装原语和手动 WAL 前缀回收 primitive：leader 可把已持久化、已 applied 的 snapshot 分块发给落后 follower，再由 follower 从 `S+1` 重放；`CompactWAL` 只在显式调用时删除已验证 active snapshot 覆盖的 `<=S` 前缀。`a8ee1e0` 随后完成 Meta 本机 pending-cut 的 fresh native 安装、participant 注册和 Start 前接线；跨 NodeID pending startup、placement source/local identity rebase 与双摘要 journal 也已接通。本阶段在不修改 `utils/raft` 的前提下，为运行中远端 `InstallSnapshot` 增加精确的可恢复分类和受控进程内 `MetaServer.Run` 重开，并用真实三 Meta + 三 Data 子进程覆盖追赶与选主后的读回。该重启重新执行全部启动门禁，不是活动 native Store 热替换；随后通过默认关闭的 admin-only `authority.raft.compact-wal` 与 `cpfs server raft compact-wal` 暴露同一 manual store gate。启动、恢复和 snapshot 创建仍不会自动压缩 WAL。本机 TCP relay 分区与旧 leader 进程 `SIGSTOP` 已实测；跨物理机、无 relay 的任意网络分区和掉电仍未验证。

## 数据与持久格式

- snapshot 记录 `generation`、`last_included_index/term`、捕获时 `commit/applied`、cluster/node/config hash、payload 字节数和 XXH3-128。
- 文件固定标记为 `CPFSRSN1`，后接大端 header 长度、JSON header 和 opaque payload；同一目录下的 `weighted-raft.snapshot` 是唯一发布路径。
- 新 snapshot 先写同目录临时文件，逐字节回读验证、fsync、原子 rename、同步目录，之后在 `weighted-raft.db` 的 `weighted-raft-snapshot-v1/anchor` 持久同一 header。
- 启动时要求文件与 anchor 的 generation 单调；文件缺失、旧 generation、header/payload 校验失败、term 与 WAL 锚点不符、payload 超限、快照超过 durable commit 或没有 RestoreSnapshot 回调均 fail closed。
- 恢复先调用应用回调，再从 `S+1` 重放保留的 committed tail；noop 仍只推进 Raft applied，不调用业务 Apply。snapshot 不参与投票、ACK 或读屏障。

## 实际命令与结果

```bash
CGO_ENABLED=0 GOWORK=off go test ./utils/raft -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./utils/raft -count=1
```

两组命令均通过。新增测试覆盖：

- 单节点真实 bbolt 日志：snapshot 保存后继续提交两条命令，关闭、空 FSM 重开、恢复 snapshot 后只 Apply 两条 tail，最终状态与关闭前完全一致。
- capture 回调阻塞时 Apply 也阻塞，snapshot 只能取得已应用前缀；释放后尾部恢复。
- payload 翻转、尾随字节、旧 generation、anchor 丢失、缺少 restore callback、restore 返回错误均拒绝；另一个子测试证明完整文件先于 anchor 发布时，可在重开时重新校验并补写 anchor。
- capture 失败不发布 snapshot 文件，也不改变 live anchor；重开仍按完整 WAL 重放。
- 生成号递增；snapshot 不改变当前 term、commit 或 applied 边界。

## 有界 InstallSnapshot 核心

`install_snapshot` 请求携带一个 `SnapshotInstall` chunk，使用固定 header 的 generation/index/term/commit/applied、总长度、offset、整 payload 与 chunk XXH3。leader 只从已经发布并仍与 live `snapshotState` 一致的 `weighted-raft.snapshot` 流式读取，不对每次传输重新调用 native capture。`MaxSnapshotChunkBytes` 默认受 `MaxBatchBytes`、1 MiB 和 `MaxSnapshotBytes` 约束；RPC 组装方仍须为 JSON/base64 和自身消息上限留余量。普通 chunk 使用 `RPCTimeout`，最终发布使用 `SnapshotInstallTimeout`（默认 30 秒，最大 10 分钟）。

follower 在任何持久写入前核对已认证 physical sender、cluster/config/node、term、snapshot generation、last included index/term、本地 durable commit、payload/chunk 长度及校验。低于本地 durable commit、旧/冲突 generation、落后 applied term、超限、空 chunk 或坏 checksum 都 fail closed。chunk 写入私有 `.weighted-raft.snapshot-install` staging；offset 完全相同且字节一致的早期重试保留已有进度，缺口或跨已 staging 字节的冲突会删除整次 staging，active snapshot 与 WAL 保持不变。

全量 staging 先 fsync/关闭并验证整 payload，再流式构造 `CPFSRSN1` envelope、sync 和回读验证。只有此后才在 `applyMu`/状态锁下重验 leader/term 与 durable commit，原子 rename snapshot、同步目录，并在同一 bbolt 事务发布 anchor 和 hard commit。随后调用 `RestoreSnapshot`，设置 applied=`S`，唤醒从 `S+1` 开始的 committed tail Apply。发布前取消只留下可清理 staging；发布后 native restore 失败则关闭准入，下次 Open 必须先恢复已验证 snapshot，不能退回旧 WAL 宣称成功。

InstallSnapshot 响应包含 `SnapshotGeneration` 和最终 `MatchIndex=S`，但 leader 只用它把该 peer 的 `next` 推到 `S+1`，不更新 `match`、`peerVoting` 或 commit；它不是投票或 AppendEntries ACK。startup 允许被新 snapshot 覆盖的旧 WAL prefix 与 `S` 共存，并要求 `S+1..last` tail 连续，以支持重复更新 snapshot generation 后重启。InstallSnapshot 不删除受保护的 committed prefix；更早前缀只能由后续显式 `CompactWAL` 回收。

三节点真实 HTTP/loopback TCP 测试使用 257–700 字节的显式 chunk 上限，实际观察到多块传输。覆盖：

- snapshot 已生成后空盘 follower 安装、调用 native restore、追平 tail，再提交/应用新命令并重启恢复。
- 落后 follower 保留旧 WAL prefix 时安装；随后安装更新 generation，保留旧 prefix 再重启仍恢复新 snapshot。
- 损坏 chunk、超限 chunk、RPC context 取消和丢失中间 chunk 响应后重试；早期 offset=0 chunk 重发不会重置 staging。
- 完整重复安装经真实传输返回成功，但 native restore 计数不增加；跨 staging 字节的冲突重复被拒绝并清理 staging。
- 分块进行中持续损坏时 snapshot 文件不发布、applied/generation 不前进；停止注入后同一 leader 可重新安装并收敛。
- 错误 identity/config/sender、旧 term、旧 generation、same-generation 不同内容、回退 base、超出 envelope/chunk 上限均拒绝。
- InstallSnapshot response 不含 vote；leader 的 peer match 不被 snapshot 更新，阻断真实 append ACK 时提案保持 indeterminate。

```bash
GOWORK=off go test ./utils/raft -run 'TestWeightedRaftInstallSnapshot' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./utils/raft -run 'TestWeightedRaftInstallSnapshot' -count=1
```

普通目标测试通过（约 4 秒，8 个顶层 InstallSnapshot 测试）；race 对完整 `utils/raft` 与 `fs/cluster/authority` 也通过。当前证据是进程内三 `httptest` TCP server 的真实网络栈，不是跨物理机或掉电注入。

## b927ef3 后崩溃与内存复核

独立复核以 `b927ef3` 为基线，新增测试而不扩张 WAL compaction 或生产 Authority 接线。durable commit 的行为由以下逐点证据固定：

- 低于本地 commit 的 snapshot 返回 `ErrDiverged`，commit/applied/generation/base 全部不变。
- index 等于本地 commit 但 term 不匹配时拒绝；更高 request term 可以按 Raft 规则触发 step-down，但 durable commit/applied/base 不变。
- generation 低于 active snapshot 时即使 index 看似可接受也拒绝，已有 commit 与 base 不变。
- active snapshot 已完整安装而本地 commit 更高时，重复 install 命中 shortcut：返回成功和 `MatchIndex=S`、`VoteGranted=false`，但保留更高 commit/applied/term/generation，不重复 native restore，也不会被 leader 计为 Append ACK。
- 完整 envelope 已 rename 且目录已 sync、但 bbolt anchor/hard 仍停留在旧 commit 时，`Open` 会重验 active envelope、补写 anchor/hard，并从 snapshot 的 `S` 建立 commit/applied；`S+1` tail 仍按原规则恢复。
- 发布事务已提交但 `RestoreSnapshot` 失败时，节点 fail closed；`Close` 后以成功 callback `Open`，status 仍显示同一 durable commit/base，`Start` 先恢复 snapshot 再打开准入，不能靠回退旧 WAL 绕过。
- 崩溃遗留的 `.weighted-raft.snapshot-install` 和未 rename 的 `snapshot-install-envelope-*` 都不是权威状态；`Open` 清理它们，后续 install 从 offset 0 重建并成功。
- 真实三节点 loopback 测试在非最终 chunk 成功后主动丢弃 follower staging。leader 的同 chunk 重试因 offset>0 无匹配 staging 而失败，下一次复制周期观察到新的 offset=0 并最终收敛，证明整次丢弃策略可从零安全接管。

内存方面，完成路径已删除 `os.ReadFile(stagingPath)`。staging 在 sync/close 后按声明的 `TotalBytes` 精确 `stat`、分配、`ReadFull`，并额外读取一字节拒绝 trailing data；随后同一 bytes 构造并流式回读校验 `CPFRSRSN1`。现有 `RestoreSnapshot(ctx, Snapshot)` API 仍需要一份完整 `[]byte`，因此不能宣称常量内存：硬上限是 `MaxSnapshotBytes` 1 GiB，峰值至少包含该 payload，另加一个 `MaxSnapshotChunkBytes` chunk、header 和组装层 JSON/base64 工作区。该上限不再由文件实际大小或验证后的第二次 `os.ReadFile` 决定。

chunk 写入改为显式 `WriteAt(offset=staged size)`，不再依赖文件当前 seek position；短写继续写剩余部分，零写或任何错误返回失败并整次删除 staging。单元测试用最大 2 字节的 `WriterAt` 证明短写在正确 offset 接续，并覆盖零写、写错误和取消。由于失败后 `snapshotInstall=nil`，后续非零 offset 会被拒绝，网络测试证明 leader 从 offset 0 重启。

```bash
GOWORK=off go test ./utils/raft -run 'TestWeightedRaftInstallSnapshotDurableCommitNeverRegresses|TestWeightedRaftInstallSnapshotCrashPublicationRecovery|TestWeightedRaftInstallSnapshotStagingLossRestartsAtZero|TestWriteSnapshotChunkUsesExplicitOffsets|TestReadSnapshotInstallPayloadIsExactAndBounded' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./utils/raft -count=1
GOWORK=off go vet ./utils/raft
```

## 手动 WAL 前缀回收

`Node.CompactWAL(ctx)` 不接受调用方 through。唯一目标上界是 active applied snapshot 的 `LastIncludedIndex` `S`，并要求 `S` 不晚于 durable commit 和 applied；删除集合严格为 bbolt log key `index <= S`，`S+1..last` 全部保留，因此 committed-unapplied 与未提交 tail 都不会被回收。这里不使用 applied 作为任意前缀上界。

写入前在同目录流式重验 active envelope：文件 magic/header、精确文件长度、payload 长度与 XXH3、bbolt anchor 和内存 generation/index/term/commit/applied/长度/checksum 必须完全一致。随后逐条验证完整 WAL，要求 `S+1..last` 连续、durable commit 位于保留 tail、live `last` 与磁盘 tail 一致。删除前缀和写独立版本化 `weighted-raft-compaction-v1/marker` 在同一 bbolt 事务中完成；包内错误注入证明任意事务错误会同时回滚删除与 marker。重复调用检查相同 frontier 后直接幂等成功。

snapshot restore proof 仅存在进程内并绑定 generation/index/term/header checksum。只有 `RestoreSnapshot` 成功且同一 snapshot 的 committed tail 全量重放完成，Start 才把它标记为 verified；配置了回调、创建新 snapshot 或重启读到文件都不算 proof。InstallSnapshot 在 durable envelope 发布、native restore 成功且 installed commit 已 applied 后建立同等 proof。新 snapshot 会清除旧 proof，因而同一进程内必须重新经历严格恢复边界才能继续 forward compact。

`Open` 验证 marker 的格式版本/身份/checksum、snapshot anchor 的 generation/index/term/checksum、marker frontier 不超过 anchor 与 durable commit，并拒绝 compacted prefix 残留或 gap。旧库没有 marker 仍可打开，但缺失前缀必须由 active snapshot 覆盖；无 snapshot 的缺前缀、缺 snapshot 文件/anchor、stale generation、坏 marker 和 tail gap 均 fail closed。页面删除只进入 bbolt freelist，不 copy/rename 在线 DB，也不声称物理文件缩小。

```bash
CGO_ENABLED=0 GOWORK=off go test ./utils/raft -run '^TestRaftCompactWAL' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./utils/raft -count=1
CGO_ENABLED=0 GOWORK=off go vet ./utils/raft
```

`TestRaftCompactWAL*` 覆盖 verified restore 门槛、保留 committed-unapplied/未提交 tail、二次幂等、旧库无 marker、坏 marker/anchor/generation、缺 snapshot、前缀残留、tail gap、事务回滚、payload 篡改、restart snapshot+tail 恢复、InstallSnapshot 后回收、新 snapshot 推进 marker anchor，以及文件已 rename 但 bbolt 未更新时的接管。当前是进程内文件/事务故障注入；本步没有真实子进程 SIGKILL WAL 回收崩溃测试，已留在 ISSUE。

校验还要求 compacted term 不大于 anchor term，同 index 时精确相等；存在但为零长度的 marker 值显式拒绝。持久完整性错误（`ErrSequence`/`ErrDiverged`、snapshot/anchor 内容不一致等）在 `CompactWAL` 返回后使节点 fail closed，`Status.Ready=false`；取消、瞬时 I/O 与测试注入的可回滚普通事务错误不关闭节点。新增测试同时验证完整性错误事务回滚 WAL/marker 后仍 poison，以及 snapshot payload 篡改拒绝并关闭准入、修复后必须重启才能回收。

新增 `TestRaftCompactWALCrash*`（Linux，真实子进程）证据：父测试先用真实 weighted Raft 生成 snapshot、tail 和状态镜像后关闭节点；辅助进程以 `os.Args[0]` 重开同一目录。在 bbolt 删除前缀+写 marker 事务 callback 内 `SIGKILL` 自己时，前缀删除与 marker 必须一起回滚，重开 snapshot+tail 数据逐项一致，重试 compaction 成功且无前缀残留。在事务已提交、内存 marker 尚未发布时写 ready 文件再 `SIGKILL` 自己时，重开后 durable marker 与删除后的 WAL 前缀都在，数据正确，幂等重试和第二次重开 commit/applied 水位正确。`compactWALWithHook` 只暴露该包内测试边界，生产两处 hook 均为 nil。该证据是进程强杀而非掉电：页缓存仍在，不覆盖 torn write、目录 fsync 返回失败或物理页缩小。

## writerlease domain 状态镜像

`writerlease.SnapshotState` 已能捕获完整 domain 状态，而不只是当前活动 lease：lease 记录（含绝对 `Expires`）、全局 `fence`、全局事件 `epoch` 和最后 applied Authority 序号原子地从同一读锁视图取得。`RestoreSnapshotState` 只允许 fresh manager，并校验版本、容量、identity/range、fence/epoch、租约冲突和 watermark 关系；恢复过的 manager 拒绝第二个镜像，因此进程内不会用旧镜像回退状态。

测试 `TestManagerSnapshotStateRestoresExactFenceAndRevocation` 使用真实加权 Raft Authority，先持久 Fence、Acquire、Renew、精确 Revoke，再关闭重开 inactive Authority/Manager 并仅安装状态镜像；已撤销和旧 epoch token 仍为 `ErrStale`，活动 token 的绝对期限保持，重复恢复被拒绝。`TestManagerSnapshotStateRejectsMalformedAndRollbackImages` 覆盖坏版本、fence/epoch/applied 关系、重复/重叠 lease、零期限与 owner/range 损坏。

## Authority 本机 participant payload

`Authority.CreateLocalSnapshot` 在 `Authority gate -> Raft snapshot/applyMu -> participant` 的锁顺序下捕获完整 applied 前缀。payload 固定标记为 `CPFSAUS1`，v2 包含版本化 JSON header、完整 length-framed Authority entries、按 domain 排序的原生镜像：cluster/node/incarnation/epoch、Raft generation/index/term/commit/applied、Authority `last/committed/applied/head/domain_applied`、journal 条数/字节/XXH3、每域 applied/长度/XXH3 及总长度。journal 保留 abort 决策，连续校验序号、`Previous`、entry hash、决策序、head 和 domain watermarks；它用于将来重建远端 Authority 前缀，不改变本机 restore 仍复用保留 journal 的边界。动态 Role/Ready/Active/Term/Leader/Activation/Voting/Ticket 字段被清零，不能由快照授权服务。

v1 `CPFSAUS1` 仍由新 binary 解码和本机恢复；v1 携带 journal 字段或 v2 缺少/错配 journal section 均显式拒绝。旧 binary 遇到 v2 必须 fail closed，因此回滚需要先停止写者并保留升级前 Authority/Raft 目录及旧备份。当前没有自动把 v2 降级成 v1 的工具。

创建前要求所有已注册 domain 都有 capture/restore participant，并且 Authority 已处于完整 applied prefix；capture 与普通 Commit/Apply 串行，缺 participant、域长度/校验、header 或总大小错误都不发布。`RestoreLocalSnapshot` 只处理保留全 WAL 的本机恢复：先核对当前 journal 中同一 head 与 domain watermarks，再调用 participant restore，之后 Raft 才从 `S+1` 重放 tail。它不接受独立空盘安装，也不会恢复 Trusted leader 状态。

`Authority.PendingWeightedSnapshot` 通过 `utils/raft.InspectPendingSnapshot` 打开并校验持久 Raft 日志/checkpoint，但不 Start、不恢复 participant、不重放 committed tail；`Authority.InspectLocalSnapshot` 再核对 `CPFSAUS1` 身份、保留 journal 前缀和逐域校验和，返回 caller-owned cut/domain 镜像。`StartWeightedRaft` 在未显式提供 callback 时自动安装 `RestoreLocalSnapshot`，零值快照上限使用 Authority 的 1 GiB 上限。`a8ee1e0` 已在生产 `MetaServer.Run` 按该 cut 安装 fresh namespace/placement、打开最终句柄、注册 participant 和 writerlease，再 Start Raft 重放 tail；`1951598` 收紧 Start 前后一次性资源关闭。该启动路径处理启动前 durable pending cut；运行中的落后 follower 现在通过精确 sentinel 和 Meta supervisor 走同一条受控重开路径，而不是替换活动 Store，详见下节。

后续启动接线进一步允许本机 Authority bbolt 丢失或落后：`prepareMetaSnapshotStartup` 先读取 durable pending v2 cut，要求本地 Raft anchor/hard state 与独立 `InspectSnapshotForConfig` 完整验证，再尝试用保留 journal 校验。若 journal 不可验证，先关闭临时 Authority，`InstallSnapshotBase` 以硬链接 backup 和原子 rename 重建基线，写回 destination NodeID，重开后逐字段核对 version/cluster/peer/incarnation/epoch/role/consensus、last/committed/applied/head/domain watermarks，并确认 Ready/Active/Pending/Term/Leader/Activation/Voting/Fence 均为零。随后才执行 namespace/placement fresh 安装、最终打开、participant/writerlease 注册和 Raft tail 重放。source NodeID 可以不同于 destination，但只能走这条已验证的 base 重写路径；payload、Raft cut、source/destination 身份任一未验证均 fail closed。

writerlease 的 `New` 已注册 participant，`CaptureSnapshot` 将完整 `SnapshotState` 绑定到 Authority cut；restore 只安装到 fresh manager。真实单节点加权 Raft 测试覆盖了 Fence/Acquire/Renew/精确 Revoke 后创建 snapshot、继续追加 tail、关闭重开并自动 restore，再验证 tail 只 Apply 一次、活动 lease/绝对期限保持、撤销 token 仍 stale。另一个 Authority 测试用两个 fake domain 验证 capture 阻塞普通 Commit、domain watermark、head 与 payload 校验，以及缺失 participant 时拒绝创建。

## Authority journal 基线安装

`authority.InspectSnapshotForConfig` 仅验证 v2 `CPFSAUS1` 与 destination 的 cluster/peer/incarnation/epoch 和 source Raft cut，不去比对本地保留 journal；`InstallSnapshotBase` 再把它重建为一个真实 bbolt Authority 基线。source 与 destination 可使用不同 NodeID；source Authority 必须处于零动态状态的完整 follower cut，journal/domain image/watermark 必须一致。已有目标只允许相同 committed prefix 被替换；本地已 ahead 或同序号历史不同都会 fail closed，目标字节不变。

替换不把旧 authority 路径先移走：先对旧 inode 创建唯一 `.backup-*` hard link 并 fsync 目录，再把已 `Sync`/关闭/重新验证的 `.install-*` 文件原子 rename 到固定 target，最后再次 fsync 目录。崩溃最多留下旧 target、新 target 或额外 backup link，不会留下 target 缺失；exact-cut 重试只重做目录屏障，不创建新 backup。安装失败保留旧 target 和 backup 供检查，私有未发布 install 文件不是权威状态。

测试使用真实单节点加权 Raft 生成 v2 cut，再安装到另一个 NodeID、另一个绝对路径；覆盖空目标、旧 target 保留 inode、ahead/分叉零改动、损坏/错身份/legacy/journal watermark 拒绝、1025 条含 abort 的 journal、预取消和事务中第 1024 条后的取消、exact-cut 幂等。`OpenWithSnapshot` 是“安装后打开”的组合入口，不启动 Raft，也不安装 namespace/placement/Raft hard state。

placement 启动安装不再把路径型 source identity 与 destination 混为一谈。preflight 从已认证/已提交 `CPFSAUS1` 的 placement payload 只读取得 source `format/storage-identity`；local identity 从现有目标 `CheckSnapshot` 读取，目标缺失时使用 `clusterstore/v1:` 加规范化最终路径，即后续 `Open` 将初始化的同一值。`InstallSnapshot` 显式接收两值，仅在私有 staging rebase source marker，并重建 canonical 镜像。最终 target 发布前 `VerifySnapshotRebase` 重新绑定完整 source payload Bytes/SHA-256、source/local identity、精确 applied 和“仅排除 identity”的逻辑 fingerprint，返回实际 local candidate Bytes/SHA-256；不信任 installer 自报结果。

安装 journal v2 同时保存 source payload 与 local candidate 的 Bytes/SHA-256。exact-cut 幂等与 crash retry 都用 candidate 元数据复核 local 文件，不能用 source 物理 SHA 代替；journal 中任一 source/local identity 或 candidate 摘要不匹配都 fail closed。旧 v1 journal 由于没有独立 candidate 摘要而严格拒绝，保留现场供人工检查；不会静默迁移或覆盖 target。

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run 'TestInstallSnapshotBase' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority -run 'TestInstallSnapshotBase' -count=1
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -count=1
CGO_ENABLED=0 GOWORK=off go vet ./fs/cluster/authority
```

以上目标测试、Authority 包测试、race 与 vet 通过。`cmd/server` 的真实 bbolt/weighted Raft 组装回归删除源 `authority.db` 后启动生产 `MetaServer.Run`，确认空 journal backup、namespace/placement ahead backup、两域 pending cut 安装、Start 后 tail 重放和关闭释放；另验证安装后 cut 校验拒绝动态状态、head 与 watermark 偏移。任何一步失败都发生在 listener 服务启用前且不开放准入。

跨 NodeID 的真实 bbolt/weighted Raft 回归使用两套绝对路径：源 `meta` 生成 `CPFSAUS1`，目标 `meta-destination` 通过真实 Raft durable install 形成 pending anchor；随后验证 `InstallSnapshotBase` 写回 destination NodeID、destination applied/watermark、namespace 源树/旧数据替换、placement 跨路径 rebase、旧目标精确 backup、journal crash retry 和 destination 两次重开。错误 source identity、source hash、伪造 source NodeID 与错误 peer/config 都在修改目标前失败；旧 namespace/placement 字节保持不变。exact-cut 再调用不新增 backup 或 candidate。

```bash
CGO_ENABLED=0 GOWORK=off go test ./cmd/server ./fs/cluster/placement ./fs/cluster/authority -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server -run 'TestCrossNodePendingMetaSnapshotStartupRebasesAndRetries|TestReplaceSnapshotTarget|TestSnapshotInstallJournal|TestPendingMetaSnapshot' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/placement -count=1
CGO_ENABLED=0 GOWORK=off go test ./... -count=1
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

上述目标包、placement race、全仓测试、vet 与纯 Go build 在本步通过。全仓测试既是存储语义变更的回归，也再次覆盖 `utils/raft` 现有测试；本步没有修改 `utils/raft` 或启用其 compaction 调用。

本轮在基于 `2a2d54e` 的隔离工作树运行：

```bash
CGO_ENABLED=0 GOWORK=off go test ./cmd/server -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server -run 'Test(VerifyMetaAuthorityBaseCut|MetaServerRunRebuildsLostAuthority)' -count=1
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

上述构建、server 包与全仓 vet 通过，目标 race 通过。整仓并行 `go test ./...` 初次再次触发 `TestMetaRaftNamespaceBackupRestoreGenesisPreservesOtherTenant` 的 `0 required replicas unavailable`，定位为 leader 切换后立即读取、Data 路由尚未重新就绪的测试竞态。测试现在只对既有正文读取做 2 秒单次、8 秒总限的有界等待，写入仍单次执行；随后连续两次整仓 `go test ./... -count=1` 通过。

## 真实 Meta 子进程 Authority 丢失恢复

2026-11-22 在基于 `34688cb` 的干净 detached worktree 中新增
`TestMetaAuthorityBaseInstallRealProcessRestart`。测试仅由
`CPFS_META_RESTART_BINARY` 启用，使用同一真实产品二进制分别启动 `init`、1 个
Meta、3 个 Data 和 `server snapshot create`；不设置该变量时明确 Skip。端口先由
测试进程以 `127.0.0.1:0` 预留再释放，Meta、Data、临时 Gateway 占位地址互不重复，
目录和角色凭据全部位于本次 `MkdirTemp` 根目录。Meta 显式使用隔离且未启动服务的
临时 Gateway 地址，避免访问默认 `127.0.0.1:7420`。长驻子进程记录 `/proc` start
time 和包含隔离根目录的 cmdline，停止前再次核对归属。

实际命令：

```bash
TREE=/path/to/detached-34688cb-tree
cd "$TREE"
mkdir -p bin run
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
CPFS_META_RESTART_BINARY="$TREE/bin/compactfs" \
CPFS_META_RESTART_WORK_ROOT="$TREE/run" \
CPFS_META_RESTART_KEEP=1 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaAuthorityBaseInstallRealProcessRestart$' \
  -count=3 -v -timeout 5m
```

构建产物 SHA-256 为
`c3c36d11b9f56fef3b493d6ed68d3b15aeda7da39870ff15e203e3c6587b3c12`。三次目标
运行均 PASS，单次约 3.55、3.59、4.55 秒，`go test` 总计约 11.88 秒。每轮实际流程：

- Meta 创建 `baseline.bin` 的 524288 字节并经 `Sync(ctx, true)` 确认，再通过经过
  认证的 admin control RPC 创建 snapshot。三次均为 generation 1、Raft index 37、
  term 1，payload 约 74.4 KiB。
- snapshot 后创建 393216 字节 `tail.bin` 并确认提交，随后以
  `os.Process.Kill`（SIGKILL）强制终止 Meta，记录实际 PID/方式和退出状态。
- 只删除 `authority/authority.db`；`authority/raft/weighted-raft.db`（262144 字节）
  与 `authority/raft/weighted-raft.snapshot`（约 74.8 KiB）仍在。
- 使用相同配置、`meta-a` NodeID 和同一已分配端口重启；测试先确认端口释放，再等待
  `/healthz` 和 `/replicaz` 显示 `Active+Ready+Leader`。三次均恢复为 term 2、
  Authority last/applied 64。
- 重启后精确读回 baseline 与 tail，再创建、提交并读回 131072 字节新 probe；证明
  恢复后仍能接受新提交。`.authority.db.backup-*` 恰好一份，独立解析得到同一
  `meta-a` 身份和 `Last=0` 的安装前空 journal。
- 最后全部 Meta/Data 以 SIGTERM 干净退出，并确认原 Meta/Data 监听地址重新可绑定。
  失败时隔离根目录、report 和各子进程日志保留并通过 `t.Log` 输出；成功默认清理，
  `CPFS_META_RESTART_KEEP=1` 时保留。`CPFS_META_RESTART_WORK_ROOT` 只选择隔离父目录。

该真实子进程回归固定在本机同 NodeID 的 base install 路径；跨 NodeID 另有进程内真实 bbolt/weighted Raft 组装测试，但它不是多 Meta 子进程证明。这两项早期回归都不覆盖运行中 InstallSnapshot；下一节的三 Meta + 三 Data 子进程测试单独补这一路径。它们仍不覆盖真实掉电/torn write/目录 fsync 注入、WAL 裁剪、跨物理机或吞吐。

## 运行中 InstallSnapshot 的受控自动重启

`fd5e1b1` 在 Authority 增加 `ErrSnapshotRestartRequired` 和进程内 `SnapshotRestartState`。运行中 `RestoreLocalSnapshot` 只有在本地 `InspectLocalSnapshot` 失败、同一已持久 payload 又通过独立的 `InspectSnapshotForConfig` 完整 v2 校验，并且本机 Authority 是可由该 journal 覆盖的安全前缀时，才记录最高 generation/index/term、payload SHA-256、source/destination NodeID 和本地 committed 水位并返回 sentinel-wrapped error。损坏的 `CPFSAUS1`、cluster/node/incarnation/epoch 不符、本地 committed prefix/head 分叉、participant restore 失败以及其他不满足前缀关系的错误仍保持原普通 fail-closed 错误，不会设置重启标记。

`1554ed1` 让 `MetaServer.Run` 在 `StartWeightedRaft` 成功后轮询 typed in-process 标记，不解析日志或错误字符串。命中后先退出运行循环，再由既有 defer 顺序停止 files/native Services、Raft、Authority、HTTP serving/listener、transport、bootstrap 和数据库/路径锁，最后返回携带同一 cut 的 typed sentinel。进程入口的 weighted Meta supervisor 只重试该类型错误：非 sentinel 立即返回；退避从 200 ms 指数增长并响应 ctx；连续相同 generation/index/term 最多重试三次，更高 generation，或同 generation 下更高 index/term，视为进展并重置计数。取消或 SIGTERM 正常返回 nil，不改变正常退出码。

`05f892c` 把“请求重启”和“资源已全部关闭”分开判定。`namespaceServices.Close` 会尝试关闭全部 file services 和 native runtimes，即使其中一个先失败；`MetaServer.Run` 捕获 transport、Authority、HTTP shutdown 及 runtime close 错误。只有所有 cleanup defer 都成功时才返回 sentinel；任一 close 失败就返回不满足 sentinel 检查的 blocked error，记录原 cut 和 cleanup 错误，supervisor 立即退出，不会在旧数据库锁或 listener 可能仍被持有时重新打开。

每次重试都新建 `MetaServer` 并重新执行完整启动门禁：重新绑定 listener、读取/消费 bootstrap 与 Raft durable pending cut、按需安装 Authority base、安装/验证 namespace、placement、writerlease 的 fresh native cut、打开最终句柄、注册 domain/participant、Start Raft restore 并从 `S+1` 重放 tail。它不从未关闭的 listener、Store 或数据库 handle 直接打开第二个实例。

真实 bbolt + 单节点 weighted Raft 测试 `TestRuntimeInstallSnapshotRequiresRestartAndPreservesPublishedCut` 通过实际 `raft.Node.Handle("install_snapshot")` 发出完整 payload，验证 sentinel/typed cut、Raft fail-closed 状态、snapshot 文件关闭前后字节一致，以及重开后 generation/index/term/commit/applied 和 pending payload 未回退。`TestRuntimeInstallSnapshotRestartClassificationFailClosed` 覆盖坏 `CPFSAUS1`、destination identity 不符、本地 journal committed prefix 分叉和本地 inspect 成功但 participant restore 失败，均不设置重启标记。`TestWeightedMetaSupervisor*` 覆盖只重试 typed 信号、无进展上限、更高 cut 进展、取消和成功退出；`TestNamespaceCloseAttemptsAllOwnersAfterFailure` 与 `TestMetaSnapshotRestartCleanupFailureBlocksSupervisorRetry` 注入 file/runtime/Authority close 失败，要求继续尝试其余 owner，并禁止 supervisor 重开。

`bf89cb9` 增加 opt-in 真实产品二进制回归 `TestMetaRuntimeSnapshotInstallAutoRestartRealProcess`：启动三个真实 Meta 和三个真实 Data，写入并 backend-sync `baseline.bin`，SIGKILL 一个落后的 Meta follower，leader 继续写入 `gap.bin` 并通过认证 admin RPC 创建 snapshot，再提交 `tail.bin` 后重新启动该 follower。leader 的真实 `InstallSnapshot` 使该进程记录 `attempt=1` 的 typed 重启，并在同一产品 PID 内重新完成 listener bind、Authority/native base 安装和 tail 重放。测试核对 Authority、namespace、placement 的旧 target backup，已安装 Raft snapshot 的 generation/index/term/payload SHA-256，Raft/namespace/placement 水位，以及 baseline/gap/tail/probe 的逐字节读回。第三个 Meta 配置为 priority 0 不参选，因此停掉原 leader 后只有恢复后的 follower 能当选；最终读回明确经过该自动重开的 Meta。最后以 SIGTERM 停止所有子进程，并检查全部端口可重绑及 Authority 数据库锁已释放。

本机在 `05f892c` 上实际运行一次观察到初始 leader `meta-2`、被停 follower `meta-1`、snapshot generation 1/Raft index 55/term 1/payload 109953 字节；tail 后 Raft last/applied 77、namespace 76、placement 63。命令连续三次通过，总耗时 12.123 秒；三次 snapshot 分别落在 Raft index 55 或 56，payload 长度随选中的 applied cut 变化：

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
  CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaRuntimeSnapshotInstallAutoRestartRealProcess$' -count=3
```

该证据是同机 loopback 的真实 HTTP/产品子进程，不是 mock；它证明自动重开可在三 Meta quorum 与三 Data RF3 路由下完成 follower 追赶和后续选主读回。它仍是受控进程内重启，不是活动 native hot swap，也没有覆盖跨物理机网络、掉电/torn write、WAL 自动压缩或长时间运营压力。

## 运行中 follower 传输隔离与旧 leader 暂停

`TestMetaRuntimeSnapshotNetworkIsolationRealProcess` 是另一个由 `CPFS_META_RESTART_BINARY` 启用的真实产品子进程回归。测试先启动三个 Meta voter 和三个 Data；每个 Meta 的 advertised endpoint 都是测试进程拥有的 loopback TCP relay，产品实际监听另一个内部地址。因此，relay 关闭已接受连接并拒绝新连接时，其他成员无法通过该成员声明的 endpoint 建立双向连接，而该 Meta 的进程、bbolt 和 Raft 文件仍保持存活。这个机制是测试拥有的 relay，不是 Linux netfilter、容器网络或跨物理机故障。

执行顺序如下：

1. 通过 leader 写入并 `Sync(ctx, true)` `baseline.bin`，确认精确读回。
2. 选择一个存活 follower 并阻断其 relay；确认外部 endpoint 不可达且进程未退出。
3. leader 写入 `gap.bin`，通过认证 admin RPC 创建 snapshot，再写入和 backend-sync `tail.bin`。
4. 恢复 follower relay。该 follower 接收真实 `InstallSnapshot`，命中 typed restart，在同一 OS PID 内完整关闭并重开 `MetaServer.Run`，安装 Authority/native old-target backups，并从安装 cut 后重放 tail。
5. 独立解析 follower 的 `weighted-raft.snapshot`，核对 generation、last included index/term、payload bytes 和 SHA-256 与 admin 返回完全一致；随后验证 Raft/namespace/placement applied 水位。
6. 用 `SIGSTOP` 暂停旧 leader 整个进程，另外两个 voter 选出 replacement leader、提升 term 并提交 `replacement.bin`；`SIGCONT` 后验证旧 leader 追赶且不能覆盖新提交。
7. 停止 replacement leader，仅保留恢复后的旧 leader 与 priority-0 非候选 voter；恢复后的旧 leader 最终当选，经其 endpoint 逐字节读回 baseline/gap/tail/replacement。

本机在 `68355fd` 工作树上构建的产品 ELF 为 57,254,320 字节，SHA-256 `4cc2026faae2f42cf0c64643fe8ec885248f0f980c4232b01c4852544cfdd02d`。一次保留现场运行观察到初始 leader `meta-1`、隔离 follower `meta-2`、snapshot generation 1 / Raft index 37 / term 1 / 92,203 字节 / SHA-256 `55b5b53cd2abe60aee879eb48ceb74a5a0df79d8f64309bf498f986509f8618d`，隔离期间 leader tail applied 到 43；恢复 relay 后 follower 日志记录 `restart attempt=1 ... progress=true`，独立解析的安装文件与 admin payload 的 bytes/SHA 完全一致，follower 实测 applied 43。旧 leader 暂停后 `meta-2` 成为 term 2 replacement leader 并先读回 baseline/gap/tail、再提交 replacement；最终 `meta-1` 在 term 3 当选。

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
  CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaRuntimeSnapshotNetworkIsolationRealProcess$' -count=2
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
  CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server \
  -run '^TestMetaRuntimeSnapshotNetworkIsolationRealProcess$' -count=1
```

本轮 `-count=2` 用时 10.874 秒，目标 race 用时 7.152 秒，均通过；随后保留现场的单次运行用时 6.167 秒（`elapsed_seconds` 6.098）。报告和成功日志放在隔离临时根目录，不提交凭据或运行数据。

这个测试明确有两项边界：旧 leader 使用 `SIGSTOP` 暂停整个进程，并不是只阻断其单条 advertised relay；测试没有证明单 relay 一定能阻止 leader 已有的 outbound heartbeat。它也没有注入内核丢包、双向多路径、跨物理机时钟/网络、断电或 torn write。`SIGSTOP` 不销毁旧 leader 的持久状态，`SIGCONT` 后能够收到新 term 的日志并拒绝旧状态。测试证明的是同机 loopback 上的真实 TCP/HTTP 产品进程、真实 Raft snapshot 安装、真实数据库重开和新的选主读回，不外推为任意分区下持续可用。

## Fresh namespace 安装原语

`fs/meta.InstallFreshNamespace` 接受一个完整 namespace interchange 镜像，并把经过验证的 bbolt、Pebble 或 native 目标安装到不存在的新路径。调用方必须已经验证 Authority payload 的域身份；本 API 可在 `NamespaceExpectation` 中额外要求精确的字节长度和 SHA-256，二者必须同时给出或不给出。结构合法但内容被替换的镜像不能靠 bbolt meta checksum 发现，因此生产接线应使用这两个字段绑定 `CPFSAUS1` 的域长度/摘要。

安装器只接受已存在且本身不是 symlink 的父目录，要求 metadata 所有权锁阻止并发打开/替换；目标已存在时返回 `os.ErrExist`，不覆盖用户数据。流式输入先受 `MaxBytes` 限制并写入同目录私有临时文件，随后：

- 验证 bbolt meta、freelist、HWM、page span、reachable tree、bucket root、inline bucket 和元素范围；canonical 流的文件长度必须恰好等于 active HWM，额外整页不能被 HWM 之外的 bbolt 检查漏过。该预检用普通有界读取，避免损坏镜像令 bbolt mmap 触发 SIGBUS。之后才运行 bbolt `tx.Check`。
- 读取完整 namespace catalog，在 `EngineStore.Load` 前按 `MaxManifestSlots` 累计每个 namespace 的稀疏 manifest 槽位，拒绝单个巨大 index 触发大分配；读取后验证每个 scope、`namespace` replication marker/data domain 精确序号、format、VolumeID、schema/引用和 history，空 hash 的 sparse slot 必须整个 `chunk.Ref` 为零值，并拒绝 staged raw-cache 引用。
- 在同一父目录构建私有目标 engine，复制全部 bucket，执行 engine Sync、关闭、重开并再次验证完整 catalog/marker/format/VolumeID 和 records 上限。
- 使用 Linux `RENAME_NOREPLACE` 发布文件或目录，最后同步父目录；返回 `Published` 与 `Durable` 分开确认。发布后重开失败或目录同步失败会保留可见目标并返回错误，调用方必须以持久 restore intent 前向核对，不能盲目重试安装。

`Read` 本身不能被强制中断，借用的 reader 必须响应 context；bbolt 内部 `tx.Check` 也是不可打断阶段。当前 API 不注册 Authority participant、不打开最终服务句柄，也不接入生产 `StartWeightedRaft`；Raft tail 重放和无整文件摘要的 outer container 校验仍由后续启动编排负责。

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/meta -run 'TestInstallFreshNamespace|TestBolt' -count=1
CGO_ENABLED=0 GOWORK=off go test ./fs/meta -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/meta -count=1
```

以上目标测试及包级普通测试通过；race 结果在提交前门禁中复核。测试覆盖三引擎成功安装、marker/domain/VolumeID/format/不完整 map、精确长度/摘要、截断和超限、尾随整页、巨大 sparse index、非零空 hash ref、staged raw refs、空流、已有目标保持、读取中/读取前取消和临时文件清理，并直接破坏 bbolt page range 证明预检在 mmap 前拒绝输入。快照写出端只复制 active HWM，避免把 bbolt 文件预分配尾部当成交互格式的一部分；接近 64 MiB 的合法 history page span 仍受支持。

## Fresh placement 安装原语

`fs/cluster/placement.InstallSnapshot` 接受同一 `Store.Snapshot` 产生的 canonical bbolt 流，要求 placement-domain applied 序号和持久 `format/storage-identity` 精确匹配；`SnapshotExpectation` 也可同时要求完整流的 Bytes/SHA-256。安装器拒绝缺失父目录、父目录树任意 symlink、已有目标和隐式 limits，先以 64 KiB 有界读取写同目录 0600 staging，并处理短写、`(n>0, EOF)`、源错误、100 次空读和取消。

`validateBoltSnapshot` 在任何 bbolt mmap 前验证 meta checksum/page size/HWM、两种 active meta page、freelist、page span、全部元素范围、bucket root、循环引用和 inline bucket 严格 key 顺序；随后 `CheckSnapshot` 在同一只读事务执行 `tx.Check`、schema/unknown bucket、对象/卷外键、计数、authority marker 和 identity 校验。文件 Sync 后使用 hard-link NOREPLACE 发布，核对发布 inode，再删除 staging 和 Sync 父目录。结果明确返回 `Published/Durable`；link 后清理或 Sync 失败保留目标，外层 restore intent 必须核对。

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/placement ./fs/cluster/backup -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/placement -count=1
```

目标的普通测试与 race 均通过。回归覆盖安装后 Store 重开/对象读取、精确长度/摘要、截断/尾随/meta/page/freelist/schema/record/卷计数损坏、已有目标字节不变、父目录契约、并发 NOREPLACE、源失败、取消清理、marker/identity mismatch、第二 meta page active 和 inline bucket 重复/乱序 key。

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority ./fs/cluster/writerlease -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority ./fs/cluster/writerlease -count=1
CGO_ENABLED=0 GOWORK=off go test ./... -count=1
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

以上命令在本机全部通过；全仓测试在隔离测试目录之外运行，没有修改用户数据。

## 仍然明确未完成

- 运行中远端 `InstallSnapshot` 现在由精确 Authority sentinel 和 weighted Meta supervisor 触发受控进程内 `Run` 重启；这是关闭 listener、Raft、native Store 和数据库后的完整重开，不是活动 native hot swap。
- 该重启路径本身不调用 WAL compaction，安装也不会删除保留 WAL。
- 本步新增的是显式运营入口，不是自动策略：Meta 默认关闭，必须用 `--allow-raft-wal-compaction` 或 `[meta.raft] allow_wal_compaction=true` 开启；只有 admin 身份可调用 `authority.raft.compact-wal`，请求必须严格为空 `{}`。它只调用既有 `Authority.CompactRaftWAL`，裁剪上界仍仅来自 Authority 当前 active、已验证 snapshot，leader/read-barrier/domain watermark/verified-proof 和 WAL/anchor 检查不变；重复调用幂等。启动、恢复和 `authority.snapshot.create` 都不会触发它。成功不证明新 term 可读，也不保证 bbolt 物理文件缩小。测试覆盖 disabled 零调用、non-admin/错误 method/非空 body、真实 weighted Raft 成功/重复调用、snapshot 创建不改 WAL 前缀以及 CLI 精确 `{}` RPC；真实 SIGKILL/掉电/torn write 窗口仍未验收。
- 已验证的是本机 loopback 三 Meta + 三 Data 的真实产品子进程自动重开、测试拥有的 follower TCP relay 隔离、旧 leader `SIGSTOP` 暂停后的 replacement commit、追赶和新 leader 读回。跨物理机网络、非 relay 的任意网络分区、掉电/torn write、目录 fsync 故障注入和百万级 snapshot 性能仍未验证。
- 没有跨文件原子快照或在线成员变更；客户端仍可能在选主/重开窗口短暂 unavailable，不能把本验证外推为持续可用性或任意故障自动恢复。
