# 固定成员加权 Raft 核心

公开包 [`utils/raft`](../utils/raft/) 的 `Node` 负责确定顺序的持久日志、加权选举和提交。核心只接收 opaque command、`Apply` 和 `Call` 回调，不导入 fs、codec 或 cmd。[authority](../fs/cluster/authority/) 将 namespace/placement 的应用 WAL 与 native marker 接入核心；Auth 使用另一独立 group。认证和网络传输由组装方提供，发现节点不等于修改投票成员。

导入 `github.com/lfhy/compactfs/utils/raft`，使用 `Config`、`Member`、`Node`、`Request`、`Response` 和 `Status`。`Open(cfg)` 只验证和打开日志，随后显式 `Start(ctx)`；`Handle(ctx, from, req)` 的 from 必须由调用方认证。

## 权重、优先级与法定人数

每个固定成员包含 `ID`、`Weight` 和 `Priority`。配置按 ID 排序计算哈希，哈希覆盖 ClusterID 及全部成员字段；双方配置不同的 RPC 在修改 term 或投票前被拒绝。成员为空时规范化为本机、权重 1、优先级 100。

设总权重为 W，选举与提交都必须取得严格大于 W/2 的权重。比如权重 `5,1,1` 时，权重 5 的节点可以独立构成 quorum，另外两台不能。容错能力因此取决于失去的权重，不能用机器数量解释：只在一台上确认的写入也只有一份该日志的持久副本。

`Weight=0` 是 learner，不投票、不贡献提交权重。`Priority=0` 的正权重成员仍可投票，但不发起选举。正优先级影响随机选举等待时间，不改变每一票的份额，也不会抢占仍在发送有效心跳的稳定 leader。当前实现是固定配置，不能通过修改配置文件并重启来在线改变成员、权重或优先级；配置不匹配会明确拒绝。

加权 quorum 保持交集：如果两个集合都严格大于总权重一半，它们至少共享一个正权重成员。协议同时要求持久化每 term 最多一票、候选日志足够新，以及仅用当前 term 的日志推进 commit；单独有交集不能替代这些约束。

## 持久化与读写边界

核心拥有 `weighted-raft.db`，在 bbolt 中保存 term、votedFor、commit、投票恢复状态以及完整日志。每条日志带 XXH3 校验，启动扫描检查连续索引、term 顺序、固定身份与配置哈希；损坏返回错误，不把坏日志当成空盘。网络身份认证由 Call/Handle 的组装层负责，XXH3 不是认证签名。

PreVote 不推进接收方 term；真正投票必须先持久 term/votedFor 再回应。AppendEntries 校验 PrevLogIndex/Term，只能替换未提交尾部，不能覆盖 committed prefix。leader 仅以当前 term 日志的加权多数持久 ACK 推进 commit。恢复态节点的 ACK 不贡献提交权重。

`Propose` 持有单提案 gate，等待 quorum commit 与本机 native Apply 后返回。返回超时不会回滚；已追加时返回非零日志 index 和 indeterminate，之后仍可能提交。调用方必须保留幂等请求和结果对账边界。

`ProposeInTermProof` 的稳定普通 command（VotingReady、last==Commit==applied）可以先保有一条
不进入WAL/公开Last/Commit/match/cache的pending，沿原Append取得精确远端durable ACK；远端权重加
待持久self足够时，本机entry+hardCommit在一笔默认同步bbolt事务成功后才发布并通知Apply。
旧API、noop、恢复尾部保留原路径。取消先同步保留原term未提交尾部再释放gate，换term或退位则
清除未持久pending，失败仍为indeterminate。它不是多命令group commit，确认仍等待原Apply，
格式与Authority/native/RF3边界不变。见[实现与证据](weighted-pending-atomic-commit-20261126.md)。

`ReadBarrier` 使用同一 gate，捕获本机完整日志尾部。当前 term 尚无已提交日志时，先以本次新 noop 建立安全前缀；稳态读取使用本轮新 ReadID 的空 AppendEntries，要求相同 term、精确确认捕获尾部的投票成员权重严格超过一半，再等待这一尾部完整 commit 和 native Apply。旧的心跳、先前轮次的 ACK、缓存 leader 角色或旧 commitIndex 都不能满足本轮屏障。它覆盖先前超时的写入，正常读取不增长 WAL。noop 不调用业务 Apply；Raft index 因此不同于业务 seq。

核心只对 committed command 串行调用 Apply。Apply 必须把数据修改和 native marker 放进同一持久事务；失败会关闭服务准入。每次 Start 先恢复可选的本机 applied snapshot，再从 `S+1` 重放保留的已提交 WAL，允许 native 空库重新构建，回调必须按 marker 幂等处理。核心不拥有 native 数据库，也不允许 Apply 递归调用 Propose、ReadBarrier 或 Close。

`CreateSnapshot(ctx, capture)` 在 `applyMu` 与当前状态锁内取得精确 applied prefix，`capture` 返回 opaque payload；快照 header 记录 generation、lastIncludedIndex/term、commit、applied、cluster/node/config hash、长度和 XXH3。payload 与 header 先写同目录临时文件、校验、fsync，再原子 rename 并 Sync 目录，随后在 bbolt 写本地 anchor。恢复要求 hard commit 不早于快照、term 与保留日志锚点一致；restore 成功后才重放 tail。创建 snapshot 本身不裁剪 WAL；删除前缀只能调用下述显式 `CompactWAL`。快照不让自身参与选举、ACK 或读屏障。`MaxSnapshotBytes` 默认 64 MiB，旧 generation、缺文件、缺 restore callback、半发布或校验失败均拒绝启动。

## 有界 InstallSnapshot

leader 只为 `next <= snapshot.LastIncludedIndex` 的 follower 发送本机已发布的 applied snapshot 文件，不重新捕获 native 状态。`MaxSnapshotChunkBytes` 默认取 `MaxBatchBytes`、1 MiB 与 `MaxSnapshotBytes` 的最小值；每块携带 generation、last included index/term、commit/applied、总字节、offset、整 payload 与 chunk XXH3。组装层仍须按自己的 `MaxMessageBytes` 配置把 chunk 设得更小，因为 JSON 的 `[]byte` 还会 base64 膨胀。最终 chunk 使用 `SnapshotInstallTimeout`，默认 30s、上限 10m；普通 chunk 继续受 `RPCTimeout` 约束。发送端对每块最多重试三次，整个安装可因 leader/term/关闭取消。

follower 在写盘前验证已认证 sender 是当前 term 的正权重可参选成员，并核对 request cluster/config/node、term、snapshot index/term、generation、payload/chunk 长度与 checksum。它要求 snapshot index 不早于本地 durable commit；index 相同时 term 必须匹配 retained prefix。低于 active generation、同 generation 但内容不同、回退 applied base 或超过 `MaxSnapshotBytes`/chunk 上限均 fail closed。

chunk 只写入同目录私有 staging；缺少 offset 起点、产生缺口、跨已 staging 字节的冲突重复或 checksum 不同会丢弃整次 staging，active snapshot 和 WAL 不变。offset 相同且已 staging 字节相同的早期 chunk 是幂等重试，不缩短已有进度。新 chunk 使用显式 `WriteAt(offset=staged size)`；短写续写，零写或错误整次丢弃，因此隐含文件位置不会使下一次重试越过 staging 长度。全量到达后先 fsync/关闭 staging，按声明的总长度精确读取并拒绝 trailing data，验证总长度与整 payload XXH3，再构造并 fsync 同一 `CPFSRSN1` envelope；此时才在 `applyMu` 与状态锁下重新核对 leader/term/commit，原子发布 snapshot、目录 sync 并提交 bbolt anchor/hard commit，随后调用 `RestoreSnapshot`，设置 applied=`S` 并唤醒 committed `S+1..last` tail 的 Apply。发布前失败可删除 staging；发布完成而 native restore 失败会 fail closed，下次 Open 必须重新通过 snapshot 校验和 restore，不能回到旧 WAL 冒充成功。

收尾路径不使用 `os.ReadFile`，但 `RestoreSnapshot` 仍要求一次完整 payload，所以安装峰值至少包含一份应用 payload，硬上限为 `MaxSnapshotBytes` 1 GiB，另加最多一个 chunk、header 与组装层 JSON/base64 缓冲；这个上限与磁盘 staging 的额外尾随字节无关，API 改流式前不能宣称常量内存。完整 envelope 已 rename、目录已 sync 但 bbolt anchor/hard 尚未提交时，Open 会重新校验 active envelope 并补写 durable state，commit 不回退；bbolt 已提交而 native restore 仍失败时，Close/Open 也必须从该 checkpoint 恢复。Open 会清理尚未激活的 staging 和 envelope temp，leader 则从 offset 0 重启传输。

最终响应只用于确认该 follower 已持久安装到 `S`。核心只把 leader 的 `next` 推进到 `S+1`，绝不更新 `match`、`peerVoting` 或 `advanceCommitLocked`；它不含投票语义，也不能替代后续 AppendEntries ACK。相同 generation 已完整安装时返回成功而不再次调用 native restore；即使本地 commit 已高于该 snapshot，也只保留更高 commit/applied/term/generation，并继续用真实 Append 修复进度。startup 允许旧 snapshot 留下的已覆盖 WAL prefix 与新 snapshot base 共存；只要求新 base 之上的 tail 连续。InstallSnapshot 不会删除受保护的 committed prefix，也不能让 durable commit 回退；需要回收更早前缀时必须显式调用 `CompactWAL`。

## 手动 WAL 前缀回收

`CompactWAL(ctx)` 不接收调用方 through。生产路径只能经 `Authority.CompactRaftWAL` 的显式 admin 门禁到达 `cpfs server raft compact-wal`；服务端 `--allow-raft-wal-compaction`/`[meta.raft] allow_wal_compaction=true` 默认关闭，关闭时在授权前对所有调用者返回 `not_found`。启动、恢复、snapshot 创建和后台维护都不会自动调用它。唯一上界是当前 active applied snapshot 的 `LastIncludedIndex` `S`；调用前还要求 `S` 不超过 durable commit 和 applied。文件 header、精确长度、payload XXH3、bbolt anchor 与内存 snapshot 必须逐项一致，WAL 全部条目逐条校验且 `S+1..last` 连续，报告中的 live tail 也必须等于扫描 tail。删除范围严格为 `index <= S`，绝不删除 committed-unapplied 或未提交 tail，不能把 applied 当任意回收上界。

成功 restore 只在进程内产生与同 generation/index/term/header checksum 绑定的 proof；Start 还须完成保留 committed tail 全量重放才将 proof 标记为 verified。`RestoreSnapshot` 非 nil、新 `CreateSnapshot` 或重启载入 snapshot 文件本身都不够授权回收；proof 不跨进程。InstallSnapshot 在 native restore 成功且已应用到其 installed commit 后建立同等 proof，因此安装后可显式回收。

回收 frontier 与当前 snapshot anchor 写在独立的 `weighted-raft-compaction-v1/marker`，不给 v1 hard state 或 snapshot header 加字段。删前缀与写 marker 在同一 bbolt 事务内，失败整体回滚；重复调用幂等。Open 严格校验 marker 版本、身份、checksum、当前 snapshot generation/index/term/anchor checksum、durable commit 和保留 WAL，坏 marker、缺 snapshot/anchor、stale generation、前缀残留或 tail gap 均 fail closed。旧库没有 marker 仍可打开，但任何缺失前缀必须由 active snapshot 覆盖。该操作只把页面放入 bbolt freelist，不搬移/在线复制整个 DB，也不保证物理文件缩小。

`Authority.CreateLocalSnapshot` 以 `gate -> Raft snapshot/applyMu -> participant` 顺序生成 `CPFSAUS1` payload，要求每个已注册 domain 提供 capture/restore，并保存 Raft 元数据、Authority static status/head/watermarks 与逐域长度/XXH3。`RestoreLocalSnapshot` 会先按当前保留 journal 恢复本机前缀；若本地 inspect 失败，只有在同一 payload 通过独立 `InspectSnapshotForConfig` 完整 v2 校验且本地 journal 可安全替换时，才设置 `ErrSnapshotRestartRequired`，损坏、身份不符和分叉仍是普通 fail closed。`StartWeightedRaft` 未显式给定 callback 时自动使用该恢复函数。`PendingWeightedSnapshot` 与 `InspectLocalSnapshot` 可在 native 打开前取得并校验同一 cut；`MetaServer.Run` 已先把 namespace/placement 安装到 fresh 目标、再打开最终句柄和注册 participants。跨 NodeID 只在 Raft durable anchor/hard state 与 `InspectSnapshotForConfig` 完整验证后通过 `InstallSnapshotBase` 重写 destination Authority；placement source/local identity 与 candidate 摘要分别复核。运行中远端 InstallSnapshot 会在 Raft durable publish 后命中该精确标记；weighted Meta supervisor 关闭全部资源并受控重开 `MetaServer.Run`，最多接受三次无进展重启，更高 generation/index/term 记为进展。每次重开都重新执行 listener、pending inspect、Authority/native install、registration、Raft restore 和 tail replay，不是活动 Store hot swap。所有 owner 的 close 必须成功才会返回 restart sentinel；任一 native runtime、Authority、transport 或 HTTP listener 关闭失败都保持普通 fatal error，supervisor 不会冒险重开。

marker 还要求 compacted term 不大于 anchor term，同 index 时 term 精确相等；存在但为零长度的 marker 值、坏 marker、缺 snapshot/anchor、stale generation、前缀残留或保留 tail gap 都在 Open 拒绝。`CompactWAL` 遇到持久完整性错误会使节点 fail closed；调用取消、瞬时 I/O 错误和可回滚事务错误不 poison 节点。

`utils/raft`另有 Linux 真实子进程 `SIGKILL` 回归：在 bbolt 删除前缀+写 marker 事务 callback 内强杀时，前缀删除和 marker 必须一起回滚；在事务已提交、内存 marker 尚未发布时强杀，重开后 durable marker 与已删 WAL 前缀都在，snapshot+tail 数据完整，重试幂等且第二次重开 commit/applied 不回退。测试通过 `os.Args[0]` 启动子进程，不经 Mock；`compactWALWithHook` 只向包内测试暴露该边界，生产传 nil。页缓存仍在，不覆盖掉电、torn write、目录 fsync 失败或物理文件缩小。

## 首次初始化与空盘恢复

`raft.Initialize(cfg)` 离线预建初始 voting identity，输出 `cfg.Directory/weighted-raft.db`，拒绝覆盖已有文件，不启动选举。Apply 和 Call 可以留空。`Bootstrap=true` 仅供这个首次预建过程和明确的隔离测试使用，运行进程不能用它把丢盘节点重新变成初始 voter。

`raft.InitializeFromCommands(ctx, cfg, visit)` 将可信离线命令流生成新组的 term 1 日志。visit 按顺序调用 yield；核心复制每条命令，按 MaxEntryBytes、MaxBatchEntries、MaxBatchBytes 有界写入，再持久 commit 并 NOREPLACE 发布。流错误、取消或过大命令不发布投票文件，忽略 yield 错误也不会发布截断前缀；初始化不调用 Apply/Call，Start 才重放。`authority.InitializeWeightedRaftFromAuthority` 负责验证稳定完整的应用镜像与 commit/abort hash 链，再调用这一接口。原 voters 必须已经停止隔离；这不是在线成员变更或 Raft snapshot 安装。

组装方安装每节点的一次性 bootstrap DB 后，必须在 Start 或任何网络准入前持久消费源文件，防止以后丢盘时再次复制同一份初始 term/vote。核心本身不管理配置目录中的 bootstrap 材料。

运行时发现 WAL 缺失会创建 `VotingReady=false` 的恢复态：可以接收日志和执行 native Apply，但不能投票、参选或贡献提交权重。恢复需要同时满足：

1. 排除自己后，存活的持久 voter 权重仍严格超过总权重一半，并在本轮 probe 中确认相同 term 与 leader。
2. 该 leader 已经提交当前 term 的日志。
3. 本机已从该 leader 追到这一 committed prefix，并完成 native Apply。
4. 在同一个持久事务中，将 votedFor 绑定为该 term 的已认证 leader，再打开 VotingReady。否则延迟到达的同 term RequestVote 可能利用丢失的原投票获得第二票。

恢复不能借自己的丢失权重证明自己安全。权重 `5,1,1` 的权重 5 节点丢盘后，另外两台不足 quorum，自动恢复必须停下；不能把它们的同意伪装成多数。该情况需要明确的灾备恢复流程。正常 `1,1,1` 剩余两台形成多数时，可以安全重建第三台。

## 生命周期与实现范围

Open 只打开和验证磁盘；Start 先重放 committed WAL，再开始选举和复制。Call/Apply 必须响应 context 取消。Close 取消内部任务，等待 RPC、选举和 Apply 退出后关闭 bbolt；并发 Close 等待同一次关闭结果。

固定成员日志没有自动前缀裁剪，也没有在线 weighted membership change；只有调用方显式调用 `CompactWAL` 才可能回收已验证 snapshot 覆盖的 `<=S` 前缀。产品中该调用只经默认关闭的 Authority admin 门禁和 `server raft compact-wal` 暴露。落后节点在 snapshot base 之后仍有完整 tail 时按 `MaxBatchEntries` 与 `MaxBatchBytes` 有界 Append；开始时 next 位于 snapshot base 或更早则走上述有界 InstallSnapshot，再恢复 Append 追赶。接收端若本地 Authority journal 不覆盖该 base，只能由 Meta 层关闭资源并受控重开，不能在本进程把旧 native handle 直接换掉。`MaxBatchBytes` 默认 8 MiB，单条大日志可以独占一批，但仍受 `MaxEntryBytes` 限制；snapshot chunk 与普通 RPC 的组装层消息上限必须分别配置。WAL 自动压缩策略仍是独立工作；显式运营入口已存在但默认关闭，本安装/重启路径不会自行删除保留 prefix。

namespace、placement 的 native marker 和一致快照仍由 Authority 组装层协调。不能把两个独立时点的 native 文件称为同一个 checkpoint；本核心也没有承诺对多个独立数据库提供跨库原子事务。FUSE、Afero 与 blk 的远程入口复用上层 core 和同一元数据门禁，不另设导出协议的共识路径。

## 验证

```bash
CGO_ENABLED=0 GOWORK=off go test ./utils/raft ./fs/cluster/authority
CGO_ENABLED=1 GOWORK=off go test -race ./utils/raft ./fs/cluster/authority -count=3
CGO_ENABLED=0 GOWORK=off go vet ./utils/raft ./fs/cluster/authority
```

测试以真实 HTTP 三节点覆盖加权分区、旧 leader 的读写屏障、冲突日志尾替换、有界批次与单条大日志、重启完整重放、空盘 voter 安全恢复、丢失权重多数时拒绝恢复、同 term 投票持久化、committed prefix 不可覆盖、Apply 失败关门以及取消和并发关闭。本地 snapshot 测试另外覆盖 applied 捕获与 Apply 串行、restore 后 tail 一次重放、payload/长度/generation/anchor 失败关闭。InstallSnapshot 测试覆盖空盘和保留旧前缀的落后 follower、已安装 snapshot 的新 generation 替换及重启、损坏/超限/取消/丢失 chunk ACK 重试、重复早期 chunk 与跨 staging 冲突、完整重复安装不重调 native restore、失败不发布半成品、response 不成为投票或 Append ACK，以及安装后经真实 append 提交和应用新命令。Authority 新增真实 bbolt + weighted Raft 运行中安装分类测试和坏 payload/身份/journal 分叉/participant 负控；weighted Meta 测试覆盖 sentinel-only、三次无进展、更高 cut 进展、取消、cleanup 全 owner 尝试与 close 失败禁止重开。真实产品三 Meta + 三 Data 子进程测试进一步覆盖落后 follower 自动重开、base/native 安装、tail 追赶和恢复 follower 当选后的读回。`TestRaftCompactWAL*` 使用真实 bbolt 覆盖 verified restore 门槛、committed-unapplied/未提交 tail 保留、幂等、旧库无 marker、坏 marker/anchor/generation、缺 snapshot、gap、事务回滚、payload 篡改、restart 恢复、InstallSnapshot 后回收和 marker anchor 推进。Authority admin handler 另有真实 weighted Raft + bbolt 成功/重复调用及 disabled 零调用测试；CLI 测试覆盖 config 默认关闭、启用、严格 `{}`、admin 预检和真实 HMAC RPC。自动日志压缩和在线成员变更仍未完成；显式操作不会缩小物理文件。跨物理机/分区/真实掉电未验证。详见[本机与安装 snapshot 验证](raft-snapshot-validation.md)和[运行维护](distributed-operations.md#显式-raft-wal-前缀回收)。

控制面读屏障的测量条件与前后对照见 [weighted-raft-validation-20261109.md](weighted-raft-validation-20261109.md)。
