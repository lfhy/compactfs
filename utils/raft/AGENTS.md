# raft：通用固定成员加权共识

2026-11-22 更新：本包已有界 InstallSnapshot/落后 follower 传输原语；生产 Authority 远端启用仍依赖跨路径 placement identity/rebase、活动 Store fresh restore 和 RPC 消息上限接线。WAL compaction 仍关闭。

继承[根约定](../../AGENTS.md)与 [utils 指南](../AGENTS.md)。公开包路径为
`github.com/lfhy/compactfs/utils/raft`，协议说明见[固定成员加权 Raft](../../docs/weighted-raft.md)。

- 本包拥有协议、bbolt WAL、选举/复制任务与取消；允许依赖 bbolt、xxh3 及父包持久化工具，不导入 fs、codec、cmd 或具体网络协议。父包 utils 仍仅依赖标准库。
- Config/Member/Request/Response/Status 与 opaque Apply/Call 是业务边界；Handle 的 from 由调用方认证。XXH3 用于完整性，不是身份认证。业务错误在上层适配，不在核心加入 namespace、placement 或备份 schema。
- 固定配置哈希覆盖排序后的 ClusterID/ID/Weight/Priority。选举和提交都必须取得严格大于总权重一半的持久 voter ACK；仅当前 term 日志推进 commit。Weight=0 是 learner，Priority=0 可投票但不参选；正优先级只影响等待，不能抢占稳定 leader。
- 投票先持久 term/votedFor；Append 校验 prev index/term，不能截断 committed prefix。错误或 Apply 失败关闭准入；不把损坏 WAL 当作空盘。
- Propose 等待 quorum durable commit 与本机 Apply。超时不回滚，已追加时返回非零 index 和 ErrIndeterminate。ProposeInTerm 在 proposal gate 内、追加前原子核对准备时 term。
- ReadBarrier 每次使用新 quorum round，捕获完整 last，等待其 commit/apply。当前 term 无 commit 时先提交 noop；稳态以本轮新 ReadID 空 Append 确认精确 term/prefix，不复用旧 ACK、不增长 WAL。Status 不是准入证明。
- `CreateSnapshot` 只在已 `Apply` 的前缀捕获 opaque FSM payload，与 Apply 串行；文件、本地 bbolt anchor、长度与 XXH3 校验先持久，再从 `S+1` 重放完整保留的 committed tail。`RestoreSnapshot` 在 Start 重放前调用，快照本身不投票、不贡献 ACK、不授权读，也不得回退 fence/epoch。`MaxSnapshotBytes` 有界；损坏、半发布、身份/配置/term 不符或旧 generation fail closed。`PendingSnapshot`/`InspectPendingSnapshot` 可在不 Start、不执行 Restore/Apply 的前提下读取同一已验证 checkpoint；调用方仍须用最终 callback 再 Start，检查不会预留运行态。
- 落后 follower 的 `install_snapshot` 只由当前 term 的正权重可参选 leader 发起；接受方校验已认证 sender、cluster/config/node、term、snapshot index/term、generation、本地 durable commit 和 payload/chunk 长度与 XXH3。传输按 `MaxSnapshotChunkBytes`（默认受 `MaxBatchBytes`/1 MiB/`MaxSnapshotBytes` 约束）分块，写入私有 staging；只有全量 sync、长度/checksum 和 envelope 验证通过后才原子发布 snapshot 与 bbolt anchor/hard commit，再调用 `RestoreSnapshot`，设置 applied=`S` 并从 committed `S+1` tail 重放。最终 chunk 的 `SnapshotInstallTimeout` 默认 30s、上限 10m，RPC callback 必须对齐组装层的消息/context 上限。
- 相同 chunk 可按 offset 和原文 checksum 幂等重试；已完整安装的相同 generation 直接成功且不重复调用 native restore。冲突内容、跨已 staging 字节的重复、缺口、超限、取消和旧 term 均拒绝或丢弃私有 staging，active snapshot/WAL 不变。安装响应携带 generation 和最终 `MatchIndex=S` 只用于该传输确认，绝不设置 leader `match`/`peerVoting`、推进 commit、授予投票或充当 AppendEntries ACK；只有后续真实 append ACK 可恢复提交权重。active snapshot 已匹配而本地 commit 更高时，shortcut 仍保留 commit/applied/term/generation 并返回 `MatchIndex=S`，leader 只恢复到 `S+1`。
- 发布收尾不调用 `os.ReadFile`：全量 staging sync/close 后按声明的 `TotalBytes` 精确打开、stat、读取并拒绝 trailing data，再以同一 bytes 构造 envelope。`RestoreSnapshot` 的现有 API 仍要求一次完整 `[]byte`，因此单次安装至少物化一份 payload；硬上限是 `MaxSnapshotBytes<=1 GiB`，峰值还受 `MaxSnapshotChunkBytes`、header 和 JSON/base64 组装层影响，不随磁盘文件多余尾部无界增长。chunk 用显式 `WriteAt(offset=已 staging size)`，short write 会续写，零写或错误整次丢弃 staging；因此后续 offset>0 不会写到隐含文件位置，leader 会从 offset 0 重启并收敛。
- 发布顺序为完整 envelope temp、同目录 rename active snapshot、目录 sync、同一 bbolt 事务写 anchor/hard commit。文件已 rename/目录已 sync但 bbolt 尚未提交时，Open 会重验 envelope 并从文件补写 anchor/hard，durable commit 不回退；bbolt 已提交而 native restore 失败时节点 fail closed，Close/Open 后仍从该 snapshot 恢复，不能退回旧 WAL。Open 只清理未激活的 payload staging 与 `snapshot-install-envelope-*` temp，已 rename 的 active envelope 由上述校验接管；重试从头开始而不是信任半成品。
- WAL compaction 仍关闭：安装只替换/截断与新 snapshot 冲突的未提交尾部，不删除仍在保留区间的 committed prefix，也不允许以安装回退已有 durable commit。startup 可接受旧 snapshot 留下的已覆盖 WAL prefix 加新 snapshot base；新 `S+1..last` tail 必须完整。日志裁剪、生产日志压缩和在线成员变更仍不在本包。无 snapshot 的小落后先按 `MaxBatchEntries`/`MaxBatchBytes` 有界 Append；next 落到 snapshot base 或更早时改走 InstallSnapshot，单条合法大 entry仍可独占一批。
- Initialize 仅离线首次预建投票身份，拒绝覆盖；runtime 不可用 Bootstrap=true 掩盖丢盘。空盘恢复排除自身，取得存活 weighted quorum 对同 term/leader 的证明、当前 term commit、完整 native Apply 后，同事务持久 leader vote 与 VotingReady。
- InitializeFromCommands 只接收可信离线 opaque command 流，复制 bytes 后有界持久，再 commit 和 NOREPLACE 发布；流错误、取消和过大 command 不发布，yield 错误保持 sticky。不得调用业务 Apply/Call。原 voters 必须停止隔离；业务镜像校验由调用方负责。
- Start 先串行重放所有 committed commands，再启动选举；noop 不调用 Apply。调用方拥有 native DB，Apply 必须通过同事务 marker 幂等。Call/Apply 响应取消；Apply 不得递归 Propose、ReadBarrier 或 Close。Close 等待任务退出后关闭 WAL。
- 移动或重命名不能改变 wire JSON、配置哈希、WAL bucket/key/checksum、文件名或持久确认边界。

验证：`CGO_ENABLED=0 GOWORK=off go test ./utils/raft ./fs/cluster/authority ./cmd/...`，以及
`CGO_ENABLED=1 GOWORK=off go test -race ./utils/raft ./fs/cluster/authority`。
真实 HTTP 测试覆盖加权分区、当前任期绑定、新轮读屏障、完整重放、空盘恢复、冲突尾部、坏日志、取消与并发关闭；离线导入覆盖流错误/取消/超限不发布和重放。本地 snapshot 测试覆盖 applied 边界捕获、Apply 阻塞、tail 恰好一次重放、restore 失败、payload/长度/过期 generation 拒绝及 anchor 缺失 fail closed。InstallSnapshot 的三节点 TCP/HTTP 测试还覆盖空盘与保留旧前缀的落后 follower、已安装 snapshot 被更新 generation 替换后重启、损坏/超限/取消/丢失 chunk ACK 重试、重复完整安装不重调 native restore、失败不发布半成品、snapshot response 不成为投票或 Append ACK，以及安装后真实 append 提交并应用新命令。崩溃复核另覆盖低于本地 commit、同 index 错 term、旧 generation、active snapshot shortcut 在更高本地 commit 下不回退、rename 后 bbolt 前崩溃、bbolt 后 restore 失败 Close/Open、Open 清理未激活 staging/envelope temp、staging 丢弃后真实 leader 从 offset 0 重启收敛，以及 `WriteAt` 短写/零写/错误和精确读取拒绝 trailing data。
