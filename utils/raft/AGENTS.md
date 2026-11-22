# raft：通用固定成员加权共识

继承[根约定](../../AGENTS.md)与 [utils 指南](../AGENTS.md)。公开包路径为
`github.com/lfhy/compactfs/utils/raft`，协议说明见[固定成员加权 Raft](../../docs/weighted-raft.md)。

- 本包拥有协议、bbolt WAL、选举/复制任务与取消；允许依赖 bbolt、xxh3 及父包持久化工具，不导入 fs、codec、cmd 或具体网络协议。父包 utils 仍仅依赖标准库。
- Config/Member/Request/Response/Status 与 opaque Apply/Call 是业务边界；Handle 的 from 由调用方认证。XXH3 用于完整性，不是身份认证。业务错误在上层适配，不在核心加入 namespace、placement 或备份 schema。
- 固定配置哈希覆盖排序后的 ClusterID/ID/Weight/Priority。选举和提交都必须取得严格大于总权重一半的持久 voter ACK；仅当前 term 日志推进 commit。Weight=0 是 learner，Priority=0 可投票但不参选；正优先级只影响等待，不能抢占稳定 leader。
- 投票先持久 term/votedFor；Append 校验 prev index/term，不能截断 committed prefix。错误或 Apply 失败关闭准入；不把损坏 WAL 当作空盘。
- Propose 等待 quorum durable commit 与本机 Apply。超时不回滚，已追加时返回非零 index 和 ErrIndeterminate。ProposeInTerm 在 proposal gate 内、追加前原子核对准备时 term。
- ReadBarrier 每次使用新 quorum round，捕获完整 last，等待其 commit/apply。当前 term 无 commit 时先提交 noop；稳态以本轮新 ReadID 空 Append 确认精确 term/prefix，不复用旧 ACK、不增长 WAL。Status 不是准入证明。
- `CreateSnapshot` 只在已 `Apply` 的前缀捕获 opaque FSM payload，与 Apply 串行；文件、本地 bbolt anchor、长度与 XXH3 校验先持久，再从 `S+1` 重放完整保留的 committed tail。`RestoreSnapshot` 在 Start 重放前调用，快照本身不投票、不贡献 ACK、不授权读，也不得回退 fence/epoch。`MaxSnapshotBytes` 有界；损坏、半发布、身份/配置/term 不符或旧 generation fail closed。`PendingSnapshot`/`InspectPendingSnapshot` 可在不 Start、不执行 Restore/Apply 的前提下读取同一已验证 checkpoint；调用方仍须用最终 callback 再 Start，检查不会预留运行态。
- WAL 仍完整保留，不实现远端 InstallSnapshot、日志裁剪或在线成员变更。本地 snapshot 是恢复锚点，不是压缩许可；落后节点仍靠完整 WAL 追赶。追赶按条数/字节双重有界，超 batch 的合法大 entry 独占一批。
- Initialize 仅离线首次预建投票身份，拒绝覆盖；runtime 不可用 Bootstrap=true 掩盖丢盘。空盘恢复排除自身，取得存活 weighted quorum 对同 term/leader 的证明、当前 term commit、完整 native Apply 后，同事务持久 leader vote 与 VotingReady。
- InitializeFromCommands 只接收可信离线 opaque command 流，复制 bytes 后有界持久，再 commit 和 NOREPLACE 发布；流错误、取消和过大 command 不发布，yield 错误保持 sticky。不得调用业务 Apply/Call。原 voters 必须停止隔离；业务镜像校验由调用方负责。
- Start 先串行重放所有 committed commands，再启动选举；noop 不调用 Apply。调用方拥有 native DB，Apply 必须通过同事务 marker 幂等。Call/Apply 响应取消；Apply 不得递归 Propose、ReadBarrier 或 Close。Close 等待任务退出后关闭 WAL。
- 移动或重命名不能改变 wire JSON、配置哈希、WAL bucket/key/checksum、文件名或持久确认边界。

验证：`CGO_ENABLED=0 GOWORK=off go test ./utils/raft ./fs/cluster/authority ./cmd/...`，以及
`CGO_ENABLED=1 GOWORK=off go test -race ./utils/raft ./fs/cluster/authority`。
真实 HTTP 测试覆盖加权分区、当前任期绑定、新轮读屏障、完整重放、空盘恢复、冲突尾部、坏日志、取消与并发关闭；离线导入覆盖流错误/取消/超限不发布和重放。本地 snapshot 测试覆盖 applied 边界捕获、Apply 阻塞、tail 恰好一次重放、restore 失败、payload/长度/过期 generation 拒绝及 anchor 缺失 fail closed。
