# clustermeta：统一 authority 日志与 fencing

继承 [fs 指南](../AGENTS.md)和[根约定](../../AGENTS.md)。

- namespace 和 placement 使用同一个 Authority 的严格有序提交 gate 与 WAL；不能各自复制后冒充一致前缀。
- PREPARE 仅持久化，不对客户端暴露。持久 COMMIT 决定不能因超时、取消或 ACK 丢失而回滚；不确定期间关闭客户端读写，恢复对齐后才能重新激活。
- PREPARE/COMMIT 的响应必须证明相同 head hash 和已持久/应用水位；RPC 成功本身不构成证明。复制调用有内部 timeout。全局序号跨 domain 和 abort 递增，各域 marker 允许跳号，全局连续性由 Authority 验证。
- ApplyFunc 必须把 seq marker 和确定 payload 的修改在目标数据库同一事务中持久化；不得重跑依赖当前状态的原始业务 callback。调用者拥有目标数据库，Authority 拥有自身 bbolt 日志与复制状态。
- 底层 paired 协议的 follower 只提供复制 RPC；其 Promote/FailoverController 必须实际 fencing、持久审核、提高 epoch/incarnation 并确认 Data 门禁，不得因网络失败直接授权领导。当前默认部署使用下述固定成员加权 Raft，不启动这套 paired 提升流程。
- ViewBarrier/Quiesce 覆盖三个镜像的一致捕获；Export 在持有屏障时使用，不重复加 gate。离线恢复拒覆盖，使用新 incarnation 和更高 epoch，默认不可服务。

- 独立 Auth 使用自己的 auth 域和固定物理成员身份；Auth 选举 term 与 Meta/Data 的 STS 代数不同，不能因 Auth 独立切换擅自更改业务票据代数。普通 Lookup/Issue/管理请求受新 quorum gate 约束；只有已认证复制身份可在 follower 准入 authority RPC。

- 单namespace离线恢复必须保留当前完整WAL与所有domain marker。RestoreRecord的AppendRecords显式预留新代数、未发布的副本；AppendRestoreRecords只追加确定mutation，持久化全batch摘要以同计划续作。batch封存前禁止Recover/镜像验证，成功后仍须fresh standby完整重放和门禁激活；普通inactive leader不能借此绕过同步提交。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/clustermeta ./fs/meta`；取消、分区、崩溃、重复及坏序号追加相关 race。

- ReplicaRestoreExactGeneration仅把完整、稳定、inactive的leader检查点克隆为同generation、身份互换的fresh follower；保留全部WAL/hash/domain水位，清Ready/Active，不推进代数或授权领导。调用方必须fence旧身份并配对相同检查点的native DB；缺少Auth灾备seed时不能靠旧JSON+新WAL重建。整套材料的原子发布由组装方负责。

## 固定成员加权 Raft

- Weighted Authority在native域注册后Start；新quorum屏障与激活hook完成才开放客户端。storeEntry/saveState均剥离动态Role/Term/Active/Activation再持久化。正常Commit/Apply水位差不能关闭runtime；不确定结果清activeTerm，重激活递增Activation使旧core/会话退休。View在Apply锁内重取Status，先前超时提案完成commit/apply后才运行下次Prepare。
- Prepare 的结果必须通过 ProposeInTerm 绑定准备时的 term，在 proposal gate 后、追加前原子核对，不能提交跨任期陈旧结果。Raft 启动后不允许再注册 domain/watermark。仅 authority/WAL 丢失而 native 保留时，恢复态可先追完整存活前缀；任何激活仍须在新 quorum 屏障后严格核对 native 水位，不能吞掉不一致。

- `weighted_raft_*.go` 提供独立协议核心，真实投票份额为 `Weight`，所有选举与提交必须严格大于总权重一半；只按当前 term 日志推进 commit。`Weight=0` 为 learner，`Priority=0` 保留投票权但永不参选；正优先级只影响选举延时，稳定 leader 不受偏好节点反复抢占。
- 固定成员配置哈希覆盖排序后的 ID/Weight/Priority 与 ClusterID。投票前持久 term/votedFor，AppendEntries 持久完整校验日志和 commit；不得截断 committed prefix。成员发现不改变配置，不以节点数多数替代权重多数。
- `InitializeWeightedRaft` 仅离线首次预建身份，拒绝覆盖。运行时不可重新用 `Bootstrap=true` 掩盖丢盘；组装层安装一次性 bootstrap DB 后，必须在网络准入前持久消费原始 bootstrap 材料。无 WAL 的节点先恢复为非投票态，需排除自己的存活加权 quorum 认证同 term/leader、leader 当前 term 已提交，并完成该 prefix 的 native Apply，才同一事务持久 leader vote 与 VotingReady。剩余权重不足 quorum 时不得自动重建或自行重新 bootstrap。
- Apply 串行且只处理 committed command；noop 不调用业务 Apply，Raft index 与业务 seq 不同。每次 Start 重放全部 committed WAL，目标 DB 必须用同事务 native marker 幂等。Apply 错误关门；超时不回滚 proposal，返回非零 index 与 indeterminate。ReadBarrier 在 proposal gate 内捕获 last，当前 term 未有 commit 时 fallback 本次新 noop；稳态用本轮新 ReadID 的空 Append 确认严格 weighted quorum、精确同 term/prefix，并等待捕获 last commit+apply。不得复用旧 ACK，正常读不增长 WAL；Status/IsLeader 不构成线性读凭证。
- WAL 当前完整保留，不支持裁剪或 snapshot 安装。追赶按 entry 数与总字节双重有界。核心拥有 bbolt、内部 goroutine 与取消 context；调用者拥有 native DB 和 transport。Apply 与 Call 必须响应 context 取消，Apply 不得递归 Propose/ReadBarrier/Close；Close 取消并等待所有核心任务后关闭 WAL。
- 验证包含真实 HTTP 三节点、加权分区、旧 leader 读屏障拒绝、冲突尾替换、持久 vote、committed prefix 防覆盖、空盘恢复与权重多数丢盘拒绝、native Apply 失败与取消。运行 `CGO_ENABLED=0 GOWORK=off go test ./fs/clustermeta` 和相关 race。
- weighted_genesis.go 的 InitializeWeightedRaftFromAuthority 仅离线创建新组：验证稳定完整的 authority 镜像，将commit/abort的全部应用seq/hash顺序转入term1初始WAL，分batch有界落盘，最后持久commit并NOREPLACE发布。commit的Decision在Raft命令中为空，abort保留Decision且不applynative。原voters必须已停止并隔离；这不是在线改权重。新组运行时按已认证committed日志重放较早epoch历史，同epoch仍要求incarnation相符，未来epoch拒绝；native marker保证完整重放幂等。
