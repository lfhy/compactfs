2026-12-04 新增只读 `ValidateCheckpointAgainstStoppedSource`：认证 capture 的 Auth watermark/代数与停止源、checkpoint 的 sequence+ReplicationDigest 必须一致；调用者仍须提供真实 fence/Stop/Wait，不授予 serving。见[记录](../../../docs/auth-checkpoint-stopped-source-preflight-20261204.md)。

2026-12-04 MaterializeAuthorityCheckpoint保持原Gob记录与四表schema/revocation/原journal payload marker；精确核Auth header signing generation/MetaNodeID/NodeKeys，不能比较Authority共识代数。无NewServer/seed/退休或升代；no-replace出版后错误保留final并返回零info。 见[实现与实测](../../../docs/auth-authority-source-checkpoint-20261204.md)。

2026-12-04 Quiesce/QuiesceForAuthorityMigration保留mutationMu→原Gate→applyMu全callback与proof v1。迁移callback遇Authority本地争用须返回并释放native，再独立重试。真实singleton HashiCorp/native Verify观察器继续原完整校验，不冒充AuthServer.Run或远端FSM/换主资格。 见[修复与实测](../../../docs/authority-migration-quiesce-lock-order-20261204.md)。

2026-12-04 ReadInitializationCaptureState现也由member-local observer使用：原不可变native快照内精确admin/revision/generation与auth domain水位校验，无Gate/锁/DB/网络；该分支不借用fresh leader barrier，不能据此宣称quorum/freshness。 见[接口与实测记录](../../../docs/hashicorp-member-state-capture-20261204.md)。

2026-12-04 auth_unchanged 只允许 global 应用 tail 为空；原完整四表验证先行，不能从不追加日志推断没有 Issue、已有 grant 或历史 serving。 见[实测记录](../../../docs/hashicorp-initialization-application-effects-20261204.md)。

2026-12-04 ReadInitializationCaptureState reads only the current immutable native snapshot, validates current exact admin identity/revision/generation and rejects physical/disabled/expired/retired callers. No Gate/Quiesce/DB/network; actual barrier remains caller Authority responsibility and native sequence must match captured auth domain. See [record](../../../docs/hashicorp-product-initialization-capture-20261204.md).

2026-12-03 The online SnapshotParticipant.Verify compares an owned source plus committed tail with all four native tables and published RAM through the private shadow helper. Compare exact keys and full typed schema fields, preserving original Gob/payload hashes; never call live Restore, publish RAM, or use a startup capability. Zero-tail equality and unchanged bytes/RAM/cleanup/cancellation are required. See [online verification](../../../docs/hashicorp-online-native-verification-20261203.md).

2026-12-03 Authority startup ahead verification rebuilds the original CPFSANS four-table snapshot in a private database and replays the exact scoped tail through original Apply. Compare exact key sets and every fixed-schema record field, including all secrets, retirements, revocations, marker sequence/hash and published durable fields, without writing the active database/pointer. Gob map order and process-global type IDs can change physical encoding, so full typed content comparison must cover every table; original snapshot/entry bytes and hashes remain fixed. Plain-context restore semantics remain unchanged. See [cold replay record](../../../docs/hashicorp-native-cold-replay-20261203.md).

2026-12-03 `QuiesceForAuthorityMigration` reuses the original mutationMu → Gate → applyMu → callback lifecycle and tolerates only the Gate's exact Authority ErrMigrationFenced sentinel. Every other error, including wrapped/joined fence errors, fails closed; ordinary Quiesce and mutations retain their original gate. Only the authenticated migration adapter uses this local barrier; its callback must still enforce canonical fence/cut, fresh quorum and native watermarks. It never authorizes normal reads/writes. See [Auth fence retry](../../../docs/auth-migration-fence-retry-20261203.md).

2026-11-30 SnapshotParticipant supplies Authority-native capture/restore: CPFSANS+version1, max32MiB, raw four-table records/checksum, exact generation/signing keys and revocation/retirement history. Restore holds applyMu only, one DB Update then RAM publication; never mutationMu under Authority gate. Verified older startup cut retains newer native records/RAM by rollback sentinel until original tail/hash and activation watermark catch up. It is not disaster Restore or operator fencing. See [record](../../../docs/auth-native-authority-snapshot-20261130.md).

2026-11-30 First named namespace must set header.MultiUser in the same Apply transaction: use cursor-visible keys, never Bucket.Stats for pending writes. Existing multiple-namespace databases repair false headers on open without changing non-header records; exact user AK required immediately, Meta service aliases remain valid. HTTP/reopen regression and evidence: [record](../../../docs/auth-first-namespace-policy-20261130.md).

2026-11-25 `Server.Quiesce` 在拿到分布式 Gate 后按 `mutationMu → applyMu` 排空并持有本地 Apply barrier，直到 migration callback 返回；`QuiesceProof.Sequence` 因而不会在 fence callback 内被后台 Apply 推进。Apply/Close 的锁序保持一致，拿到 apply barrier 后再次检查 ctx，取消不会调用 callback。该 proof 仍只描述当前 Auth 进程。

2026-11-25 Auth migration admin 现在通过 `Server.Quiesce` 持有本地 catalog mutation barrier，再由 `cmd/auth` 的 `AdminMigrationHandlerWithQuiesce` 绑定版本化 `QuiesceProof`、Authority quorum fence 与 Auth native watermark。`QuiesceProof` 只证明当前 Auth 进程在 callback 内的 generation/sequence 观察，不证明其他成员、Meta、跨物理机或掉电；clear/status 不依赖该 barrier。

2026-11-25 `Server.handle` 对 `authority.migration.*` 走独立 admin 分支：重新认证当前 Auth snapshot，拒绝 physical/meta/client 身份，再交 `Other` 的 Authority migration handler；普通 `authority.*` 仍只允许 meta replication。migration fence 由 Auth 本地 mutation barrier 与 Authority quorum/native watermark 绑定，不能当完整跨节点 rollout proof。

# auth：独立身份认证与 STS 签发

继承[集群层约定](../AGENTS.md)、[存储层约定](../../AGENTS.md)和[根约定](../../../AGENTS.md)。

- namespace 展示名和 opaque ID 直接使用 fs/namespace 的纯规则，账号授权与持久 catalog 仍由本包管理，不通过 cluster 旧函数转发。
- 拥有身份/namespace 账号目录、资源策略和 Meta 已批准 grant 的签票职责，不读取文件 namespace/placement，不决定对象布局、inode 版本或写租约。
- NewServer 在打开状态文件前完整校验角色配置；未知协议版本不能创建或修改认证代数库。
- 独立 RPC 位于 `/v1/auth/control`，认证节点 ID 固定为 `auth`。`identity.lookup`、`token.issue`、`token.issue.batch` 均要求已认证的 `meta` 角色；客户端、reader 和普通 node 不能查询身份密钥或绕过 Meta 自行签票。
- `IssueBatch`/`token.issue.batch` 一批 1..16 个独立 grant；成功按原顺序逐项返回，target/object/namespace/volume/upload/attempt/expiry scope 不合并，每项保留原对象数、token 字节和 TTL 上限。RPC 一次 fresh Gate 后捕获同一不可变 snapshot，重新 lookup 当前 caller，再用该 snapshot 完成整批 origin policy、有效期 clamp 与 v3 origin/revision 签发；私有签发 helper 不递归 Gate，公开 `Server.IssueBatch` 自己 Gate 一次。错误、取消或已关闭均返回 nil，不暴露已生成的部分凭据。标量旧路径保留。
- `identity.lookup` 只接受长期 AK，任何非空 security token 都拒绝；未知或过期身份不能返回。Meta 的外置认证模式必须实际使用该查询，不能让完整静态身份集合短路它。
- 签发必须匹配启动配置中精确 epoch/incarnation。RPC 不能推进代数；部署者显式更新 Auth 配置并重启才能接受新代数。持久状态防配置回退和同 epoch 换 incarnation，启动期间独占 bbolt 状态文件。
- Auth 的签票代数确认不替代 Meta 共识提交或 Data/compute 的持久 gate。auth本包不实现选主；cmd/auth.AuthServer为默认weighted Raft组装固定成员复制、自动接管和quorum读门禁，旧双副本模式的提升仍需外部fencing。Auth选举term与STS签票generation分开，已经发出的STS仍按有效期和节点门禁校验。
- 调用者拥有 HTTP server/listener；Server 拥有升级连接与状态库，Close 先排空 RPC 再释放库。RPC close 超时须保留状态所有权并允许重试。
- Client 拥有有界、懒建立、并发复用的 RPC；Close 取消并等待在途调用与握手。调用失败不自动重放 token.issue/token.issue.batch，下一次显式调用可以重连。批响应必须恰好匹配请求数量，失败不回退标量或本地签票；旧 Auth 对未知方法的明确拒绝原样返回，启用外置批签票须先升级 Auth 再升级 Meta。Lookup 的缺省超时与 Close 取消同样有界。
- 明文只适用于既定可信网络；身份查询响应含长期密钥，不得输出到日志。Gateway 只转发，不缓存身份密钥或取得签票能力。

- bbolt schema 2 分表保存类型化版本记录（header、namespace、credential、revocation），旧单代数库在单事务内迁移并删除旧 marker；启动 JSON 只首次 seed，已有库不能被旧 JSON 覆盖或复活删除/禁用的 AK。最多 64 个空间、8192 个 AK（含墓碑），禁用与删除保留单调 revision。
- 数据库事务成功后才发布 atomic.Pointer 不可变身份快照；Lookup/Issue 不读数据库。每次 RPC 都重新检查当前调用方，旧 admin/meta 控制连接不能绕过撤销。列表和 Catalog 无 SK，只有 meta-only Lookup 与首次 create/rotate 返回密钥。
- Lookup 保留 NamespaceID/Revision；Issue 的 principal 参数优先表示原始客户端 AK，签票前拒绝未知/禁用/过期身份、跨空间 grant 及 reader 写入。用户票覆盖 OriginAccessKeyID/CredentialRevision（version 3），后台唯一 Meta 服务身份的票不绑定用户撤销；Meta 必须自行验证后台操作。禁用/删除/轮换以及 namespace 开关与撤销 feed 同事务提交；Data 的即时拒绝还需运行层同步持久 gate ACK，不能以修改 Auth DB 代替。
- 管理 RPC 仅 admin；Catalog/撤销 feed 允许 meta 或 admin。SetCommitter 的 prepare 不持有写事务，Apply 确认持久化后发布快照；配置 Gate 对普通请求失败关闭，仅已认证 meta 的 authority.* 可交给 Other 做复制。
- Snapshot 包含全部秘密与代数，只交给受保护的 writer；SnapshotFile 仅离线独占库。Restore 拒绝既有/符号链接目标并校验图像，普通灾备必须更高 epoch 和新 incarnation，并默认将全部client/reader长期AK永久Retired/Disabled、擦除所存SK，保留空间/配额/身份审计。退役AK不允许Rotate、namespace重新启用或复制mutation复活，只能CreateKey生成新AK；这是防止旧备份遗漏后续撤销，不以升epoch替代身份退休。
- 严格Restore将native applied marker置0，保留RecoverySourceSequence/退休数量审计，作为全新Auth HA seed；两副本同备份/同新signing identity恢复必须有相同ReplicationDigest，使用新authority目录，旧Auth全fence后才允许重建HA、同步Meta/Data代数门禁。ReplicaRestoreExactGeneration仅用于同代数、尚被fencing的新standby，保留精确用户状态/marker，不能当灾备激活。恢复保留节点签票密钥，不从旧JSON重建。
- 备份内admin/服务身份为恢复控制面而保留；备份之后对这些身份的撤销必须以最新可信配置/撤销日志对账，并在恢复后轮换管理密钥，不能宣称恢复会知道未来撤销。CreateKey允许admin在默认控制scope创建管理AK（仅admin RPC）；CLI管理AK轮换先安全保存新凭据再撤销旧AK，保存失败不破坏旧入口。用户namespace禁用不能阻止服务/admin控制身份恢复。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/auth` 和 `CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/auth`。覆盖实际 HTTP/WebSocket、客户端/physical 拒绝、Gate 追赶撤销 caller/origin、精确 grant 顺序与有效期 clamp、批上下限及末项失败、每项原限额、未知 generation、取消与关闭、错误响应数量及断连不重放；状态校验失败不得修改已有非 Auth 数据库。测试 TMPDIR 使用用户指定的 disk2/disk4 隔离目录，不使用 `/data1`。

- InspectCheckpoint仅只读打开已停止DB，要求精确signing generation并返回native sequence/逻辑digest，不得使用会seed或推进generation的NewServer检查运维材料。Auth HA替换需完整native DB和同检查点完整WAL，保留退休/feed/审计和native marker；不能在新generation仅凭旧JSON恢复fresh standby。

- ReplicationSeed提供至多32MiB、按键顺序编码的完整typed种子，包含header、节点用途密钥、namespace、全部凭据/墓碑、撤销feed和来源审计。Raft首条auth域日志提交该记录；Apply与native marker同事务，成功后才发布内存。新盘由完整日志重建，不用旧JSON覆盖已提交状态；已有非零native历史不能被静默重编号导入新组，本机Retired记录也不能由初始seed清除或复活。
- 包名迁移保留记录字段与schema版本，不保证新编码的Gob字节相同：具体类型描述会从clusterauth变为auth，重放产生的marker类型编号也可不同。旧WAL按原payload重放并校验原hash，不重新编码后比较hash；格式审查比较字段、逻辑digest和marker的sequence/hash语义。直接重开旧库或精确恢复不得改写既有marker原始字节。
- Config.ReplicaKeys仅为固定物理Auth成员认证authority.*运输：不依赖可撤销用户目录，不允许identity.lookup、token.issue或admin方法。普通请求先执行Gate的quorum read/applied barrier，再重新lookup当前调用方，不能拿追赶前的旧admin角色授权。Drain只关闭并join RPC而保留DB，组装方随后停止Raft后台Apply，最后Close释放DB。
2026-12-05 Auth HashiCorp 三进程网络隔离门禁在 `9cee1dd1` RPC 大帧认证变更后 normal/race 重跑通过，覆盖多数派、丢多数拒写、替代选主、旧 leader stale write 和恢复追赶；同宿主证据仍不替代跨机、掉电、operator drain/fence 或 WAL/native executor。见 [记录](../../../docs/auth-hashicorp-netns-current-9cee1dd1.md)。
2026-12-05 `28d3016e` 后 Auth HashiCorp netns/veth 回归再次覆盖多数派、替代选主、stale write 拒绝和重启追赶；这只是同宿主网络回归，不替代 WAL/native executor、operator drain/fence、跨机或掉电资格。见 [记录](../../../docs/auth-hashicorp-netns-current-28d3016e.md)。
2026-12-06 Auth control dispatch treats `authority.hashicorp.target.stop` as admin migration traffic so an explicit product handler can receive it; no implicit lifecycle cancellation or wait is performed. See [record](../../../docs/hashicorp-target-stop-product-route-20261206.md).
