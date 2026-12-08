# direct/session 全局门禁台账（2026-12-08）

基线：`b7be2f27`（started-rollback 产品链路闭合到 `closed`）。本文件把
direct 写路径与 session 生命周期中**已经实现的准入谓词**、它们依赖的持久证据、
失败语义和现有测试逐条列出来，并明确哪些对象是进程本地视图、哪些结论必须由
Authority/lease/fencing 提供。目的是回答“剩余全局门禁到底缺什么”，而不是把
同进程测试当成跨 leader 结论。

## 结论摘要

1. `session`、`handle`、`read pin`、`pendingBegin`、`writeEpoch` 都是 **单个
   Files 进程内的授权视图**，没有、也不应该有跨 leader 的持久身份。换主后新
   leader 不认识旧 session/handle，只能拒绝（`EBADF`/`ESTALE`），不能“接管”
   一个旧 close 或旧写。这是 fail-closed 的客户端重连边界，不是一致性缺口。
2. 写路径真正的全局门禁由三件事提供：durable writer lease（Authority）、
   service generation + `DirectCommitAdmission`（meta 事务内）、以及 FenceAll/
   service 退役后旧进程拒绝新提案。它们都在提交事务内部生效，不能由进程内
   mutex、TTL 或“本机代次”替代。
3. 已闭合的本地谓词覆盖：session close 先旋转 epoch 再阻塞 drain、direct begin
   在快照后重验 session/handle/writeEpoch、prepared window 使用独立 CAS、
   `direct.publish_commit` 发布后仍在原事务内校验 durable lease、post-commit
   proof 只允许省掉重复 Sync 而不省掉提交。
4. 2026-12-08 补充：同宿主真实进程证据已补上。3 Meta + 3 Data 产品 ELF 在
   veth-down 与 iptables DROP 两种真实隔离下换主后，旧 session/handle 的
   `direct.begin`、`direct.commit`、`direct.publish_commit` 全部返回
   `EBADF`；旧 session 的 `session.close` 幂等成功但不改 mapping，重新
   open 得到新 handle 后 begin/abort 成功。
5. 2026-12-08 再补充：`TestDirectOrphanPlacementPrunedByRealGCAfterLeaseDrop`
   用真实 Files/Data RPC 发布一个 RF3 对象但不提交 mapping，drop lease 并让
   placement PrepareTTL 过期后运行真实 `Store.GC`：报告 `RemovedPlacements=1`，
   孤儿 index 记录被删除，live placement 与 namespace mapping 保持不变。边界：
   Data 成员在该用例中全部声明不可用，因此只执行 index prune，不执行物理副本
   sweep；生产 24h grace/ProtectionTTL 物理删除、崩溃换主后的组合与跨机/掉电
   仍保持 OPEN。

## 逐条台账

### 1. session 打开/续租/代次

- 触发点：`session.open`、heartbeat、任何带 `Session` 的请求。
- 本地证据：`Server.sessions` 中的 principal、`touched`、`epoch *sessionEpoch`、
  `closing`；`touchSession` 刷新 idle 时间。
- 持久证据：无。session 是 RPC 连接期的资源视图；它的安全边界不是“跨 leader
  持续存在”，而是“换主后旧 id 不被接受”。
- 失败语义：未知 session、principal 不符、已 closing 或 epoch 不匹配均拒绝；
  写路径返回 `EBADF`/`ESTALE`，由客户端重新 open。
- 现有测试：`plan_epoch_test.go`、`close_wait_rpc_test.go`、
  `session_close_cancel_rpc_test.go`、`read_pin_lifecycle_test.go`，
  以及 2026-12-08 的 `TestMetaHashiCorpNetworkIsolationNetNS` /
  `TestMetaHashiCorpIptablesNetworkIsolationNetNS` 旧 session 断言。
- 剩余：跨物理机、掉电。同宿主换主已闭合 scoped。

### 2. session.close / expiry drain

- 触发点：显式 `session.close`、idle reaper、`Server.Close`。
- 本地证据：`closing` 在等待 `closeMu` 之前置位；`closeSessionAttempt` 在阻塞
  drain 前旋转 `epoch`，使已准入但尚未完成的请求在重验时失败；lease、references、
  handles、plans 逐个 drain。
- 持久证据：没有 session tombstone。close 是资源回收，不是数据可见性裁决；
  已提交 mapping 由 native metadata/placement 记录，未提交对象与 placement 由
  durable lease TTL/abort 和 orphan 回收处理。
- 失败语义：drain 失败保留 session/所有权供重试；不把失败 close 当成成功。
- 现有测试：`session_expire_test.go`、`session_close_cancel_rpc_test.go`、
  `close_wait_rpc_test.go`；同宿主换主用例断言旧 session close 幂等成功、
  mapping 不变、durable lease 清空。
- 剩余：进程崩溃后 orphan 的 retention GC 实际删除证据；同宿主换主已闭合 scoped。

### 3. direct begin / append 的准入

- 触发点：`direct.begin`、`direct.append`、批量 begin/prepare。
- 本地证据：`directBeginOwner`、`f.pendingBegin`、`f.writeEpoch`、
  `conflictingLease`、`MaxPlans`、`pendingBegins`；快照后
  `validateDirectBeginLocked` 重验 session/epoch/handle/inode/writeEpoch。
- 持久证据：durable writer lease `Acquire`（Authority 事务），lease 记录带
  namespace/file/writer/session/handle/range/epoch/fence/TTL；后续每次重验走
  `writerlease.Validate`，不是本地 TTL。
- 失败语义：容量/冲突 `EAGAIN`，过期/退役 `ESTALE`，principal 不符 `EACCES`；
  未获得 lease 不发布 plan。
- 现有测试：`direct_begin_http_test.go`、`direct_generation_admission_test.go`、
  `lease_turnover_rpc_test.go`、`transfer_fence_order_test.go`。
- 剩余：真实多进程换主时旧 begin 结果被新 leader 拒绝的 Files 级用例。

### 4. direct prepare / 对象发布

- 触发点：`direct.prepare`、`direct.publish`、`direct.publish_batch`。
- 本地证据：prepared object 的 `UploadID`/`AttemptID`/descriptor/expiry，
  `pendingObjects` 上限，canonical ref 与 descriptor 的 hash/size 校验。
- 持久证据：placement `Prepare`/`PublishBatch` 记录、RF3 receipts（每份签名
  回执先验证）、canonical ref 的 immutability。
- 失败语义：receipt 缺失/不匹配、对象已存在但 descriptor 不一致、批次超限均
  fail closed；未知结果不重放。
- 现有测试：`direct_publish_batch_*`、`direct_publish_commit_test.go`；
  同宿主换主用例证明旧对象未被任何 mapping 引用、旧 plan 无法 commit、
  durable lease 被 fence。
- 已闭合 scoped（2026-12-08）：`TestDirectOrphanPlacementPrunedByRealGCAfterLeaseDrop`
  证明已发布未提交对象在 lease drop + PrepareTTL 过期后被真实 placement GC
  删除 index 记录（`RemovedPlacements=1`），live mapping 不受影响。
- 剩余：物理副本 sweep（需要 Data inventory、ProtectionTTL/24h grace）与崩溃
  换主后的组合仍未在同一用例中执行；跨机/掉电 OPEN。

### 5. mapping commit 的 CAS 与服务代次

- 触发点：`direct.commit`、`direct.publish_commit`、window commit。
- 本地证据：snapshot image + `ExternalVersion`；window 使用 `previous ref` 与
  size 的独立谓词，不能误用 whole-entry version。
- 持久证据：`meta.CommitAdmission` 内的 service generation 检查与
  `writerlease.Validate`；namespace 事务、native Apply/Sync、quorum。
- 失败语义：version/CAS 冲突、过期 lease、退役 generation 均拒绝；不得发布
  部分 mapping，不得把 `EIO` 与 `ESTALE` 混淆。
- 现有测试：`external_test.go`、`sync_generation_test.go`、
  `direct_publish_commit_admission_test.go`、
  `direct_generation_admission_test.go`、`direct_test.go`（window 独立谓词）。
- 剩余：真实换主前后同一 mount 的 stale writer 已被 netns 用例覆盖；
  但“旧 leader 已写出对象、新 leader 拒绝 mapping、客户端收到 ESTALE 后重连”
  的完整客户端语义没有产品级断言。

### 6. `direct.publish_commit` 合并范围

- 触发点：固定/raw 单窗口最终提交。
- 本地证据：`publishCommitDirect` 只接受无 references/append 的单对象，
  descriptor 由 prepare 绑定；先验证三份 receipts，再由 Store 在同一有序
  range 内发布 placement 与依赖的 namespace mapping。
- 持久证据：`PublishBatchWithProof`/`PublishBatchWith` 的 canonical record、
  exact native sequence、core prepared commit 的 admission。
- 失败语义：任何 definite 拒绝、过期 lease、proposal 不确定都不回退 scalar
  路径；只有明确的 `ErrPreparedExternalUnsupported` 才走原两段事务。
- 现有测试：`direct_publish_commit_test.go`、
  `direct_publish_commit_admission_test.go`、`whole_file_close_test.go`。
- 剩余：跨进程 leader 切换发生在“receipts 已验证、range 尚未提交”时的产品级
  负向测试；当前只有 Authority/generation 级证据。

### 7. post-commit proof / Sync

- 触发点：`PublishCommitted` 后的 fresh metadata barrier。
- 本地证据：proof 绑定 exact range/sequence；只有 proof 有效且无 history 时才
  跳过重复的 post-publication Sync。
- 持久证据：range 已提交的 native Apply/Sync；proof 本身是进程内凭证，不跨进程
  持久化。
- 失败语义：proof 缺失/过期/不匹配走完整 Sync；不能把“已发布 placement”当成
  “mapping 已确认”。
- 现有测试：`whole_file_native_proof_test.go`、
  `postcommit-quorum-proof` 相关回归、`whole_file_close_test.go`。
- 剩余：无新的持久化缺口；跨机仍需真实网络证据。

### 8. Store / Raft / quorum 门禁

- 触发点：所有 placement/namespace 写、writer lease Acquire/Validate/Release。
- 本地证据：dispatcher 的 role/recovery/quiesce 检查、metadata admission、
  `beginMutationLocked` 的 mutation pin。
- 持久证据：Authority/Raft committed range、native transaction、FenceAll 后的
  service 退役；HashiCorp 与 weighted 都必须保留各自的 fresh quorum 检查。
- 失败语义：无 quorum/非 leader/恢复中拒绝；不得用本地队列或 TTL 冒充。
- 现有测试：`hashicorp_network_process_linux_test.go`、
  `auth/hashicorp_network_netns_linux_test.go`、
  `direct_generation_admission_test.go`、`lease_turnover_rpc_test.go`。
- 剩余：跨物理机、掉电；同宿主 netns 只能证明进程/网络隔离。

## 明确不做的“伪门禁”

- 不增加进程内 session 全局锁来让 close 跨 leader 生效；新 leader 不拥有旧
  session，正确行为是拒绝并要求重新 open。
- 不给 session/handle 增加 TTL 作为一致性裁决；TTL 只用于资源回收，写提交
  仍必须通过 durable lease 与 service generation。
- 不把 `DirectCommitAdmission` 扩大到 generic RPC、HTTP transfer 或后台写回；
  这些路径继续走各自原有的 Gate/native 检查。
- 不为了跨 leader 连续性而放宽“未知 session = 拒绝”；那会把换主后的旧客户端
  变成可写者。

## 下一步（按优先级）

1. 已闭合 scoped（2026-12-08）：同宿主真实进程、veth-down 与 iptables DROP
   两种换主下，旧 session/handle 的 begin/commit/publish_commit 全部 `EBADF`，
   close 幂等且不改 mapping，重新 open 后成功。见
   `TestMetaHashiCorpNetworkIsolationNetNS` 与
   `TestMetaHashiCorpIptablesNetworkIsolationNetNS` 的
   `assertOldSessionFenced`。
2. 已闭合 scoped（2026-12-08）：物理孤儿副本回收。`TestDirectOrphanObjectsDeletedOnAllMembersByRealGC`
   在三个可用 Data 成员上跑真实 `Store.GC`，删除已发布未提交的 RF3 对象与 descriptor
   （`RemovedPlacements=1`、`Deleted=3`、`Bytes=3×4096`），live 对象与 committed
   mapping 保留。维护 fixture 新增可注入 Data 服务配置与响应签名校验；普通 fixture 不变。
   仍 OPEN：崩溃/换主后组合、24 小时生产保留期演练、跨机、掉电。见
   [记录](direct-orphan-physical-sweep-20261208.md)。
3. 跨物理机与掉电继续保持 OPEN；本台账不改变确认边界、卷格式或 lease/RF3
   语义。
