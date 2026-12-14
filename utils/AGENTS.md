2026-12-11 New independent subpackage `utils/pprofserver` provides a loopback-only Go runtime profile listener for processes without `fs/stat`: explicit handler registration, opt-in block/mutex sampling, bounded listener shutdown, admission stop and handler join. It depends only on the standard library and is currently wired by `cmd/mount`; profiling does not change storage semantics or qualify performance. See [tooling record](../docs/writepath-mount-pprof-tooling-20261211.md).

2026-12-10 `hashicorpraft.ValidateMembershipPlanForBootstrap` exposes the existing canonical bootstrap/join validation as a side-effect-free command preflight. The parent `utils` layer remains independent of `fs`/CLI; the wrapper performs no I/O, listener, marker or membership mutation. Focused and package regressions pass; cross-host, power loss and formal performance remain OPEN. See [record](../docs/authority-hashicorp-bootstrap-preflight-20261210.md).

2026-12-04 hashicorpraft 增加 owned ObserveDurableStateWithSnapshotTrees，与 authority inventory 使用相同 raw 文件 framing；父 utils 不依赖 fs/CLI。新增 DTO 与旧观察独立，旧计数/摘要/同步/格式保持。 见[实现与真实验证](../docs/hashicorp-initialization-transition-capture-20261204.md)。

2026-12-03 Weighted replication now treats a validated higher snapshot floor as a probe hint only, bounded by durable Commit/last and an owner-local search floor. Real lost-ACK old16-response loop and fixed2-response exact anchor/new two-voter quorum/full FSM/cold reopen pass normal/race; bad-hint controls retain quorum state. Main affected/race/full/vet/pure build pass, all1638 inputs frozen. ACK/Sync/format/default/API unchanged; no throughput or physical qualification. See [record](../docs/raft-snapshot-forward-floor-20261203.md).

2026-12-03 Weighted follower term-conflict scanning now stops at the first log index S+1 above committed snapshot S. Real old16HTTP fixed-loop FAIL and fixed normal/race6-response convergence/cold-reopen PASS retained, plus original fixture failures. Full affected/race/repository/vet/pure build pass; no ACK/quorum/Sync/format/API or throughput claim. Other below-snapshot forward-hint recovery and full production/physical/performance acceptance remain OPEN. See [record](../docs/raft-snapshot-conflict-floor-20261203.md).

2026-12-03 Weighted Raft read rounds now notice a skipped prior RPC owner that retired before the failed round ended. Keep fresh nonce/quorum/Apply and ordinary failure backoff; no public interface or persistent format changes. See [record](../docs/raft-read-peer-retirement-20261203.md).

2026-12-03 hashicorpraft now retains its actual snapshot-store directory handle and exposes bounded owned durable observations; no second raft.db handle, alternate publisher or filesystem/database atomicity claim. The authority consumer owns completed-FSM/native/quorum interpretation. See [record](../docs/hashicorp-durable-state-verification-20261203.md).

2026-12-03 Owned Raft RangeLogs, startup-only store borrowing and completed-FSM capture positions support strict Authority cold recovery without a new wire protocol. Keep context scopes revocable, returned records owned and errors empty; these local observations never establish commit or quorum. See [cold replay record](../docs/hashicorp-native-cold-replay-20261203.md).

2026-12-03 raftstore.Store.Observe and hashicorpraft.Node.ObserveStore add bounded local logical observations through owned single-Tx storage, with immutable identity/config binding at Node. They do not create a distributed proof, snapshot coverage, format or confirmation change. Parent utils dependency direction stays unchanged. See [record](../docs/raftstore-consistent-observation-20261203.md).

2026-12-02 Weighted Raft prevents a remote-only uncommitted tail from stranding campaign-eligible voters: scalar/batch use local-first durable append when any voting member has Priority0, unless self has strict quorum. Default all-electable/self-quorum pending retains its path. See [recovery fix](../docs/raft-pending-noncampaigner-recovery-20261202.md).

2026-12-02 raft and hashicorpraft now expose an explicit all-voter required-subset capability barrier alongside their unchanged exact-set APIs. Authority uses it for same-engine mixed-version admission and requires a new versioned capability for cross-engine fences; there is no cached consensus result. See [record](../docs/authority-fence-source-target-engine-20261202.md).

2026-12-01 `utils/raft` adds the versioned all-positive-voter capability barrier used by weighted Authority migration fences. It is an additive child-package protocol field and does not alter the parent utility dependency direction, quorum, WAL or confirmation boundaries; HashiCorp all-member capability probing remains open. See [`docs/weighted-capability-barrier-20261201.md`](../docs/weighted-capability-barrier-20261201.md).

2026-11-30 HashiCorp adds optional owned static snapshot producer bindings; unknown producer/wrong peer fail before domain restore or file publication. No envelope/marker/Sync change; see [record](../docs/hashicorp-snapshot-producer-binding-20261130.md).

2026-11-30 HashiCorp snapshot-covered sparse WAL startup uses a validated snapshot cut and single-View actual-record visitor, retaining historical static-config checks. No on-disk or Sync change; see [record](../docs/hashicorp-snapshot-covered-wal-gap-20261130.md).

2026-11-29 hashicorpraft startup validates local DER and signer public-key equality before identity publication; it does not verify local identity using peer RootCAs/ServerName. See [record](../docs/hashicorp-local-key-preflight-20261129.md).

2026-11-29 utils/raft 私有 scalar commit piggyback 筛选未达 c1 原5%而未采纳；主树通用Raft无新cap/API，保留原提交通知、读probe及H交接。候选机制/崩溃验证仅限所绑定来源，无新吞吐或物理资格。 见[拒绝记录](../docs/raft-commit-piggyback-screen-20261129.md)。

2026-11-28 raft 可选有界 ApplyBatch 交付逐项校验的 committed commands，精确 prefix/owned bytes/snapshot 与 Close 边界保持；Authority 经显式 WAL-only stager 接线，不改变父 utils 依赖。见[实现](../docs/authority-wal-range-apply-20261128.md)。

2026-11-28 weighted Raft NoFreelistSync候选已撤回：单voter syscall少4,096,000B/1000次提案且Sync次数保持，但三对真实写c1中位−0.0615%未达原5%，c8+0.6253%。生产仍原opts，不能把局部I/O减少称吞吐改善。见[记录](../docs/raft-freelist-screen-20261128.md)。

2026-11-27 direct.prepare 同 RPC 读证明候选筛选未采纳：主树保持原 fresh Gate/fresh RF3 与1384/e5a，私有候选仅留disk4；局部轮数变化不作吞吐、事务或生产API结论。见报告 `docs/direct-prepare-read-proof-screen-20261127.md`。

2026-11-27 Acquire cohort候选未采纳：三对c1/c8中位观察−0.579312%/+0.518242%，未达预声明5%；36DB无可观察整轮事务减少/多请求合批证明，完整QA/产品/首审PASS不能称提速。候选6prod+5newtests仅留disk4，当前Authority/Acquire生产仍single。 见[未采纳筛选](../docs/writerlease-acquire-cohort-screen-20261127.md)。

2026-11-27 raft新增显式bounded batch原语，复用Entry/Entries与默认同步Tx、保留原single API和格式；父utils依赖不变，未接Authority/CLI/export。 见[实现](../docs/weighted-durable-batch-20261127.md)。

2026-11-27 hashicorpraft仅修正TLS拒绝fixture输入、目标和接纳观测：指纹必变/live peer/pinned证书/Accept sentinel及owned退出；生产SecureTransport保持，见[记录](../docs/hashicorp-tls-rejection-fixtures-20261127.md)。

2026-11-27 raft worker退出以固定peer有界wanted交接已有复制请求，属于本机调度修复，仍依赖原远端持久ACK/加权quorum/本地Apply；无新分布式接口、wire或WAL格式，见[记录](../docs/raft-replication-handoff-20261127.md)。

2026-11-27 hashicorpraft.SecureTransport.Listen 仅替换本地 listener 创建，nil 默认、成功转移所有权、失败关闭，仍经原完整 TLS/静态身份校验；用于无 close/rebind 空窗的进程测试 FD 交接。见[记录](../docs/hashicorp-listener-handoff-20261127.md)。

2026-11-26 weighted ProposeInTermProof 的稳定前缀使用独立单条 pending，把 leader 本地 entry+hard Commit 合成一笔同步事务；不能提前计 self ACK，Authority/native/RF3 不变，见 [实现与证据](../docs/weighted-pending-atomic-commit-20261126.md)。

# utils：可复用基础工具

2026-11-26 weighted raft的read-through decode cache最多8项/1MiB，每次仍DB读取当前raw并逐字节匹配已验证owned快照；返回Data独立，不改变WAL/持久/共识确认。热读收益和cold复制成本都须记录，见 [decode cache](../docs/raft-entry-decode-cache-20261126.md)。

继承[根开发约定](../AGENTS.md)。接口与例子见 [README](README.md)。

## 架构与开发思路

- `pool.go` 提供有界进程内任务池、入队取消、错误传播与排空。
- `durable.go` 提供逐层持久创建目录和目录项同步，被 backend、元数据和 raw 缓存复用。
- `SyncFileData` 在 Linux 使用 `fdatasync` 持久化文件内容/长度，其他平台回退完整 `File.Sync`；它不替代新名字发布后的 `SyncDir`。
- `state_lock_*.go` 提供跨进程非阻塞状态所有权锁；Unix 使用标准库 syscall.flock，
  其他平台显式拒绝。成功后调用方拥有锁 FD，须调用可重复的 release；释放不删除锁 inode，
  防止旧等待者与新持有者分别锁不同文件。锁不代替业务路径校验或事务。
- `file_bytes*.go` 提供 FileBytes：不可变文件只读视图，Linux mmap、失败或其他系统复制。core 历史校验与 chunk 编解码复用；调用方先验证大小，成功借用必须 release 一次，inode 在期间不能修改/截断；允许关闭 FD/移除名字。
- 父包 `utils` 只依赖标准库，不引用 fs、codec、CLI、协议或外部库；业务状态仍放在负责它的层。
- 独立子包 [raft](raft/AGENTS.md) 拥有通用固定成员加权共识、WAL 和离线初始化，可依赖 bbolt/xxh3 和父包持久化工具；不得导入 fs、codec 或 cmd，父包不导入该子包。
- 独立子包 [raftstore](raftstore/AGENTS.md) 只提供 HashiCorp Raft 的纯 Go bbolt `LogStore`/`StableStore`；它是持久化原语，由 hashicorpraft 经 Authority adapter 显式接入 Meta/Auth；不能替换或读取 weighted journal。父包不导入该子包。
- 独立子包 [hashicorpraft](hashicorpraft/AGENTS.md) 提供版本化 HashiCorp Raft 静态成员引擎适配器，复用 `raftstore`，带持久身份、snapshot envelope 和真实多进程故障测试；已可选接入 Authority/Meta/Auth，生产默认仍 weighted；不能读取或迁移 weighted journal。`EnsureIdentity` 与 Authority 根目录双向 fail closed，任何一端已有 marker/database 时另一端都不能接管。父包不导入该子包。
- 任务首次失败会取消上下文，但已入队任务仍需执行并清理所有权，不能直接丢弃队列造成泄漏。
- 持久化工具优化不能把 SyncDir 简化为仅 Mkdir/rename；错误要向上返回。
- 新工具只有存在真实跨层复用时才加入，不为单一调用点创建抽象。

验证：`CGO_ENABLED=0 GOWORK=off go test ./utils/... ./fs/... ./cmd/...`；任务池变化检查并发和取消，目录工具变化覆盖使用方的恢复/导入测试。
锁变化须跑真实子进程互斥与 `CGO_ENABLED=1 GOWORK=off go test -race ./utils`。
2026-12-01 `utils/hashicorpraft` adds a lazy authenticated `CPFS-CAP1` capability probe and an all-static-voter barrier. It leaves the `CPFS-RFT1` hello, ordinary Raft bytes, quorum, WAL and confirmation boundaries unchanged; missing/old/partitioned voters fail closed. See [HashiCorp capability barrier](../docs/hashicorp-capability-barrier-20261201.md). Weighted and HashiCorp gates remain separate, and same-host tests do not qualify cross-host or power-loss behavior.

2026-12-04 HashiCorp mTLS now binds the hello incarnation to the local Authority generation before Raft payload delivery; focused and three-process same-host regressions pass. See [transport incarnation binding](../docs/hashicorp-transport-incarnation-binding-20261204.md).
