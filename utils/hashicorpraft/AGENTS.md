2026-11-28 `PrepareFreshStaticSnapshot` adds a staging-only adapter primitive: `EnsureIdentity` + upstream `BootstrapCluster` term/config index 1 + validating `FileSnapshotStore` opaque image, leaving the bootstrap marker `initializing` until real `Node.Start` restores and completes it. One- and three-member loopback regressions cover restore/election/propose. It never accepts source term/index or weighted WAL, and does not authorize Authority migration, quorum-semantic conversion, fencing, multi-member publication or rollback. See [`../../docs/hashicorp-fresh-snapshot-import-20261128.md`](../../docs/hashicorp-fresh-snapshot-import-20261128.md).

2026-11-28 `SecureTransport.Validate` 现在把本地叶证书指纹加入静态成员重复集合；本地 pin 被另一 voter 复用时 fail closed，避免持有本地证书的连接冒充其他 NodeID。TLS hello、成员/集群绑定、quorum、WAL 与线格式不变。回归见[证书 pin 唯一性](../../docs/hashicorp-transport-cert-pin-uniqueness-20261128.md)。

2026-11-27 `Node.Start` 在打开 `raft.db` 前逐级 `Lstat` `snapshots` final/ancestor，拒绝 symlink redirect，避免 `NewFileSnapshotStoreWithLogger` 把快照写到外部树；identity/bootstrap/snapshot envelope、quorum 与 fsync 边界不变。见[Snapshot path guard](../../docs/hashicorp-raft-snapshot-path-guard-20261127.md)。

2026-11-27 TLS拒绝fixture用必变指纹、已退出进程过滤、目标证书pin与真实Accept后sentinel区分结果；timeout/错误TLS/错误目标不授拒绝PASS，owned listener/连接与acceptloop显式关闭等待。仅测试变化，生产认证/格式/Sync/quorum不变。

2026-11-27 SecureTransport.Listen 是可选本地工厂（json:"-"，不进入序列化），nil 调 net.Listen；返回 listener 由 transport 拥有，工厂同时报错/认证构造失败均关闭，nil,nil 明确拒绝。TLS/hello/静态证书与集群身份校验保留，无新配置/线格式；实际继承 FD 的 Authority fixture 与失败所有权回归见[记录](../../docs/hashicorp-listener-handoff-20261127.md)。

2026-11-26 `loadBootstrapMarker` now uses the same bounded stable-FD reader as `LoadIdentity`, with a 64 KiB bound and preserved missing-marker `(zero,false,nil)` behavior. Linux rejects final symlink/path replacement inputs; bootstrap state and JSON semantics are unchanged. This is local evidence hardening only, not WAL conversion, cross-host, power-loss, or production rollout proof. See [bootstrap marker stable-FD binding](../../docs/hashicorp-raft-bootstrap-marker-fd-binding-20261126.md).
# utils/hashicorpraft：版本化 HashiCorp Raft 引擎适配器

继承[utils 指南](../AGENTS.md)、[raftstore 持久化边界](../raftstore/AGENTS.md)与[根约定](../../AGENTS.md)。

- 本包提供 `hashicorp-raft-v1` 的独立适配器，已由 `fs/cluster/authority.StartHashiCorpRaft` 显式接线；它不替换、读取、转换或迁移现有 weighted `utils/raft` journal。默认生产 Meta/Auth 启动仍只跑 weighted 路径，CLI/TOML、迁移 executor、回滚编排和跨物理机切换尚未接入。`EnsureIdentity` 在目录锁内、读取/创建自身 marker 前反向拒绝 Authority 的 `authority-engine.json`/`authority.db` 并返回 `ErrDirectoryConflict`；Authority 同样拒绝本包四个根状态项，任一方向都没有原地转换。
- `engine-identity.json` 与 bbolt `raft.db` 同目录。format v2 把目录绑定到 `engine`、`cluster_id`、`node_id`、`peer_node_id`、`incarnation`、`epoch`、`group_id`、`generation` 和静态 voter 配置的 SHA-256；`node_id != peer_node_id`，epoch/generation 必须非零。成员摘要由包内从 `Options.Members` 计算：按 server ID 排序后对 suffrage、ID、address 的确定性 JSON 取 SHA-256，调用方不能自带摘要。首次 `EnsureIdentity` 在目录 flock 下写同目录 temp、fsync、hard-link 发布，再同步目录；marker 是不可覆盖的完整 JSON。重开必须精确匹配全部字段。已有 `raft.db`/`snapshots`/`bootstrap-state.json` 但缺 identity、未知格式或不同身份均 fail closed。format v1 只能由 `LoadIdentity` 读取用于诊断；`EnsureIdentity`/`Open` 返回 `ErrIdentityLegacy`，不会原地升级。identity 不是成员认证，也不是迁移记录；同一目录内的 generation 不能回退，但跨目录的全局单调性需要迁移 manifest/transport 保证。
- `StaticConfigurationSHA256` 只读复用同一静态 voter 校验和 canonical digest，用于 Authority 的离线 target-state inventory；它不创建 marker、不打开 store，也不提供 WAL/snapshot 导入或启动授权。
- `bootstrap-state.json` 是独立的原子 bootstrap 完成围栏，状态为 `initializing` 或 `complete`，并绑定与 identity 相同的 cluster/node/peer/incarnation/epoch/group/generation/config digest。写入使用同目录 temp、文件 fsync、rename 和目录 fsync。只有上游持久配置已被 `NewRaft` 和 `GetConfiguration` 复核后才发布 `complete`。`complete` 要求 `CurrentTerm > 0` 且至少有日志尾或 snapshot；否则视为 `raft.db`/状态丢失并返回 `ErrBootstrapState`，不静默新建 term=1 集群。
- 初始化的安全恢复只接受两个窗口：`initializing` 且仅有上游 `BootstrapCluster` 先写的 `CurrentTerm=1`、无日志/snapshot 时，清零 term 后重新 bootstrap；`initializing` 且已有 index=1 的配置日志时，逐成员复核 `Options.Members` 后补写 `complete`。缺 marker 但存在 Raft 状态、未知 marker、term 与日志/snapshot 组合含混时全部拒绝。
- 当前只支持 `Options.Members` 明确列出的静态 voter，并在 `Open` 复制调用方切片。`Start` 对新 store 调用上游 `BootstrapCluster`；已有 store 不重复 bootstrap，并核对持久配置与本次静态成员一致。传给上游的 `LogStore` 是静态配置包装器：配置日志必须与 identity 的成员摘要完全一致，deprecated add/remove peer 日志直接拒绝；`StoreLogs` 先校验整批再写入，避免 AppendEntries 批次部分落盘。配置解码对上游 panic 型 helper 做 recover，并要求重新编码字节等于输入；启动前还会扫描全部持久日志，拒绝“历史错配置 + 最新正确配置”的绕过，因为上游 `NewRaft` 遇 `GetLog` 错误会 panic。该检查能阻止不同成员集的跨组配置被 follower 采用，但标准 `LogConfiguration` 不携带 group/generation，因此成员集相同的跨组流量仍无法在日志层区分；设置 `Options.SecureTransport` 后由认证 transport 的 hello 逐项比较 cluster/group/generation/epoch 并钉住成员证书。动态 AddVoter/RemoveServer、ACL、跨 cluster 迁移和生产升级策略均未实现。
- `Options.SecureTransport` 提供 mutual-TLS 认证 transport：外部提供证书/根池/`ServerName`，包内按静态成员 ID 钉住叶证书 DER SHA-256。连接顺序固定为 TLS 握手 → `CPFS-RFT1` canonical hello → cluster/group/generation/epoch 精确比较 → 成员表与证书指纹校验；outbound 还要求对方 ID 等于地址所属成员。认证失败的入站连接只记录并丢弃，accept 循环继续，不能靠一条恶意连接停掉选主。`nil` 时保留原有明文 loopback transport；生产接线必须显式设置该项，目前还没有启动配置层的强制。证书签发/轮换/吊销属于部署，不进入本包。见[认证 transport](../../docs/hashicorp-raft-transport-20261124.md)。

- `Start` 拥有 TCP transport、bbolt store、file snapshot store 与单个上游 Raft 生命周期；`Shutdown(ctx)`/`Close` 单次关闭，context 只限制等待，超时后清理在后台继续，`Close` 等待同一完成信号。Node 不可复用，重开目录创建新 Node。
- `Status.Ready` 只表示已观察到 leader、本地 `applied >= commit` 且 engine 未关闭，不是线性一致读证明。`VerifyLeader` 单独做 quorum 复核；`ReadBarrier` 使用新的上游 barrier 等待前缀 apply。
- `ProposeInTerm` 在入队前核对非零 expected term，并从实际 apply 的 `raft.Log.Term` 复核结果。上游没有 compare-and-append；已入队后的 term 变化、leader 丢失、调用方取消、Node lifecycle 关闭或上游 apply 队列在 shutdown 时放弃都标记 `ErrIndeterminate`，调用方必须使用幂等命令。`ErrRaftShutdown` 同时保留 `ErrClosed` 分类，关闭请求返回时不会无限等待。
- 上游 `ApplyFuture` 不可取消。`ProposeInTerm` 通过 lifecycle select 及时返回，但内部等待 `future.Error()` 的 goroutine 可能持续到该 future 完成或进程退出；Node 单次使用，不能把关闭后的实例当作可重启对象。
- Apply callback 返回 error 时只会把已经提交并本地执行的失败上报给对应 Propose：错误同时携带 `ErrCommitted`、`ErrIndeterminate` 和原始错误，并保留真实 index/term。它不会回滚已提交日志，也不会自动停止 engine；调用方必须把该节点视为失败并显式 Shutdown。
- Restore callback 返回 error 视为可能已部分替换应用镜像，FSM 和 Node 随即 poison。之后 Apply、Snapshot、Restore 以及 `Node.running` 门禁都返回 `ErrFSMPoisoned`；启动恢复若没有任何可成功恢复的 snapshot，则 `Start` 失败。envelope/checksum/identity/regression 等 callback 前校验失败没有修改应用状态，仍允许尝试更旧 snapshot。
- Apply/Capture/Restore 都由调用方注入，本包不实现 Authority 状态机。Capture 在 FSM Snapshot 串行点返回稳定字节；snapshot payload v2 envelope 显式记录 engine、format、payload version、cluster、producer node、peer/incarnation/epoch/group/generation、静态配置摘要、applied index/term、长度和 SHA-256。producer node 是来源信息，可不同于接收者；其余静态字段必须逐项匹配。durable snapshot store 在发布/打开时同时核对上游 snapshot metadata 的静态配置摘要、非零 configuration index 和 envelope 与 raft meta index/term；FSM restore 再校验一次。截断、尾随、未知格式、错误长度/checksum、回退或任一静态字段不匹配均在应用 callback 前拒绝。payload v1 不绑定 group/configuration，显式 fail closed，不静默恢复。
- snapshot store 为发布前完整性校验会在有界内存中持有待写 snapshot 字节，上限由 `MaxSnapshotBytes` 控制，且 metadata 大小另设 64 KiB 上限；这不是大状态生产接线结论，真实 Authority 镜像格式与容量策略仍由 Authority 负责。
- `Propose` 提交成功表示 quorum commit 与本地 FSM apply；`fsync` 物理掉电边界仍由 bbolt/文件系统决定。Hashicorp Raft 不持久化独立 commit-index 文件，restart 后由持久 term/log 与 quorum 重建设；测试只验证恢复后的可观察 commit/apply 不回退。
- 测试保持低并发、独立目录/端口并清理全部自有子进程。三节点及 leader `SIGKILL` 故障测试在 Linux 以同一 test binary 的独立进程运行真实 loopback TCP，不是 mock 或同进程库测试；`cluster_tls_linux_test.go` 另有 mutual-TLS 三进程选主/SIGKILL 与同 CA 非成员入侵拒绝。snapshot 取证与恢复是单节点真实 `SIGKILL` 测试，不冒充三进程 snapshot 安装矩阵。多主机、网络分区攻击、证书轮换和吊销不在覆盖范围。

```bash
CGO_ENABLED=0 GOWORK=off go test ./utils/hashicorpraft ./utils/raftstore -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./utils/hashicorpraft -count=1
CGO_ENABLED=0 GOWORK=off go vet ./utils/hashicorpraft ./utils/raftstore
```
2026-11-26 `engine-identity.json` 的读取现在绑定到已校验的文件描述符：Linux 使用
`O_NOFOLLOW|O_NONBLOCK`、有界读取和读取后尺寸复核，避免 final-path replacement
把另一份 identity 带入 decode；非 Linux 保留 `Lstat` fallback 并复核打开后的文件。
这是本地 identity 证据绑定，不扩大为跨主机、掉电或生产切换证明。
2026-11-27 `ValidateOptions` 是无副作用的 HashiCorp adapter 预检：`Open` 在 `EnsureIdentity` 前调用，检查 ResolveTCPAddr、static member/TLS、identity digest、snapshot 上限和 upstream raft config；不监听、不写 identity marker。启动语义和明文开发 transport 保持。
2026-11-28 `PrepareFreshStaticSnapshot` adds a staging-only adapter primitive: `EnsureIdentity` + upstream `BootstrapCluster` term/config index 1 + validating `FileSnapshotStore` opaque image, leaving the bootstrap marker `initializing` until real `Node.Start` restores and completes it. It never accepts source term/index or weighted WAL, and does not authorize Authority migration, quorum-semantic conversion, fencing, multi-member publication or rollback. See [`../../docs/hashicorp-fresh-snapshot-import-20261128.md`](../../docs/hashicorp-fresh-snapshot-import-20261128.md).
2026-11-28 `FreshSnapshotSpec.PayloadSHA256` 在 `PrepareFreshStaticSnapshot` 修改目录前校验可选的 lowercase SHA-256；digest mismatch/uppercase/非法长度均 fail closed 且不发布 identity、raft.db、snapshot 或 marker。它只绑定 artifact bytes 到 staging 输入，仍不转换 weighted WAL、不证明 source quorum/membership、不 fence、不发布多成员 serving state。见 [`docs/hashicorp-fresh-snapshot-payload-digest-20261128.md`](../../docs/hashicorp-fresh-snapshot-payload-digest-20261128.md)。
