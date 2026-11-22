# Weighted Raft 本机 applied snapshot 验证

日期：2026-11-22。环境见[分布式多写验证环境](multiwriter-environment.md)。本步新增 `utils/raft` 的本地 snapshot 保存/恢复，不裁剪 WAL，不开放远端 InstallSnapshot，也未把 Authority 的完整应用镜像接入 payload。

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

## writerlease domain 状态镜像

`writerlease.SnapshotState` 已能捕获完整 domain 状态，而不只是当前活动 lease：lease 记录（含绝对 `Expires`）、全局 `fence`、全局事件 `epoch` 和最后 applied Authority 序号原子地从同一读锁视图取得。`RestoreSnapshotState` 只允许 fresh manager，并校验版本、容量、identity/range、fence/epoch、租约冲突和 watermark 关系；恢复过的 manager 拒绝第二个镜像，因此进程内不会用旧镜像回退状态。

测试 `TestManagerSnapshotStateRestoresExactFenceAndRevocation` 使用真实加权 Raft Authority，先持久 Fence、Acquire、Renew、精确 Revoke，再关闭重开 inactive Authority/Manager 并仅安装状态镜像；已撤销和旧 epoch token 仍为 `ErrStale`，活动 token 的绝对期限保持，重复恢复被拒绝。`TestManagerSnapshotStateRejectsMalformedAndRollbackImages` 覆盖坏版本、fence/epoch/applied 关系、重复/重叠 lease、零期限与 owner/range 损坏。

## Authority 本机 participant payload

`Authority.CreateLocalSnapshot` 在 `Authority gate -> Raft snapshot/applyMu -> participant` 的锁顺序下捕获完整 applied 前缀。payload 固定标记为 `CPFSAUS1`，包含版本化 JSON header 与按 domain 排序的原生镜像：cluster/node/incarnation/epoch、Raft generation/index/term/commit/applied、Authority `last/committed/applied/head/domain_applied`、每域 applied/长度/XXH3 及总长度。动态 Role/Ready/Active/Term/Leader/Activation/Voting/Ticket 字段被清零，不能由快照授权服务。

创建前要求所有已注册 domain 都有 capture/restore participant，并且 Authority 已处于完整 applied prefix；capture 与普通 Commit/Apply 串行，缺 participant、域长度/校验、header 或总大小错误都不发布。`RestoreLocalSnapshot` 只处理保留全 WAL 的本机恢复：先核对当前 journal 中同一 head 与 domain watermarks，再调用 participant restore，之后 Raft 才从 `S+1` 重放 tail。它不接受独立空盘安装，也不会恢复 Trusted leader 状态。

`Authority.PendingWeightedSnapshot` 通过 `utils/raft.InspectPendingSnapshot` 打开并校验持久 Raft 日志/checkpoint，但不 Start、不恢复 participant、不重放 committed tail；`Authority.InspectLocalSnapshot` 再核对 `CPFSAUS1` 身份、保留 journal 前缀和逐域校验和，返回 caller-owned cut/domain 镜像。`StartWeightedRaft` 在未显式提供 callback 时自动安装 `RestoreLocalSnapshot`，零值快照上限使用 Authority 的 1 GiB 上限。生产启动必须先以该 cut 安装 fresh namespace/placement、再打开最终句柄并注册 participants；当前 Meta 尚未完成这一步，因此本 API 不改变“完整 WAL 仍需保留”的边界。

writerlease 的 `New` 已注册 participant，`CaptureSnapshot` 将完整 `SnapshotState` 绑定到 Authority cut；restore 只安装到 fresh manager。真实单节点加权 Raft 测试覆盖了 Fence/Acquire/Renew/精确 Revoke 后创建 snapshot、继续追加 tail、关闭重开并自动 restore，再验证 tail 只 Apply 一次、活动 lease/绝对期限保持、撤销 token 仍 stale。另一个 Authority 测试用两个 fake domain 验证 capture 阻塞普通 Commit、domain watermark、head 与 payload 校验，以及缺失 participant 时拒绝创建。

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

- 没有 InstallSnapshot/落后节点快照追赶，没有日志前缀压缩；因此 WAL 仍完整保留。
- namespace 与 placement 已有经过验证的 fresh DB 安装原语，但尚未注册为 Authority participants，生产启动还未设置 `RestoreSnapshot`。当前服务仍依赖完整 Authority WAL 重放；writerlease 已有完整 participant，但不能单独构成可启动的三域快照。
- 没有跨文件原子快照、真实断电/torn-write 故障注入或百万级 snapshot 性能数据。
