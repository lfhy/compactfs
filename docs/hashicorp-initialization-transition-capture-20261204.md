# HashiCorp 初始化联合证据采集（2026-12-04）

本步新增两个显式联合采集入口，把实际产品初始化 owner、原生应用效应、完整 retained seed 后续控制历史，以及 protocol2 未尝试授权的观察绑定在同一次 Authority 验证窗口中。成员入口保留 LocalOnly 语义，逐个验证自己的真实 native、journal、Raft store 和 snapshot。返回值可作为后续 whole-target consumer 的输入；当前没有把它接成生产迁移授权或修改原 coordinator 的 raw raft.db 读回判据。

父提交为 `8b9352bb`。本步 24 个 Go 文件（19 production、5 tests），完整 1,693 个 Go/module 输入冻结。首轮真实 Meta/Auth 原 seed-tree 对照失败；仅两份 utils 源码修复后，受影响普通/race、全仓测试、vet 和纯 Go build 全部通过。原源码、日志与执行 ELF 均保留。完整切换仍 OPEN，没有运行性能矩阵。

机读记录见 [hashicorp-initialization-transition-capture-20261204.json](hashicorp-initialization-transition-capture-20261204.json)，原始证据根为 `/srv/compactfs-xfs/disk2/cpfs-initialization-transition-20261204-zhuojpzb`；源/ELF 属于父提交加本步受测改动，不是 clean 新 HEAD 的性能资格。

## 入口与版本

| 入口 | 契约 |
| --- | --- |
| `Authority.CaptureHashiCorpProductInitializationTransition` | 复用原 v1 request 和实际产品 owner observer；新增外层 `ProductInitializationTransitionCapture` v1 |
| `authority.migration.capture_init_transition` | 精确 admin RPC，严格 request/service 校验；Meta/Auth 使用各自实际 owner 与原认证路径 |
| `server migration-fence capture-init-transition` | 原有有界 metadata/image 输入；严格解码新联合响应，原 no-replace/file+parent Sync 证据发布（发布后错误保留文件） |
| `Authority.CaptureHashiCorpMemberInitializationTransition` | 复用原 member request；新增外层 `HashiCorpMemberInitializationTransitionCapture` v1，保持 LocalOnly |
| `authority.migration.capture_member_init_transition` | 精确 admin RPC；实际 member-life/native 当前身份观察，不要求 follower Active、owner 或本地 Complete |
| `server migration-fence capture-member-transition` | 额外要求原 leader 联合证据文件，固定其**整份原始字节 SHA**及共享 application cut；禁止只使用 nested capture 摘要 |

联合 leader 结果嵌入原 effects v1 和 history-bearing product capture v2；联合 member 结果嵌入原 history-bearing member capture v2，附带同窗口分类、seed history 和 seed tree。request、Owner、origin/intent/Read schema 仍为其原 v1；serving policy 明确要求 protocol2。各层版本不能混同。

CLI 使用 `--service meta|auth`、`--request-file`、`--image-file`、`--evidence-file`；成员 action 另需 `--leader-evidence-file`。metadata 中的 `source_image` 必须为空，原 CPFSAIM1 字节从本地独立 image 文件有界读取后发送，不向服务端传本地路径。新 action 只调用对应新方法，未知／拒绝／坏响应立即失败，无旧接口回退；被拒绝的方法或坏响应不发布证据；已完成发布后的取消或目录 Sync 错误保留原文件并返回错误。精确角色、service 与原两类产品控制路径保持，physical Auth replica 身份不获得 admin 能力。

## 同窗口核验

leader 路径沿用原实际 fresh ReadBarrier 和 Authority Apply guard。Meta observer 固定同一个已发布 Files generation 指针，检查真实 FenceAll→BindAuthorityIdentity→openNamespaceServices 里程碑及 life；撤销后的旧指针不能满足请求。Auth observer 固定 Bootstrap 成功后的 immutable owner，使用同窗口当前 native snapshot 再认证 exact admin 和 application sequence，不重入 Authority、Gate、Quiesce 或网络。

member 路径不追加 leader barrier，不制造 follower owner 或本地 Complete；仍要求固定 leader/node/term、完整 `Last=Commit=Applied`、原应用 cut、本地完整恢复链及最终稳定窗口。endpoint term 来自 owned 真实 log/snapshot，不能把当前 term 当作末条日志任期。每员独立重建所有原生域；跨员应比较共享 application cut 与各自精确成员身份，不要求 StoreSHA、TailSHA、LogsSHA 或本地 FSM index 逐字相同。

联合 profile 在原 gate/apply 窗口内一次消费已有 durable/native verifier、effects classifier 和 seed-history checker。原 source、完整 application journal、owned store/snapshot/static records 共用强制 Records/Bytes 预算；raw 读取在 decode/copy 前收费。上限保留 65,536 records／64MiB，raw source 32MiB、capture JSON 48MiB、专用 RPC transport 64MiB。原生 scratch 仍遵守各 participant 的限额。所有错误返回零证据；已有 mutex/bbolt/文件系统调用和忽略 ctx 的 callback 不能被取消强行中断。

应用效应保持原规则：Auth 全局 post-source application tail 必须为空；Meta 必须是 namespace、placement、writer-lease 三域的既有 marker／identity／fence 初始化分类，namespace 与 placement 绑定同一 source backend identity，post-source abort 和业务变更均拒绝。source Last 可以非零，原 source 前的历史不在本保证内。

seed-history 必须保留匹配原 source image 原字节 SHA 的真实 index1/term1 seed，以及实际 index2 到完整 endpoint 的每条日志；任何 post-seed migration install/clear 均拒绝，current control/fence 也必须为空。后续合法恢复 snapshot 不补齐缺失的原 seed 或历史日志。配置／CRC／SHA 和 configured producer 绑定不构成外部生产者签名。

两次原静态链读取均必须观察 protocol2、真实 origin，并且 `AuthorizationAttempted=false`、无 grant、无 authorization SHA。受支持 publisher 曾留下 intent 后，即使 grant 被删除也不能取得本联合证据；已经授权的请求明确拒绝。该检查不会撤销既有授权，不防 privileged root 删除全部证据，也不序列化另一个可信 operator 的并发发布。

## 原 seed 文件树绑定

新 [Node 观察](../utils/hashicorpraft/durable_observation.go) `ObserveDurableStateWithSnapshotTrees` 返回原 `DurableStateObservation` 和独立 `[]DurableSnapshotTree`。每个 tree 为 schema1、ID、Files、Bytes、SHA256；按 ID 排序，只包括完整 published snapshot，不包括临时目录。

摘要使用原 [inventory](../fs/cluster/authority/hashicorp_state_inventory.go) `hashSnapshotTree` 算法：按文件名顺序写入 `filepath.Join("snapshots", ID, "meta.json") + NUL + raw meta.json`，再写入 `filepath.Join("snapshots", ID, "state.bin") + NUL + raw state.bin`。Files=2，Bytes 是两份 raw 文件实际长度总和，不含路径 framing。它直接复用原来已收费且验证过的 raw buffers、文件身份与最终 inventory 稳定检查，没有第二轮文件读取或额外 raw charge。底层 owned snapshot root 位于 `Dir/snapshots/snapshots`，原 inventory 以外层 `Dir/snapshots` 为根，因此 framing 必须包含首层 `snapshots/`。

旧 `ObserveDurableState` 的 DTO、Records、Bytes 和摘要保持；原 helper 调用签名也保留。联合结果选取与 SeedHistory.SeedID 对应的 SeedTree。产品回归源码要求每员 SeedTree 的 SHA、Files、Bytes 精确匹配该员**原始 seed inventory** 的 SnapshotsSHA256、SnapshotFiles、SnapshotBytes，不能由 metadata SHA 与 state SHA 拼造树摘要，不能用新 inventory 刷新原期望。该比较在普通/race 两组实际产品中均通过；20 份联合证据的独立读回精确匹配原 seed 清单和全份 leader 原始字节锚。生产 whole-target coordinator 消费和固定原库存仍待下一步接线。

## 真实失败、修复与验证

`main-qa-v1` 受影响普通测试用时 102.489834s、exit1；Meta/Auth 各在第一个新 leader 联合捕获与原 seed inventory 对照时失败，后续成员联合与授权拒绝新增段未到达。原 Files/Bytes 相同，但 SHA 不同。只读复核六个原 subtree 全部精确重算出原清单；错误来自新摘要遗漏实际 `snapshots/` 前缀。首版单元测试也遗漏这个真实目录层次，因此其通过不能当作原库存资格。

修复仅改变新 tree framing，并将单元对照改为遍历实际 published subtree、对原 `Dir/snapshots` 根执行 `filepath.Rel`；原库存、原产品断言和其余 1,691 输入不变。`main-qa-v2` 最终输入在每道门禁前后逐文件复核；执行的普通/race ELF 分别保留 7 个、每组 8 份执行元数据（包含实际 artifact 复验），SHA/大小全部核对。

| 最终命令范围 | 实际耗时 | 结果 |
| --- | --- | --- |
| affected | 104.045569s | exit0 |
| race | 197.614399s | exit0 |
| repository | 113.205768s | exit0 |
| vet | 1.716775s | exit0 |
| build | 4.270288s | exit0 |

受影响七包为 utils/hashicorpraft、fs/cluster/authority、cmd/auth、cmd/server、cmd/cluster、fs/cluster/auth、cmd/gw；普通/race 均启用实际 Meta/Auth 多进程回归。全仓命令是 `go test ./...`，保留 Go 自身缓存语义。普通/vet/build 为 `CGO_ENABLED=0 GOWORK=off`，race 为 `CGO_ENABLED=1 GOWORK=off`；构建命令为 `go build -trimpath -o bin/compactfs .`。

两个真实 snapshot-tree 测试覆盖 raw tree 文件独立对照、完整旧/新 DTO 与精确预算相同、输出所有权、排序/临时项排除、nil/cancel/closed/部分收集后损坏双零，以及 Close/端口重绑。CLI 测试覆盖两服务必需输入、scope 先拒绝、未知 exact 新 RPC 无 fallback/无输出/无证据。实际 Meta 新 leader/member CLI 与 no-replace 通过；Auth 新接口正面由实际 admin RPC 覆盖。

仅从每组已完成的真实产品捕获读取 positive，再执行 opt-in artifact 测试：normal/race 各 102 个叶子通过，用时 1.013809s / 3.216523s，无跳过。重新计算全部相关嵌套 SHA 后仍拒绝错误版本、seed/tree/endpoint/count/source、非法效应/域、owner 与 held 状态；普通 self SHA 不能证明 raw digest 或外部来源，原 seed/固定 target/whole-leader 文件锚另做独立比较，保留该信任边界。

四个实际产品变体（normal/race × Meta/Auth）共 26 次 child launch，全部 26 份产品日志 PASS，按变体去重合计 30 个声明端口实际重绑并关闭，无所属残留进程。20 份新联合证据含 14 份 member 结果；原 14 份 member capture、12 份 exact grant、72 份六阶段 history 观察也复核。每员新 tree 的 Files/Bytes/SHA 精确匹配原 seed row，member 锚定该次 whole leader 文件 SHA；不将不同成员的本地 Raft/日志摘要强行比较。另一份稳定独审共核对 215 个引用；Meta owned-Data 静止窗口 normal 0.358847s/race 1.893057s。授权后新接口拒绝的证据来自已通过的冻结产品断言，没有另存 RPC 拒绝 transcript。

数据只在自有 disk2 隔离目录，短 TMPDIR 为 `/srv/compactfs-xfs/disk2/sp.ggqk5zpa`，Go1.26.0/module1.25.0、单宿主 linux/amd64。无 `/data1` 写入、用户服务操作或 engine2 修改；engine2 只读检查为 clean `7dd4e39d`。

实际产品回归继续沿用既有 weighted checkpoint／同代数 runtime 副本的 source-fence 组装，以及明确的 opaque operator fixture proof；这些不构成正式 operator drain/fence 全生命周期。Meta 成员正面采集保留只暂停本次 owned Data heartbeat 的短窗口、全部 Meta 持续运行、立即恢复和原 RF3／租约／故障／冷恢复断言；不能授予 busy-capture 可用性或以暂停替代 fencing。上述资源数量来自本次原始日志与读回，不沿用历史 PASS。

## 兼容和未完成项

原 native/durable/seed-history、capture-init、capture-init-effects、capture-member 的公开 contract 与 decoder 保持；新严格条件只属于新联合入口。原 quorum、native Sync、RF3、Lease/Fencing、Close、默认 engine／heartbeat／retention、WAL／snapshot／volume 格式及 Afero/FUSE/NBD 确认边界均不改变。本步无性能矩阵、无吞吐改善或正式 old/current 结论。

下一步仍需真正 whole-target consumer：固定原 source、seed、完整库存、leader 原始锚与每员 exact static identity，消费认证取得的全部联合证据，再固定 validated ProofSet 与 durable release_pending／原 exact grant plan；部分授权后只恢复原字节，不能业务后 recapture。当前 coordinator 的 activation 后 raw raft.db readback 冲突、started/admitted target 的 fresh-fenced rollback、生产切换、跨物理机、物理掉电、在线 RAID/EC 故障重建和正式性能验收继续 **OPEN**。本地摘要和三份 LocalOnly 证据不自动形成这套授权协议。
