# Authority engine-neutral snapshot image

日期：2026-11-24。范围：`fs/cluster/authority` 的稳定应用 cut 与 participant native domain 镜像；不接生产 HashiCorp，不改变 weighted Raft 持久格式，也不提供 source-neutral 在线迁移或 transport seal。

## 结论

- 新增内存模型 `AuthoritySnapshotImage`，只含应用历史和 native domain 镜像，不含 consensus engine、term、Raft index、peer group、role、leader、readiness 或 activation。
- 新增独立 `CPFSAIM1` v1 codec；它是可选的无引擎 wire image，不是 `CPFSAUS1` 的内层 envelope。
- 既有 weighted `CPFSAUS1` v2 改为先构造 neutral image，再由 adapter 注入 generation/index/term/commit/applied 与 `weighted-raft` 身份。weighted golden 在重构前按原 capture 冻结；该字节文件本身已由 `HEAD 085f39c` 的干净归档和临时同包测试重新生成并确认相等，当前 adapter 的真实 capture 与 decode/re-encode 也均逐字节一致。
- `CPFSAUS1` journal 与 `CPFSAIM1` journal 都只接受 canonical raw `Entry` JSON；`EncodeCommand` 生成的版本化 command envelope 会被显式拒绝。
- v1 `CPFSAUS1` 保持独立兼容分支，仍可解码和本机恢复，但仍不能携带 journal section。

## 内存模型

```go
type AuthoritySnapshotImage struct {
    AuthorityVersion  int
    ClusterID         string
    SourceNodeID      string
    SourceIncarnation string
    SourceEpoch       uint64
    Last              uint64
    Committed         uint64
    Applied           uint64
    HeadHash          string
    DomainApplied     map[string]uint64
    Journal           []Entry
    Domains           []SnapshotDomain
}
```

`Last`、`Committed`、`Applied` 必须相等且非零。`SourceNodeID`、incarnation、epoch 是 cut provenance，不能作为目标写入授权。`Journal` 覆盖 `1..Applied` 的完整应用决策链，包括 abort；`Domains` 是按名称排序的 opaque native 状态。

## `CPFSAIM1` v1 wire format

```text
8 bytes   "CPFSAIM1"
4 bytes   big-endian JSON header length
N bytes   canonical UTF-8 JSON header
J bytes   length-framed canonical raw Entry JSON
D bytes   concatenated domain payloads, ordered by domain name
```

header 固定包含：

- `format="compactfs-authority-snapshot-image"`、`version=1`、`authority_version`；
- cluster/source node/incarnation/epoch；
- last/committed/applied/head hash 与 `domain_applied`；
- journal 条数、完整 framed stream 字节数、XXH3-128；
- 每域 version/domain/applied/length/checksum、domain stream 总字节数；
- header 自身在 `checksum=""` 时的 canonical JSON XXH3-128。

header JSON 必须是单对象、无未知/重复字段、无尾随值且与 Go canonical JSON 完全一致。entry frame 长度为 4 字节大端，最大单条 canonical JSON 64 MiB；domain 排序、名称、version、length 与 checksum 固定。总 payload 不超过 `MaxSnapshotBytes=1 GiB`，各 section 必须恰好拼满，不能缺段或尾随字节。

`AuthoritySnapshotImageSHA256(payload)` 返回完整 bytes 的小写 SHA-256；`VerifyAuthoritySnapshotImageSHA256` 在 decode 前核对调用方期望。它只做传输/版本完整性，不是签名、来源证明或跨调用分叉检测。

## Weighted adapter

`encodeWeightedLocalSnapshot` 将一个 neutral image 注入冻结的 flat `CPFSAUS1` v2 header：

- `RaftGeneration/LastIncludedIndex/LastIncludedTerm/RaftCommit/RaftApplied` 来自 `raft.Snapshot`；
- `NodeID/PeerNodeID/Role/Consensus="weighted-raft"` 来自 weighted Authority 配置与运行状态；
- `Authority.Last/Committed/Applied/HeadHash/DomainApplied` 与 journal/domain sections 来自 neutral image；
- Role/Ready/Active/Term/Leader/Activation/Voting/Ticket 等动态状态继续清零。

`CPFSAUS1` 仍是原来的 flat wrapper，不嵌入 `CPFSAIM1`。v2 解码使用同一 raw Entry/domain section helper，重建 neutral image 后立即在低层 `decodeLocalSnapshot` 执行 frozen weighted domain-set/journal-watermark 严格校验；`decodeLocalSnapshotImage` 再显式调用同一规则。这样 `InspectLocalSnapshot`、`RestoreLocalSnapshot`、`InspectSnapshotForConfig`、`InstallSnapshotBase` 和 `OpenWithSnapshot` 都不会先取得一个仅 neutral-valid、带额外 `Applied=0` watermark 的 production cut。standalone `CPFSAIM1` decoder 仍允许额外 zero-applied 注册域。v1 没有 journal，保留独立本机兼容解析，但 `decodeLocalSnapshotImage` 明确拒绝 v1，因此不能作为 neutral complete image 或 base-install 输入。

capture 的 journal 扫描只执行一次：同一个 `Entry` 校验/累计器同时保留内存条目并直接写入 4-byte length-framed canonical record；最终只把这一个 journal stream 拼入 wrapper。此前“先完整 `[]Entry`、再单独 encode 出另一份完整 stream”的第二份 journal stream 已移除。峰值仍包含完整的已解码 journal、participant payload、一份 journal stream 和最终 payload；超限检查在累计 framed bytes 加上当前帧之前执行，因此不需要先把超限帧写入 stream。

## 校验分层

neutral 层负责：

- `CPFSAIM1`/header/domain section framing、canonical JSON、checksum、长度和 1 GiB 上限；
- stable applied prefix、完整 journal 序号/`Previous`/hash/决策连续性、epoch 不晚于 source；
- head、commit watermarks、domain-applied map 与 domain image 一致；
- 允许额外已注册 domain 的 `Applied=0` 镜像；缺失 map key 当作 0，所有非零 watermark 都要求对应镜像。

weighted 层负责：

- `CPFSAUS1` magic/version 与 outer header checksum；
- 低层 `decodeLocalSnapshot` 即拒绝 v2 的额外 zero-applied domain map，所有 production reader 不会先取得宽松 domain set；
- source cluster/node/peer/incarnation/epoch、`weighted-raft`、Raft generation/index/term/commit/applied 与 `raft.Snapshot` 精确匹配；
- source Authority 处于零动态状态的 follower cut；`Authority.DomainApplied` 与 journal commit watermarks 必须一一对应，即使 standalone neutral image 可以在 `Applied=0` 保留额外注册域；
- destination base install 身份、已有 committed prefix 覆盖关系和本机 retained-journal 对比；
- runtime install 失败分类与 `ErrSnapshotRestartRequired`。neutral decode 失败不会设置重启状态。

## 字节与失败测试

冻结 golden：

- `fs/cluster/authority/testdata/weighted-cpfsaus1-v2.golden`：1766 bytes，SHA-256 `e252ee5bf6c5e04a1b369d6472f6c4ee13ff37392e7c0f3d52374a526d087cc4`。
- `fs/cluster/authority/testdata/neutral-cpfsaim1-v1.golden`：1418 bytes，SHA-256 `09a9987bb25acb74c7d2a79b76f73edcc3fc75687732ea402897923c96af93fe`。

测试覆盖 frozen weighted full-byte equality、真实 `CreateLocalSnapshot` 对 golden 逐字节相等、weighted/neutral decode/re-encode 相等、neutral deterministic digest、header/journal/domain checksum、header/frame/section lengths、truncation/trailing bytes、invalid/unsorted/duplicate domains、domain map mismatch、zero-applied domain、raw Entry 与 command envelope 隔离、journal accumulator 早拒绝和非法 image；另用真实 capture 构造额外 zero-applied map，直接断言低层 decode、`InspectLocalSnapshot`、`InspectSnapshotForConfig` 与 `InstallSnapshotBase` 均 fail closed。既有 local snapshot、base install、跨 NodeID、restart classification 与 v1 测试保持；另有 v1 CPFSAUS1 直接兼容及 bad magic/version/checksum/trailing 拒绝、CPFSAIM1 未知 magic/version/authority version/checksum/trailing/noncanonical/duplicate JSON 字段拒绝。weighted adapter 与 neutral decoder 都拒绝彼此 magic；weighted 还拒绝 standalone 才允许的额外 zero-applied domain。

weighted golden 没有树内生成器，避免从被验证的新 adapter 回灌产生自证循环。本次 golden 的基线证据是：从 `HEAD 085f39c` 用 `git archive` 创建无改动副本，加入只捕获同一 fixture 的临时同包测试，执行 `CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run TestPreimageWeightedCaptureMatchesFrozenGolden -count=1 -v`，结果 PASS；随后删除临时副本。

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority -count=1
CGO_ENABLED=0 GOWORK=off go vet ./fs/cluster/authority
```

## 明确边界

- 尚未实现 `Publish...` no-replace 文件发布、transport seal、认证签名或跨调用 reference registry；相同 source/cut 的另一份有效 image 只能由调用方保存并比较 digest。codec 没有全局 fork 检测，两个同 source/cut、不同 bytes 的 image 可以分别通过各自 digest 校验；只有后续持久 manifest/registry 才能发现这种分叉。
- 尚未接生产 HashiCorp、引擎选择、RPC 或 offline migration。source NodeID/epoch 不能授权新组写入。
- 镜像仍要求完整 journal 与 native payload 在内存中构造和校验；journal 扫描在超过 1 GiB framed bytes 时早失败，capture 只产生一份 journal stream，但不能宣称常量内存或小峰值。真实峰值至少同时包含完整 `[]Entry`、domain payloads、一份 framed journal、一份 domain stream 和最终 wire payload。
- native domain payload 语义由 participant 负责；neutral codec 只证明 bytes、长度、排序和 watermark，不解释业务状态。
