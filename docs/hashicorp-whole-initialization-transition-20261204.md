# HashiCorp 全目标初始化证据采集与校验（2026-12-04）

本步增加可直接访问实际产品认证控制接口的全目标采集器，按“首 leader → 静态目标中的每个 member → 同一 leader”取得联合证据，并校验原 source、全部不可变工件和每员真实 seed/identity/native 绑定。它返回有界的 canonical ProofSet；当前没有发布 serving grant、生成 release plan，或把该 ProofSet 接入生产 rollout coordinator。

父提交为 `207a4ec2`。本步源码范围为两个新 Authority production 文件、三个新测试文件，以及 Meta/Auth 原真实产品夹具各四行调用；原有断言保持。本轮正式主树验证冻结 1,698 个 Go/module 输入，五道主门禁全部通过，实值见下表。首轮真实进程验证发现整轮重试造成 follower 追赶循环，修复后又发现测试凭据与公开 rollout ID 字节相同导致误报；三轮原失败与源码、日志和执行 ELF 均保留。没有运行性能矩阵，没有文件吞吐或 old/current 性能结论。

原始证据根为 `/srv/compactfs-xfs/disk2/cpfs-whole-transition-20261204-8li6c6f4`。最终主树命令和完整输入绑定记录在 `main-qa-v1/RESULT.json`；实际工件与资源审计独立读回，不沿用前一步的 PASS。机读摘要见 [JSON记录](hashicorp-whole-initialization-transition-20261204.json)。

## 新接口与认证边界

| 入口 | 当前行为 |
| --- | --- |
| `CollectHashiCorpInitializationTransition(ctx, spec)` | 用配置的共享 service RPC 身份直接调用精确初始化联合 RPC，验证全部目标成员，最后重新验证同一 leader；所有错误返回零 ProofSet |
| `HashiCorpInitializationTransitionProofSet` v1 | 保存八份共同 canonical 工件、每员工件、首/末 leader 原始响应、按目标顺序的全部 member 原始响应及其原始字节 SHA；member 另记录有界采集次数 |
| `MarshalHashiCorpInitializationTransitionProofSet` | 校验完整工件链、成员绑定、自摘要及原始输入加最终 JSON 的共同预算，输出 canonical JSON |
| `DecodeHashiCorpInitializationTransitionProofSet` | 严格解码，拒绝未知/重复/尾随或非 canonical JSON、自摘要不符、成员缺失/重复/换位、工件或跨响应绑定不符；失败返回零值 |
| `ValidateHashiCorpInitializationTransitionProofSet(proof, sourceImage)` | 在上述校验之外，用独立保留的原 source 字节重验 image SHA、migration cut、receipt 的字节数/Last/head，以及各原生域 source payload SHA/水位 |

实现位于 [collector](../fs/cluster/authority/hashicorp_whole_transition.go) 和 [codec/外部原 source 校验](../fs/cluster/authority/hashicorp_whole_transition_codec.go)。这是新的公开 Authority API/DTO；沿用既有精确 RPC `authority.migration.capture_init_transition` 和 `authority.migration.capture_member_init_transition`，本步没有新增 RPC 方法、CLI action 或 TOML 开关。

`spec.RPC.NodeID` 是产品控制服务身份，例如 Meta 的 `meta` 或 Auth 的 `auth`，不能填成目标 Raft member。目标成员由 `Endpoints[nodeID]`、请求的 `ExpectedNodeID`、返回的真实 HashiCorp identity、原 target manifest 和首 leader 锚共同绑定。`Endpoints` 是 HTTP/HTTPS origin，采集器按 service 拼接 Meta `/v1/control` 或 Auth `/v1/auth/control`；target manifest 的 `Members.Address` 仍是独立的 mTLS Raft 地址，不能混作产品控制端点。未知方法、认证失败、坏响应和非明确暂不可用的传输结果不回退到旧接口。

离线 codec、外部 source 校验、自摘要、CRC 和静态 target 配置都不是运行时来源认证、签名或 serving 权限。只有 collector 本次直接通过配置的认证 RPC 取得了响应；把外部任意 JSON 交给 Decode/Validate，不能重新获得这项采集来源保证。后续 coordinator 必须拥有采集与 no-replace 发布流程，不能仅信任 CLI stdout、用户提供的 proof 路径或 self SHA。

成员观察各有自己的历史窗口，collector 不序列化另一名受信 operator 的并发 grant 发布，也不防特权删除全部 origin/intent 或恢复旧 seed。它不提供跨进程原子的 never-served 屏障。后续 coordinator 必须拥有固定的采集、持久意图与发布流程，不能据本返回值推断之后仍无授权或业务。

## 原工件与全员绑定

共同工件固定为 Authority migration、HashiCorp target、conversion receipt、原 seed inventory、原 completed inventory、restore bundle、activation hold 和 activation release。每员固定 restore sidecar、serving hold、serving-history origin、engine identity、bootstrap state；首 leader 还必须有匹配的 activation Complete。所有工件均以输入的原 canonical 字节保存，不能以当前 live Raft 状态重建原 inventory、刷新原时间或替换原 seed 期望。

validator 逐项比较 Binding 中的 rollout/Authority/target migration ID、目标摘要和每份规范工件摘要，并按原 product loader 的相同文件名集合重算 `CanonicalRecordsSHA256`。bundle/seed inventory 的 typed 链和各自原摘要另作完整绑定；它们不会被误加入原 loader 的 canonical records map。Complete 必须对应原 hold/release/completed inventory，且不来自未来 term。

每员 engine identity 必须精确匹配 target 的 cluster、NodeID、PeerNodeID、incarnation、epoch、group、generation，以及由静态 voter 地址集合计算的配置 SHA。identity 原字节 SHA 对应原 seed row；bootstrap 的身份字段逐项相等，状态只允许 initializing/complete，将 State 规范化为 initializing 后的原 SHA 必须对应 seed row 和原 origin。sidecar/Binding 的 `SeedStateSHA256` 对应该员原 seed row 的组合状态摘要；不能与 seed-history 中 snapshot `state.bin` 的摘要混为一谈。

每份联合响应仍通过既有严格 decoder 验证 native effects、完整 retained post-seed 控制历史和 protocol2 未尝试授权状态。各员 `SeedTree.ID` 必须等于本地原 seed ID，Files/Bytes/SHA 必须精确匹配其原 seed row 的 SnapshotFiles/SnapshotBytes/SnapshotsSHA256；seed producer 也必须属于原静态目标。没有用较新恢复 snapshot 补齐原 seed 或已经压缩掉的历史。

每个 member 保持 `LocalOnly=true`，无 fresh quorum、产品 owner 或本地 Complete 权限。它必须带相同 service、原 source、首 leader ID/term、**整份首 leader 原始响应字节的 SHA**和确切 `ExpectedApplication`；当前共享 application cut 与原生域效应必须一致。不会要求不同成员的 StoreSHA、LogsSHA、本地 FSM index 或本地恢复快照逐字相同。

末 leader 必须保持同一 immutable owner、term/activation、原静态 Binding、application cut、初始化应用 tail 和域效应。合法 ReadBarrier 带来的本地 retained frontier/log/snapshot 变化可以演进；没有把这些本地 raw 摘要相同当作分布式一致性要求。

`AuthorityDirectories` 只校验与目标成员完全相同的键集合、绝对 clean 路径及词法上不相等/不互相覆盖；collector 不读取这些目录、不验证实际 inode/root 归属、不检查远端 symlink，也不把目录字符串当 RPC 返回身份。端点 origin 集合另要求一员一处，尾部 `/` 的同源别名不能重复。后续向本地目录发布 plan/grant 的 coordinator 仍须执行原有安全 root/sidecar/opened-root 和 symlink 检查。

## 有界性、所有权与追赶修复

共同工件、每员工件、首/末 leader 和全部 member 原始响应，以及最终 canonical ProofSet JSON 合计受 32MiB 上限约束。输入工件在复制/解码前累计计费；每个成功 RPC 原始响应在 nested decoder 前累计计费，公开 caller-constructed DTO 也先检查累计 raw 预算。单次本地原观察仍使用原 65,536 records／64MiB 上限，source 原字节不超过 32MiB，RPC transport 不超过 64MiB。source 仅出现在请求，不复制到 ProofSet；RPC 配置与凭据不进入 ProofSet。返回值拥有独立字节和 map，错误不返回可误用的部分证据。

真实 `focused-v1` 用时 28.337462s、exit1，Meta/Auth 都在授权前连续收到 `unavailable` 后超时，完整采集尝试分别 286/453 次。`focused-v2` 增加阶段/成员和原错误记录，用时 28.293899s、exit1；原日志明确显示 follower 连续 `last=N, commit=N-1, applied=N-1`。这使失败原因从笼统的不可用变成可核对的实际 Raft frontier 差异。

首 leader 的 fresh ReadBarrier 追加真实 LogBarrier，成功只保证 leader/quorum/FSM 的原边界，不保证每个 follower 已收到新 commit index。旧整轮重试立刻再取首 leader，于是每次再追加下一条 barrier；间隔 25ms 小于默认 50ms CommitTimeout 时，首个 follower 可以一直落后一个 commit。原 member verifier 要求 Last=Commit=Applied 是正确的，不能为了让采集通过而放宽。

修复只在**同一个只读 member RPC**明确返回 `CodeUnavailable` 时重试，保留原请求、首 leader raw/SHA、term、application cut、source、工件和已经成功的成员。使用同一连接，最多 32 次，退避从 25ms 逐步增加并封顶 250ms，ctx 取消立即失败；非 unavailable、坏响应、预算耗尽和未知传输结果直接拒绝。结果记录每员 `Attempts`，codec 要求 1..32。它是有界可用性重试，不代替 quorum、fencing 或任何确认边界，最后的 fresh leader 复验仍然必需。

## 真实进程结果与测试

`focused-v3` 中采集器已越过追赶问题，但新测试在检查原始响应时误报凭据泄露，用时 8.664926s、exit1。根因是既有 fixture 将公开 `rollout_migration_id` 与测试 admin secret 设置为相同字节；原 leader 联合 DTO 就已合法包含该公开 ID。修复保留凭据扫描，只对已经逐项验证的 typed `rollout_migration_id` 字段排除公开值；`secret_access_key`、`source_image` 字段检查和其余内容扫描保持。没有改生产认证或删掉失败测试。

`focused-v4` 在 1,698 个冻结 Go/module 输入上用时 11.513028s、exit0。真实三 Meta + 三 RF3 Data 和三 Auth 均经过新 collector，完整采集各一次成功；两组各有一个 follower 的 member Attempts=3，其余两员为 1，实际覆盖同一 member 重试。Meta ProofSet 为 59,924B，原始字节 SHA `8666c184b332fe1aa76a3d6e4ecb1e2783e698919ed7367b469ab52b1ea972b8`；Auth 为 52,883B，SHA `dee57c337fd6516306c16cf2afd8cdf72a379ad92c85bacf9f5d996ed8b4461b`。这些是定向回归的原始工件，不能冒充最终主树门禁工件或吞吐数据。

两真实产品 helper 在成功采集前各执行六个负控：缺 endpoint、未知 member map、交换两个真实 follower endpoint、Records=1、Bytes=1、错误原 source。每个失败必须返回零 ProofSet，并检查原 serving history 不变以及 proof/plan/complete/intent/grant 不存在；成功后只保存 proof，仍不发布 plan 或 grant。Meta 插入点保持原 owned-Data STOP/CONT 静止段，Auth 保持原 held 段。原业务、RF3、租约、部分 opaque plan 恢复、换主、少数派拒绝及冷恢复断言保留。

[测试文件](../fs/cluster/authority/hashicorp_whole_transition_artifact_test.go) 的默认边界测试覆盖单份 raw 尚在限额内但合计超限、在 source 解析或 RPC 前零结果拒绝、取消和 nil context。opt-in positive 只取本轮实际产品的 whole proof；重算相关 nested SHA 和外层 SHA 后仍拒绝错误 service/source/target/term、零/超额 member attempts、成员缺失/重复/换 ID、外来首 leader 锚、错误 seed state/tree、缺少 seed/inventory/bundle/origin/identity/bootstrap/leader Complete、额外工件成员、错误独立 source 和尾随 JSON。

最终主树验证由 root 唯一执行。普通测试/vet/build 使用 `CGO_ENABLED=0 GOWORK=off`，race 使用 `CGO_ENABLED=1 GOWORK=off`；七个受影响包为 utils/hashicorpraft、fs/cluster/authority、cmd/auth、cmd/server、cmd/cluster、fs/cluster/auth、cmd/gw。普通/race 均显式启用实际 Meta/Auth fixture，并在其完成后用对应实际工件运行原联合语义测试和新增 whole 语义测试。全仓测试保留 Go 缓存语义。

| 最终门禁 | 实际耗时 | 结果 |
| --- | --- | --- |
| 受影响普通测试 + 实际 Meta/Auth | 104.587486s | exit0 |
| 受影响 race + 实际 Meta/Auth | 197.013073s | exit0 |
| `go test ./...` | 112.504374s | exit0 |
| `go vet ./...` | 1.665681s | exit0 |
| `go build -trimpath -o bin/compactfs .` | 4.169501s | exit0 |
| 普通/race 实际工件的两组语义复验 | 1.365766s / 5.970507s | 各148叶子，0失败/跳过 |
| 源/ELF/产品启动与资源独立审计 | 原始文件逐项读回 | LOCAL_EVIDENCE_AUDIT_COMPLETE |

最终输入 manifest 为1698项，SHA `fd7060c95c0dfbb7287280ba2f4fd001d05d30e5c9da95963b582c6646212603`；两组语义各148叶子，包括原联合102与新whole46。普通实际proof的member attempts分别为Meta[1,3,1]、Auth[3,1,1]；race两服务各为[1,1,1]。源/ELF/资源独立读回结果：四产品变体共26次child launch、30次按变体去重端口重绑/关闭，所属残留0；16份ELF执行记录对应14份唯一包ELF，实际Meta/Auth产品包由原top-level/helper测试符号唯一辨认，产品build的SHA/大小也精确一致。4份whole proof含20份联合观察（12份member），每员原seed/identity/bootstrap/完整规范链及首leader整份raw锚逐项通过。最终审计JSON SHA `595b2e4e885a13649a6d5ba2b48e00091fb05a656f137e7cb7cf5395be67156c`。

独审器原v3最终检查错误地要求只有一个 `auth.test`，但命令包和服务库各有一份合法ELF；v4又把外层fixture目录误作实际产品根而报INCOMPLETE。原报告均保留，v5按真实包测试符号与唯一proof所在受约束产品根复核完整证据后通过。focused子集审计中typed inventory摘要、实际identity版本及schema修正也单独留存，不能混作产品失败或提前宣称完整审计通过。

最终执行ELF与产品build来自父 `207a4ec2` 加本步受测源，全部1698项在五门禁前后及结束后相同；不是clean新HEAD的正式性能资格。

## 兼容、环境与剩余项

本步只增加显式新 collector/ProofSet/validator 和测试接缝。旧 producer、旧 native/durable/member decoder、RPC 请求/响应契约、状态1..7、默认 engine、WAL/snapshot/volume 格式、quorum、native Sync、RF3、Lease/Fencing、Close，以及 Afero/FUSE/NBD 的既有确认边界均不改变。没有以进程 mutex、全局锁或 TTL 模拟一致性，没有关闭 Sync。

当前证据来自单宿主 linux/amd64 实际 loopback 多进程。数据与原日志只写本次 disk2 隔离目录，TMPDIR 为 `/srv/compactfs-xfs/disk2/sp.ggqk5zpa`；module 最低 Go 版本为 go.mod 的 1.25.0。不能把该结果当作跨物理机网络、物理掉电、正式文件性能或默认生产切换资格。实际工具链为 Go1.26.0，96逻辑CPU、双路 Xeon Gold 6336Y；engine2只读复核为clean `7dd4e39d`。未操作 `/data1`、用户服务或另一 worktree。

旧真实产品 release plan 仍消费明确的 opaque operator fixture proof。本步新 proof 使用独立文件，只被采集/解码/验证，没有替换旧 plan 或授权输入。因此 coordinator activation 后原 raw raft.db readback 冲突、原 inventory 与 activation intent 的固定发布、state8/proof5、`release_pending`、原 exact serving plan 的崩溃恢复、started/admitted target 的 fresh-fenced rollback、完整 operator drain/fence、正式 old/current 对比、在线 RAID/EC 故障重建、跨物理机和物理掉电均保持 **OPEN**。

后续顺序应明确区分两份持久意图：先固定原 completed inventory 与 activation intent，再发布原 activation release、等待真实 Complete；随后由 coordinator 自己认证采集并固定本 ProofSet，再生成不可变 serving plan 和持久 `release_pending`，最后 Resume 原授权字节。联合采集要求已有 activation release/Complete，不能声称 proof 在 activation release 之前完成。部分授权或业务/换主/冷恢复后，只能恢复原 proof/time/plan，不能通过重新采集或重扫 live inventory 刷新期望。
