# HashiCorp 初始化应用效应捕获（2026-12-04）

新增独立管理接口在原 product capture 的真实 durable/native/owner 窗口内，逐条分类原 CPFSAIM1 源 cut 后的应用记录。Auth 要求整个应用 tail 为空；Meta 只接受下表的窄效应。**这是历史本地应用效应证据，不是完整转换或放行业务证明。** 原 v1 capture、Native/Durable verifier 和卷/WAL/快照格式保持兼容，原路径不要求新 classifier。

最终父提交为 `06f5a6ebcf7f08dee8db6deeeac43ca4455c105a`。本功能共 34 个 Go 文件（13 新增、21 修改；21 生产、13 测试），完整 Go/module 输入为 1,663；module 文件未改。34 个文件逐字节等于冻结 union-v2；最终基线还包含独立提交的 Auth 测试监听器修复，因此不能声称最终所有输入都与旧 union 相同。每文件 SHA 和完整命令、日志、实际 ELF 见[机器记录](hashicorp-initialization-application-effects-20261204.json)。

| 入口 | 源码 |
| --- | --- |
| `CaptureHashiCorpProductInitializationEffects`、严格 result decoder | [product_initialization_effects.go](../fs/cluster/authority/product_initialization_effects.go) |
| 可选 `SnapshotParticipant.ClassifyInitialization` | [local_snapshot.go](../fs/cluster/authority/local_snapshot.go) |
| exact admin `authority.migration.capture_init_effects` | [admin_product_initialization_effects.go](../fs/cluster/authority/admin_product_initialization_effects.go) |
| 原验证/owner窗口中的实际消费 | [hashicorp_native_verification.go](../fs/cluster/authority/hashicorp_native_verification.go)、[product_initialization_capture.go](../fs/cluster/authority/product_initialization_capture.go) |
| 实际 Meta/Auth owner与RPC | [meta_product_initialization.go](../cmd/server/meta_product_initialization.go)、[initialization_capture.go](../cmd/auth/initialization_capture.go) |
| CLI | [migration_fence.go](../cmd/server/migration_fence.go)、[migration_product_initialization.go](../cmd/server/migration_product_initialization.go) |

执行顺序保留 Authority lifetime gate→真实 fresh quorum/FSM ReadBarrier→`raftApplyMu`→完整 strict journal/native/durable 验证。新分类位于两次相同当前产品 owner 检查之间，使用已验证的完整 owned journal 与每域独立 source/tail副本。末尾仍复核同 term、Active/Ready/activation、fence/poison/cancel 和完整 unchanged Raft frontier；失败返回全零。它不调用 Restore、注入 startup capability、修复 native 或刷新期待的 `raft.db` 哈希。fresh ReadBarrier 本身可能持久追加 Raft 状态，因此不能将整个操作称为零写。

`ProductInitializationEffectsCapture` 嵌入完整不变 v1 `Capture`，增加 tail条数、tail SHA和各域分类。全局 tail SHA覆盖 canonical `version/source_image_sha256/source_last/application/entries`；Entries保留完整顺序、身份、payload和decision。返回数据不包含源 image、Auth secret或原始命令。SHA只是绑定观察值，不是签名或授权。

| 域 / kind | 允许的应用效应 | 明确拒绝 |
| --- | --- | --- |
| Auth / `auth_unchanged` | 完整 global post-source应用tail为空，原 verifier仍比较完整 native state | 任意新应用命令或abort；不因此证明没有历史/非持久 Issue调用 |
| namespace / `namespace_markers` | 原完整物化源scope；canonical v6 `operations:null`，或对源中缺 identity且无chunks的scope进行一次单条 backend_identity插入 | catalog/inode/dentry/chunk/volume/format/orphan/history/未知bucket变更；重复或改写已有identity（即使相同字节）；新scope、非canonical批次、缺format/未物化源及源applied0 |
| placement / `placement_identity` | canonical scalar v1 Init，保留独立绑定的原storage identity，无其他mutation字段 | object/volume/CAS/delete，Init混入业务字段、batch/noncanonical，以及源/当前cross-identity profile |
| writer-lease / `writerlease_fences` | canonical v1完整fence，fence/epoch各精确+1、无Record/Targets/Remove/Expires效应，reason满足现有Meta activation语法 | acquire/renew/release/revoke或混入字段；先acquire后fence也拒绝。reason语法不证明真实调用方/term/activation |

四个真实注册点见 [Auth](../fs/cluster/auth/initialization_effects.go)、[namespace helper](../fs/meta/initialization_effects.go)及[adapter](../fs/replica/engine_initialization_effects.go)、[placement](../fs/cluster/placement/initialization_effects.go)、[writerlease](../fs/cluster/writerlease/initialization_effects.go)。Meta要求恰好namespace/placement/writer-lease三域，namespace所有源scope最终身份字节一致，其SHA必须与placement独立原身份SHA非空相等；Auth/lease不得返回backend SHA。每个分类结果的版本、域、source/current cut和条数必须逐项等于原 native proof。所有源之后的abort、额外/未知域在分类入口拒绝；源前缀不重新分类。逐条检查使业务写后再删除、Acquire后再Fence等净效果抵消也不能通过。

此窄profile不覆盖启动期间新增catalog、orphan/history业务恢复或cross-identity转换。已存在且被原validator接受的源内容不因此被重新标成初始化。profile拒绝不改变原v1对合法后续业务tail的观察能力。

资源边界为原source≤32MiB、encoded request/result≤48MiB（包含最终SHA）、shared≤65,536 records/64MiB。CLI metadata≤64KiB；limits实际JSON字段为 `"limits":{"Records":65536,"Bytes":67108864}`。原source/journal/store/snapshot raw及名字和两次9份canonical链读取仍先计费；classifier只消费owned副本，不新增未计费live读取。namespace额外使用原显式scratch限制，单条窄命令≤16KiB、identity≤1,024字节、catalog≤64。ctx仍不能强制中断既有mutex/bbolt等待或忽略ctx的callback。

运维入口与v1一样，由操作者本地读取原image；服务端不接受路径。metadata复用严格v1 request（version/service/rollout/target/receipt/hold/sourceImage SHA和mandatory limits），`source_image`必须为空，再由CLI有界读取 `--image-file` 并编码。

```sh
bin/compactfs server migration-fence capture-init-effects \
  --config= --cluster-config /path/to/admin.json --service meta \
  --server http://current-leader:port \
  --request-file /path/to/original-capture-metadata.json \
  --image-file /path/to/original-CPFSAIM1.bin \
  --evidence-file /path/to/new-effects-evidence.json
```

Auth使用 `--service auth` 和其control地址。只有admin可调用；Auth保留barrier后的当前native snapshot重认证，Meta保留原认证与精确方法路由。未知/失败的effects方法不回退为v1。CLI严格解码完整nested/outer SHA和request绑定后才输出canonical JSON（无尾换行）；evidence新路径通过no-replace publication和file/parent Sync持久化，拒绝不会创建结果文件。此命令不发布serving authorization。


首轮 union-v1 普通测试 **exit 1 / 13.935915369s**：新增负例构造源 chunk 时错误使用 64 hex 字面量，原校验要求 32 hex XXH3-128；未执行到目标分类断言。修复仅将该测试 fixture 改为真实 `chunk.Hash`，不删断言、不改生产 guard。union-v2 focused normal **exit 0 / 11.073800739s**、race **exit 0 / 32.211146831s**，其余 33 文件字节相同；首轮源、日志和实际 8 个测试 ELF 保留。

第一次完整主树 affected **exit 0 / 94.728671167s**，race **exit 1 / 143.795678319s**：原 Auth native snapshot 测试在恢复 3→5→6 和撤销校验成功后，最终 helper 未在原 8 秒内退出。失败没有被 focused PASS 覆盖。随后归档本功能全部 34 文件，恢复干净 adac 父版本，单独修复最终 parent listener 释放顺序并完成五项检查，提交 `06f5a6eb`；[独立修复记录](auth-native-final-listener-release-20261204.md)保留日志、源码推断与无失败时栈的限制。之后按原归档恢复本功能，重新完成下面全部主树检查。

| 最终检查 | Exit | Wall seconds |
| --- | --- | --- |
| affected | 0 | 94.628 |
| race | 0 | 145.141 |
| repository | 0 | 116.561 |
| vet | 0 | 1.866 |
| build | 0 | 4.768 |

普通测试/构建使用 `CGO_ENABLED=0 GOWORK=off`，race 使用 `CGO_ENABLED=1 GOWORK=off`。受影响八包 normal/race 均 `-count=1`，显式启用实际 Meta/Auth 首启产品 fixture；全仓库测试保留默认 opt-in skip，可能使用有效缓存。`-exec` 仅在执行前归档实际测试 ELF，随后 exec 原临时 ELF 和原 argv/PID；两轮共 16 个测试 ELF 和输入清单保留。所有 1,663 输入在每条命令前后逐个核验。最终 pure-Go `-trimpath` 产品 ELF 已复制到不可变 artifact，模块元数据如实记录父提交加 dirty，不能充当干净提交的正式性能二进制。只使用 disk2 隔离目录及短 TMPDIR，不触碰 `/data1`、用户服务或 engine2。

| 实际产品 | source → current Last | 应用 tail | 分类 |
| --- | --- | --- | --- |
| affected / meta | 6 → 10 | 4 | namespace_markers:2, placement_identity:1, writerlease_fences:1 |
| affected / auth | 2 → 2 | 0 | auth_unchanged:0 |
| race / meta | 6 → 10 | 4 | namespace_markers:2, placement_identity:1, writerlease_fences:1 |
| race / auth | 2 → 2 | 0 | auth_unchanged:0 |

实际 Meta 为同宿主 3 Meta/3 RF3 Data，Auth 为同宿主 3 Auth Run；这些结果不代表两组原子切换或跨物理机。新 CLI 在 held 状态成功，业务 tail 后拒绝且不发布证据，原 v1 仍观察合法业务 tail；Auth 已有 grant 但应用不变时仍允许新 capture。原完整读回、RF3、旧 writer/fencing、换主、minority 拒绝与冷重启断言保留。最终四个产品变体共 26 次 child launch 的日志均 PASS，无 race 报告；原 fixture 逐次 join/rebind 断言通过，结束后另核验 30 个“每变体去重”的声明端口可 bind/close，且所查产品 root 无残留 PID。这里的 30 不是跨变体全局去重计数。

本结果仅覆盖当前 member leader 的一次历史观察。fence reason 的合法语法不证明调用方或真实 term；相同应用效应可以由其他调用产生。允许已有 grant，不证明 never-served、no-Issue、无授权历史或完整控制历史。Migration Install/Clear/config/noop 不一定增加应用 Last；compacted clear 的原 durable 诊断限制保持。完整原 native 内容仍由原独立 verifier 校验，classifier 输入或 JSON 本身不能作为独立当前数据库证明。

全员/follower 证据、固定原 inventory 上的版本化授权 transition 消费者、首次 grant 前持久化 fixed validatedProofSet/release_pending 与 exact grant 计划、部分放行后的幂等重试、完整 held/control 历史、fresh-fence 回滚及 operator 入口继续 OPEN。原 coordinator `HashiCorp target readback changed after confirm` 未在本步关闭。不能在业务写入后重新捕获 proof 来替代原已验证 release 计划。

本步没有性能负载或吞吐结论；此前百万级资格仍绑定原提交，当前正式 old/new 对比和历史性能差距仍 OPEN。RAID/EC 布局兼容代码不变，在线故障重建期间写入、direct/session 剩余门禁、保持确认即持久边界的 group commit、跨物理机与实际掉电仍未完成。性能矩阵后续遵守用户澄清的每个独立矩阵最多 1,000,000 文件对象/操作记录。
