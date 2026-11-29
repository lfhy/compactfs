# Placement 显式 publication batch（2026-11-30）

本步将已完成 PUT 的多个 placement publication 接入现有 weighted `Authority.TransactBatch`：保留每条原 v1 mutation、逐条 native Apply/Sync，只将 Raft 提交组成有界范围。真实三 voter 机制测试中，三条 publication 的 leader Raft bbolt 事务增量为 **1**，各节点 native 事务/Sync 为 **3/3**、Authority 事务为 **6**。这不是吞吐结果；Files/SDK 尚未自动调用新接口，单叶 4KiB 的四类提交与历史约 20.5397 倍差距仍未减少。

## 接口、范围与确认

| 接口 | 契约 |
| --- | --- |
| `Publication{Prepared, Receipts}` | 调用者先 join 所有 PUT，并在调用期间保有且不修改计划、回执及 reservation。Store 继续接受上层已验签的回执；本层不替代签名验证。 |
| `Store.PublishBatch(ctx, []Publication) ([]Record, error)` | 空输入是无工作返回；非空最多64项，每项副本/回执复制前最多3条，单个原 mutation 不超过64KiB，总 payload 受既有 Authority 8MiB 上限约束，encoded range 另由 Authority/Raft 校验。 |
| `BatchCommitFunc`、`SetBatchCommitter` | 构造时安装在共享 storeState；一次 common Authority prepare 返回原 placement 命令。禁止隐式 scalar retry/fallback 或把未确认前缀当作整组成功。 |
| `SupportsPublishBatch`、`ErrPublishBatchUnsupported` | 表示已安装静态能力，不证明 ready、quorum、ownership 或 durability。未安装时非空调用明确拒绝。 |

[batch 实现](../fs/cluster/placement/publish_batch.go)、[原 scalar 共用纯 planning](../fs/cluster/placement/transaction.go)、[命令组装](../cmd/server/ha.go)保持职责：按 operation admission → 排序且去重的 numeric key stripe → allocation → Authority gate 取资源；128个stripe并非独立key锁，hash碰撞不得重复取得同一槽。reservationMu只短时读写RAM，不跨共识或Sync。本机锁仅拥有本机计划，分布式决定仍由原term-bound quorum完成。

同一次 prepare 在私有 virtual state 中按输入顺序选择 canonical、校验 replacement Expected/CAS、重复key与卷容量。普通去重返回现有或组内更早的 canonical；显式 replacement 仍须匹配该时刻的 virtual fingerprint。坏后缀使整组0命令，不能先追加已知前缀再验证后项。所有现有 descriptor、namespace、indexEpoch、Prepared/容量 reservation期限、VolumeEpoch、replica incarnation、UploadID/AttemptID/DurableAt与容量约束保留。Native Apply仍执行原独立 v1 命令并逐条更新计数，没有跨域或跨库业务回滚。

完全成功才返回独立 owned records，并释放本组实际发布内容的 sibling 容量 reservation；全Existing仅传播私有 exact no-op sentinel，不提交空range、不吞包装后的引擎错误。该无修改结果与原scalar canonical短路一样，不提供新的quorum证明，上层服务Gate仍须执行。allocation取得后，错误仅回收各输入精确匹配的own UploadID容量；不删除上传实体、不扩大或清掉 descriptor/Data 原保护期限。已分配Raft index后的未知结果不返回 confirmed records，可能仍有late Apply或已完成前缀；调用者不得自动重播或进入mapping。

`registerPlacement`只在构造时读取 Open 已绑定并校验的 `Status.Consensus == weighted-raft` 来装回调，不根据瞬时Role/Ready或ErrNotReady开关能力；paired、Hashi与未安装callback的Store保留原scalar。Scope在注册前/后创建都共享root callback和资源，borrowed Close不关闭root。协议、CLI/TOML、共享选项、卷格式、原journal/snapshot/lease编码均未改变；FUSE/Afero/NBD现有远端写尚不使用新API。

## 真实边界验证

[planning/stripe/容量测试](../fs/cluster/placement/publish_batch_test.go)使用原真实三Data HTTP/Local上传夹具，并用本机测试committer隔离规划，不把该committer称分布式共识。覆盖distinct/重复内容、不同codec canonical、virtual旧CAS后缀、14类坏后缀、scope、64条独立mutation/65拒绝、bytes、排队后过期、stale Prepared已有canonical、copy/no-alias、碰撞/逆序并发/等待第k槽取消、仅一次完整prepare及包装no-op错误。

[weighted生命周期](../fs/cluster/placement/publish_batch_lifecycle_test.go)使用真实单voter Authority与本地 native DB：首native Sync暂停后取消，返回ErrIndeterminate且caller可复用输入，放行后原3命令完整late Apply，sibling容量和原GC保护保留；第二次native Sync调用前注入错误，Authority Applied为前缀1/native marker为2，原路fail-closed，关闭两DB后真实Start重放到3。正常Close的writer intent等待已准入整range；unknown后Close可让迟到后缀fail-closed，只确认前缀1，重开继续原committed tail。不是实际fdatasync EIO、SIGKILL、掉电或跨机证明。夹具已使用幂等cleanup release及5s事件等待，失败不将Close卡死。

[三voter网络测试](../fs/cluster/placement/publish_batch_network_test.go)是**单进程**真实authenticated TCP/WebSocket、三份独立Authority/Raft/placement DB，Data为真实HTTP/Local PUT、测试签名 `receipt:<node>`，不等同生产HMAC/STS资格。稳定leader三条原legacy命令，远端完整tail认证ACK；双bbolt meta的FNV校验和Tx.ID读取证明leaderRaft **+1**，各节点native **+3**、实际Sync **+3**、Authority **+6**。逐节点canonical/容量/全payload读取、DomainApplied/native marker及停止join后的完整journal seq/hash/decision相同；无新的文件mapping或吞吐断言。[组装测试](../cmd/server/placement_batch_registration_test.go)覆盖5种真实Open engine路径×configured role、未Start/非leader/inactive准入和scope共享；Hashi仅真实证书/marker Open，不启动新Hashi集群。

旧API缺失负控实际exit1，仅证明当时没有此新能力，不是旧scalar正确性缺陷；`old-api-missing.json`与原所有preliminary日志保留。命令夹具未Start weighted的Role在首次执行前按源码修为Follower，其余断言未删弱。本步没有性能负载或修改旧benchmark原件，累计性能账本仍沿用 **820180**，未来screen必须重新冻结完整附加预算。

## 最终门禁与源码绑定

基线 `c530a5438386a6e0f3a068345f45bed5fb0afd4b`，8份Go（4production/4tests）；隔离根 `/srv/compactfs-xfs/disk4/cpfs-publish-batch-20261130.rdj1d5lf`。所有normal/build为CGO0、race为CGO1、均GOWORK=off，data/TMPDIR只disk4。以下七个最终角色全部真实exit0：

| 门禁 | 秒 |
| --- | ---: |
| focused placement+cmd/server normal / race | 10.241 / 20.422 |
| 完整受影响 placement+cmd/server normal / race，未过滤原测试 | 39.428 / 54.896 |
| 主树 `go test ./... -count=1` | 69.036 |
| 主树 `go vet ./...` | 1.288 |
| 主树 `go build -trimpath -o bin/compactfs .` | 3.083 |

另先行独立network N/R为2.737/9.970s、exit0；最终focused又以最终源码覆盖该case。不把先行partial capture说成最终全源码先验绑定：原1461 map在final focused普通后、race/affected前捕获，仅含全部Go+root go.mod/sum；新增1463 supplement含local replacement的go.mod/sum并在QA后复核，原manifest未改。根主树1463 map在根全仓检查前捕获，检查后与隔离源逐项相同。八Go `gofmt -l`无输出、diff/link检查通过；target QA的PGID审计均joined，根三命令均已等待实际退出。

- exact Go patch SHA256：`e9c4853fc3e3976494f9bbfc7ec543258a7821d4a0ec70aadcc83772617c9766`。
- target receipt `publish-batch-target-receipt.json` SHA256：`0305fe167989209bb60af2445dc87ae38e108b45fb0c063c4cbf90f750482a66`；原manifest `e73bc2791ac02c4436902db901515fca0474f5ae5a709bdb8481c19cddc28f7f`，nested module supplement `baf9e2b8778b25296c7e2bddae9a702ec858a8a57d9122b4bd9bed1b5a697357`。
- 最终1463 repository Go/module compact map SHA256：`26563bc90177c210157aaa3cacd3752ec006f30ea068bf028b1b83dd87e4a6d7`；主树同字典pretty map SHA256：`db3b327643608153284567a8535fe04ba5db11b12669610f3e9967f19c38904e`，序列化不同不冒称原始SHA相同。
- 主树 `/srv/compactfs-xfs/disk4/pbi.g1bkyq12/integration-proof.json` SHA256：`9ae5dee1770d7a190be3670eab57915c3fa63343ca4971a1c8cbf604a66d6321`；包含真实argv/env/exit/logSHA绑定，重建ELF SHA256 `395796e67ec5a2ad2a29edd439ea00d60d524d6a6029ac840df69e25d22fa565`（c530+未提交本步Go，不是未来clean提交构建）。

下一独立步骤是单个CDC window的Files/SDK consumer：有界页先join所有PUT、renew、批量publication、整页核canonical后才建manifest，最终原独立mapping/expiry/Lease/CAS admission不前移。旧peer沿原scalar，新RPC发出后错误/丢ACK不得fallback/replay；fixed raw4KiB与fixed Append跨window原路。完成生产接线与预声明真实A/B前，本步不给任何提速资格。正式old/current、历史20×差距、operator migration/fence/rollback、在线重建写、跨物理机和物理掉电仍OPEN。
