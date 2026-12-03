# Authority native-prefix/WAL-suffix：固定筛选通过

唯一原件独审通过，预声明主指标 **scalar c1 whole-file write action** 的 paired timed 中位提升 **5.69246468%**，3/3 为正，达到原 ≥5% 且至少 2/3 为正的门槛。主树已接线并完成下列全部提交门禁；这不构成整体验收完成。完整数字见 [JSON](authority-native-wal-suffix-screen-20261203.json)。

A/B 基于同一精确 `f95f093cac731db8562e6cbf20d8cedef1048437` archive。A 的 Go/module 与当时 main `9ecf35fd` 字节等价；后者仅多上一次筛选拒绝文档。B 仅有四份生产差异：`authority.go` 注册表、新 `native_wal_suffix.go`、`weighted_batch.go` exact-slice dispatcher、`cmd/server/meta_raft.go` weighted Meta 注册。完整 patch 为 4 production+7 tests；测试不进入产品 ELF。先前被拒绝的并发 prepare 候选不在本 A/B 中，其性能数字不作为本候选收益。

新增 `Authority.RegisterNativeWALSuffix(nativeDomain, walDomain string) error` 仅允许 weighted 启动前显式注册。完整 namespace native prefix 与 writerlease WAL-only suffix 同 range 才命中：先保留原 native Apply+Sync，再 Stage 原 WAL suffix，共用 Authority completion transaction，之后 Publish RAM。它减少一次 Authority completion Tx，保留原 command bytes/hash、Raft quorum、native Sync、Lease/Fencing、RF3 与 Close；不宣称跨数据库原子性。

任何负载前冻结六 fresh case AB/BA/AB；384 文件/测量 branch，scalar/K8 各 warm64，64 KiB fixed/raw/backend Sync，三 weighted Meta/三 RF3 Data、GOMAXPROCS2/GOGC200、CGO_ENABLED=0/GOWORK=off。同一私有 SDK ELF 实际记录 RPC Call attempts 与成功 request frame writes，stage admission cap8000，产品 ELF 无计数 hook。pair2 为 batch-first，其余 scalar-first。

Root 在负载前按源码适用 K1 的范围选定主指标：SDK `CreateDataWriteClose` / create-with-lease range 的 scalar c1 whole-file timed B/A−1。K8 timed、两类 exec 与 K8/scalar ratio 均是次指标，不互换。该范围不涵盖分离 FUSE/Afero/NBD Create→Write 或任意跨 RPC 因果链。

| Pair/order | A scalar timed files/s | B scalar timed files/s | Primary gain | Scalar exec gain | K8 timed gain |
|---|---:|---:|---:|---:|---:|
| 1/AB | 176.937118 | 187.009201 | 5.69246468% | 6.55937363% | 0.27046302% |
| 2/BA | 167.035694 | 183.261804 | 9.71415743% | 6.87216644% | 0.93209777% |
| 3/AB | 176.553205 | 185.443109 | 5.03525463% | 4.34447908% | 1.74127457% |

Scalar exec 中位 +6.55937363%；K8 timed 中位 +0.93209777%，K8 exec 中位 +1.41370907%。5376 文件全部创建并完整读回，28244 实际 RPC attempts/成功 request writes，0 failures/0 cap refusals；全部实际 path 为 combined/durable_closed。六 case 每 Data 副本1792 paths，全集合与 SHA 一致；126 个 stopped bbolt DB 逐桶独立审核一致。24 raw workers 的 ns 时间窗、字节、requested/successful、path/outcome 与 report 全部一致。

预算在负载前明确修订一次：旧 PLAN 因把 bbolt page/meta/inline 子步骤逐项当作用户操作而被 `SUPERSEDED_BEFORE_PRODUCT_LOAD`，decision 记录该旧 PLAN **0 次产品负载**；最终矩阵、指标、阈值与 ELF 均不变。用户 cap 单位是文件对象/用户可见操作记录：每 stopped DB 一次 `native_db_audit`，所有页校验仍完整执行且 page_count/bytes 单列诊断；RF3 仍逐 path hash 计操作。没有事后删除校验或放宽已执行矩阵。

实际 producer 命名观察657735 +唯一独审额外 KV/RF3 访问219660 =完整 case877395；单 case145077–147183，均低于150000。Fixed 分列为保守预扣30000（非精确实测）+独审实际41823=71823，低于完整 fixed 预留90000。完整 case+charged fixed=949218；即用 full fixed 预留也为 **967395 / 990000**，无拒绝。逻辑文件事件硬计10752；内部被覆盖/瞬态历史写入总量仍 **UNPROVEN**，该命名模型不能重建它们。

页/meta/inline 共63229次内部诊断子步骤，完整执行但不单独计用户 cap。`verified_page_bytes` 仅为 reachable noninline header 页数×page_size，不含 overflow 跨度，不能称为全部物理读取字节或物理 I/O。

候选真实三 voter K1/K8 机制测试每副本 Authority Tx3→2，而 namespace Update1/Sync1、Raft Tx2 及原命令数保持；移除 dispatcher 的负控实际 FAIL（AuthorityTx3 want2）原件保留。五个 SIGKILL 窗口是本地 committed-FSM/文件冷重放证据，不能称分布式故障或掉电。完整 affected normal/race、全仓 normal、vet、纯 Go build 均退出0；formal old/current、当前 HEAD 性能、跨物理机、物理掉电仍 OPEN。

最终 PLAN SHA `85d9a4c34a6922ece0a62b525fcb04bca2126434e640019daf56a886dd34be04`；唯一独审 SHA `95434166b1dca12c7eebdb233c095ba45ae90b7cb3d93b0e80b8d89cf9bac68e`。原始 source/ELF/PLAN/报告/worker/DB/对象及 partial-failure 保护全部留在 JSON artifact_root；未替补轮次、未扩样、未改主指标，也未由该 benchmark agent 修改主树。


## 实现与恢复边界

源码入口：[`RegisterNativeWALSuffix` 与 exact-slice consumer](../fs/cluster/authority/native_wal_suffix.go)、[weighted dispatcher](../fs/cluster/authority/weighted_batch.go)、[weighted Meta 启动注册](../cmd/server/meta_raft.go)。这是新增 Go 接口，没有新增 RPC、CLI/TOML 参数、journal/snapshot/volume 格式，也没有向 HashiCorp 路径自动启用。

只接受完整 fresh slice：2..64 entries、总 encoded command 不超过8 MiB，Authority 无 Pending 且 Last=Committed=Applied，所有 seq/Previous/hash/identity 原样通过，第一项为显式注册 native domain，后续全部为同一注册 WAL-only domain。旧/重放/不完整/控制命令/混合域/超限输入保留原 adapter。既有 placement→namespace `RegisterNativeRange` 仍独立存在，其整段确认和失败语义没有放宽。

成功路径先以原事务持久化 native committed/Pending，调用原 namespace Apply 与 Sync；然后 Stage 原 lease suffix。第二个同步 Authority completion transaction 写 native Applied、原 suffix entries 和最终域水位；提交后先 infallible Publish staged RAM，再发布 Authority RAM。Stage 持有的资源只由 Publish 或 Discard 转移一次。durable completion 后到来的取消不能略过 Publish。Raft range/quorum、原命令数及 bytes、native Update/Sync、RF3 与 Close 仍沿用原路径。

| 失败位置 | 返回的 Applied prefix 与持久恢复边界 |
|---|---|
| native Apply/Sync 失败 | prefix0，native committed/Pending，走原 scalar replay |
| suffix Stage 失败、所有权回调不完整或 completion 前取消 | 先 Discard，再持久化 native Applied；返回 prefix1，并保留原 suffix committed/Pending。若前缀保存也失败则返回0 |
| completion transaction 回滚 | 先 Discard，再单独保存 native Applied；返回 prefix1，不写 suffix journal。若前缀保存也失败则返回0 |
| completion 已持久化 | 完整 Publish 后返回全部成功；本地 SIGKILL 后原 scalar replay 重建 RAM |

[`native_wal_suffix_test.go`](../fs/cluster/authority/native_wal_suffix_test.go) 覆盖注册、限制、失败前缀、所有权和取消；[实际 domain 回归](../fs/cluster/authority/native_wal_suffix_real_domains_test.go) 使用真实 namespace replica/writerlease；[Files 三 voter 回归](../fs/cluster/files/create_native_wal_suffix_test.go) 保留 K1/K8 原命令与每副本 Tx 计数、首写/完整读回/Close；[Meta 生产接线回归](../cmd/server/meta_native_range_wiring_test.go) 检查 create save1 + final save2 和64 KiB backend readback。旧 `create_with_lease_batch_edges_test.go` 字节不变。测试桥接只在 `_test.go`，产品无新 failpoint。

[五窗口 SIGKILL 测试](../fs/cluster/authority/native_wal_suffix_crash_linux_test.go) 分别在 before-native、after-native-sync、before-completion、after-completion-before-publish、apply-return 杀死本次拥有的 child，完整冷开 native/Authority 并重放原 committed 输入。这些 child 不运行 Raft 集群，不能据此声称三产品进程故障切换或物理掉电。


## 最终主树验证

合入前基线为 `9ecf35fd`；全部1579份 Go/module 输入与隔离完整测试的冻结清单逐字节一致，最终再复核无 drift。独立源码复核确认11份候选 Go 文件相同，原 NativeRange、WAL-only 与旧 partial 回归保留原字节。全部测试运行的 TMPDIR 均为 disk2 隔离短路径；没有写 `/data1` 或操作用户服务。

| 主树命令 | CGO_ENABLED | GOWORK | 墙钟秒 | 退出码 |
|---|---:|---|---:|---:|
| `go test ./fs/cluster/authority ./fs/cluster/files ./cmd/server` | 0 | off | 112.965 | 0 |
| `go test -race ./fs/cluster/authority ./fs/cluster/files ./cmd/server` | 1 | off | 167.162 | 0 |
| `go test ./...` | 0 | off | 36.368 | 0 |
| `go vet ./...` | 0 | off | 1.600 | 0 |
| `go build -trimpath -o bin/compactfs .` | 0 | off | 1.397 | 0 |

原件日志与每条 argv/env/exit/SHA 见 JSON 的 `root_integration`。这次主树构建 ELF SHA 为 `98c26d6e1cb1e478859acb7591093428913835a5db832d5c70a8bcdd06b98e1d`，带 `9ecf35fd+dirty` VCS 元信息；它与 archive B 的独立 ELF 分开绑定，不能把源码一致冒充该主树 ELF 的新性能实跑。没有新增 flags 或部署格式；weighted Meta 启动时自动注册本地 exact-slice consumer，异构或不符合条件输入保留原 adapter。HashiCorp 与已有 NativeRange 路径保持原注册边界。

剩余问题仍是完整 scalar/export 写延迟、正式旧/当前对比、独立服务外部迁移/回滚、跨物理机与物理掉电资格。本次局部 +5.69% 不能填充这些未完成项。
