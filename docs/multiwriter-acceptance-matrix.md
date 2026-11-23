# CompactFS 分布式 Multi-Writer 验收矩阵

日期：2026-11-23。静态审计基线：`b9e40d1`。本矩阵只记录源码、自动化回归、真实产品进程报告和已归档原始 JSON 能支持的结论；运行中的任务不计为通过。`2f211af` cap1m 绑定其当时源码；新的两物理主机 Multi-Writer 功能报告绑定干净 clone `34ff102`。两者是不同运行，不能互相回填为性能、扩展性或 current-HEAD 峰值。最终签收仍须从当前干净提交重新构建并复跑门禁。

`e67b933` 补齐 Authority 块层 `drop-writes-crash-reset` 的 sentinel/fault 效力与 reset 派生证明，Python 67 项和两个 dry-run 通过；真实 loop/dm/ext4 四格矩阵仍未执行。因此第 15/16 项不因该静态门禁升级，Authority/Raft WAL 块层注入继续保持“待真实运行”。详见[证明门禁](authority-block-fsync-proof-20261123.md)。

2026-11-23 旧单 Writer/当前分布式 c=1 的 n=1000 单轮[同机对比 smoke](old-singlewriter-smoke-a896.md)已 PASS；正式 3×3 已从绑定产品源码 `8f8c9b6`（到 `b9e40d1` 仅研发笔记变化）的 clean detached source 启动，当前尚无最终报告。因此本矩阵仍不升级第 2 项单机不回归或第 19 项多 Writer 扩展性；在最终报告、独立 verifier 和原始证据检查完成前，不引用任何正式旧/当前性能数值。旧侧是精确 `f761ef6` 的 Native Afero/bbolt/Local 单进程，当前侧是三 Meta Raft voter/三 RF3 Data 的单 SDK writer；`c=1` 不能被改称旧实现。

`98a6f1c` 的干净 worktree 已完成三节点 local-only 三轮真实回归，覆盖 open-handle rename/unlink、多数派与全链路切断、恢复收敛、active Meta SIGKILL、重启、authority-only 丢失和 RF3 repair；三轮 `success=true` 且清理干净。该结果升级第 6/10/16 项的进程故障功能证据，但不覆盖物理掉电、RAID/EC、跨物理机或正式性能。

`eed2ad4` 增加默认关闭的 loopback-only Meta/Data pprof 诊断（`--pprof-listen` / TOML `[meta].pprof_listen`、`[data].pprof_listen`），只接受字面回环地址，使用独立 listener 与白名单路由，不并入业务 mux；无认证，仅限本机受控维护。它不构成性能证据；正式数据写路径 profile 仍须在最新源码的真实集群上显式启用后采集。

`f97823c` 已从 clean detached source 完成新的独立 1M 空文件 cap1m：51m22s、`success=true`、110 个 owned 进程清理干净，独立验证 51 checks 全通过。seed/lookup/stat 各 1,000,000 次均为零错误，c=1 list 1,000,000 entries 的 sidecar 非零、全局唯一且严格递增。结果为 451.780 seed ops/s、3,644.662 lookup ops/s、1,829.388 stat ops/s、71,921 entries/s list。该结果只绑定 `f97823c`，是 namespace 基数而非数据量，且不覆盖 RAID/EC、崩溃恢复、旧版单 Writer 或跨物理机。详见[资格报告](multiwriter-cap1m-f97823c-qualification.md)与[精简 JSON](multiwriter-cap1m-f97823c-qualification.json)。

`bd163ca` 已完成此前一次独立 1M 空文件 cap1m：50m59s、`success=true`、110 个 owned 进程清理干净；seed/lookup/stat 各 1,000,000 次均为零错误，c=1 list 1,000,000 entries 的 sidecar 非零、全局唯一且严格递增。结果为 454.88 seed ops/s、3,706.0 lookup ops/s、1,840.7 stat ops/s、72,230.4 entries/s。该结果只绑定 clean detached `bd163ca`，是 namespace 基数而非数据量，且不覆盖 RAID/EC、崩溃恢复或跨物理机。

`766eae3` 产品在 clean harness `38ea61f` 上完成 RAID0/1/5/6/10/50/60/EC 八布局真实多进程矩阵：每布局 4 个 helper 子进程同 gate 写不同对象，最终 86 个逻辑对象、117,747,172 bytes 精确 SHA 读回；同 key/同 partial-final-stripe 几何竞争均 fail closed，丢成员、Repair/删除边界、chunk 去重/SIGKILL marker 和 EC FUSE 操作重叠通过。产品没有共享 partial stripe 原位更新，矩阵明确记为不支持。详见[并发证据](multiwriter-arrays-concurrency-766eae3.md)与[精简 JSON](multiwriter-arrays-concurrency-766eae3.json)。该结果仍是同盘 Local 目录成员，不是物理盘、跨机、旧 Writer/Afero、S3 或吞吐结论。

`ea1a7c6` 的干净 worktree 已完成 QEMU VM 三轮真实硬复位：每轮确认 Native+Local 写后，精确复核 QEMU 身份并 `SIGKILL`，同一 qcow2 overlay 冷启动后由产品 `format` 和 helper 校验完整 payload、元数据、rename 和二次重开；3/3 轮 `success=true`、`failures=[]`、`cleanup.safe=true`、六个 QEMU 代次停止。该结果只升级第 16 项的 VM guest 进程硬复位功能证据，不证明物理市电/宿主重启、torn write、控制器缓存重排、Raft Authority/WAL 崩溃恢复或跨机。

`6c64cc1` 的干净 worktree 已完成 Native checkpoint 块层六次真实 PASS：`fsync-error` 3/3、`drop-writes-crash-reset` 3/3，六份报告均 `success=true`、`cleanup_safe=true`、`errors=[]`、`cleanup_errors=[]`，相同测试 ELF、boot ID、kernel、Go 和空设备终态均有原始 report/`commands.jsonl` SHA 绑定。该结果补充第 15/16/20/21/24 项的 Native checkpoint 目录 fsync EIO、fail-closed、`SIGKILL` 加自有块栈重建证据；不证明物理掉电、kernel crash、torn write、设备/控制器缓存重排、真实重启或 Raft Authority/WAL，也不代表全仓 test/vet/build 通过。

状态含义：

- **真实**：有本机真实多进程/网络/产品二进制证据。
- **实现，证据部分**：实现已接通，但当前版本、故障矩阵或物理节点覆盖不足。
- **待证**：只有单元/集成测试、旧版本结果或正在运行的任务。
- **明确边界**：文档已限制能力范围，不能外推为任务要求。

| # | 验收项 | 状态 | 当前证据 | 未闭合部分 |
|---:|---|---|---|---|
| 1 | Pure Go、`CGO_ENABLED=0` 构建 | 实现，证据部分 | 根 `AGENTS.md` 的统一 test/vet/build 门禁；当前提交历史持续使用纯 Go 构建 | lease ratchet 与块层 harness 合入后的全仓 test/vet/build 尚待最终串行运行 |
| 2 | 单机模式不回归 | 实现，证据部分 | 本地 FUSE/native/Afero 既有回归和[缓存/写回恢复](writeback.md) | 本次 `34ff102` 是两物理主机分布式运行，不覆盖单机模式，不能据此升级；最终全仓测试、真实挂载 smoke 与单 Writer 对照仍待同一干净提交绑定 |
| 3 | 同机多进程 Multi-Writer | 真实 | [暂停 writer 与 Fence](multiwriter-delayed-writer-validation.md)的10项检查；[Quorum 验证](multiwriter-quorum-validation.md)的真实 Meta/Data 故障；[不同窗口写](multiwriter-window-validation.md) | 已充分覆盖同机逻辑节点；正式性能矩阵仍待补 |
| 4 | 多节点 Multi-Writer | 真实（单次两物理主机功能） | `34ff102` 的[两机 PASS 报告](multiwriter-crosshost-validation.md)：不同 boot ID、同 inode 两个 1 MiB 窗口、两 host append、远端精确 revoke ESTALE、Meta SIGKILL 后 fence 前进/旧 writer 不发布/新 writer 可写、恢复后四路读回 | 单次功能运行，不是吞吐基准；未做受控任意跨机网络分区、跨机 direct、物理掉电或全部 leader/Data/Auth 故障组合 |
| 5 | 分布式元数据一致 | 真实 | namespace/placement/writerlease 共用 [Authority](../fs/cluster/authority/weighted_authority.go)；[Raft 快照验证](raft-snapshot-validation.md) | 活动 Store hot swap 与自动成员变更不在已验收范围 |
| 6 | Raft 选主 | 真实 | [Quorum 验证](multiwriter-quorum-validation.md)的多数分区、无多数拒绝、SIGKILL 选主；[两机 SIGKILL/FenceAll](multiwriter-crosshost-validation.md)；[快照安装](raft-snapshot-validation.md)；[98a6f1c local-only 三轮](multiwriter-weighted-cluster-98a6f1c.md)每轮全断网恢复后单一 active leader，再 SIGKILL 并自动选出替代者，三轮 leader 分别为 meta-2/meta-1/meta-3 | 两机运行的实际 killed leader 与 replacement 都在本机；远端 leader、任意非 relay 分区、全部恢复路径和长期压力仍待证 |
| 7 | Lease 与旧 Writer Fencing | 真实 | [Writer Lease 验证](multiwriter-lease-validation.md)：提交门禁、精确撤销、ESTALE、epoch/fence；[暂停 writer](multiwriter-delayed-writer-validation.md) | 上传 heartbeat、跨 leader 物理 GC、真实 OS 改钟和 Manager 重启后的严格 TTL 尚未闭合 |
| 8 | 同文件并发无 Lost Update | 真实（不同范围） | [不同窗口](multiwriter-window-validation.md)两个独立 writer 逆序提交仍保留两窗口；[原子追加](multiwriter-append-validation.md) | 重叠范围按 lease 确定性拒绝，不提供并发读改写合并；当前证据主要为 raw/固定窗口 |
| 9 | CAS | 实现，证据部分 | [路径项 CAS](entry-version-cas.md)：`EntryVersion`/`RenameEntryCAS`/`UnlinkEntryCAS`，真实两客户端一 winner；benchmark harness 已增加两进程竞争 | token 是完整 dentry image 的 SHA-256，不是单调 revision；无整文件正文 CAS、持久 idempotency 与 lost-reply exactly-once |
| 10 | Rename/Delete 原子 | 真实（local-only 三轮） | [路径项 CAS](entry-version-cas.md)、[开放句柄 unlink/orphan](../fs/cluster/files/unlink_kind_test.go)、真实 FUSE 删除共享对象回归；[98a6f1c local-only 三轮](multiwriter-weighted-cluster-98a6f1c.md)由独立 SDK 进程持句柄跨真实三 voter/RF3 rename/unlink，核对同 inode、Nlink 1→0、正文和 close；活跃 writer 持窗口时另行验证 truncate 拒绝 | 活跃 writer 与 open handle 同路径重叠、跨机 rename/unlink 和任意故障组合仍未形成完整矩阵 |
| 11 | Chunk Mapping 一致 | 真实（两物理主机 RF3，单次功能） | `direct.publish` 要求三 Data 持久 receipt，随后 Meta CAS/同步；[两机报告](multiwriter-crosshost-validation.md)验证两台本机 Data 加一台远端 Data 的 RF3 字节路径与恢复；[窗口验证](multiwriter-window-validation.md)与[Quorum 验证](multiwriter-quorum-validation.md) | 条件对象存储、全部 Data 故障/修复组合、物理掉电和长期 durability 仍待补 |
| 12 | RAID/EC 多 Writer 安全 | 真实（本机 Local 目录成员，多进程） | [并发证据](multiwriter-arrays-concurrency-766eae3.md)：clean `38ea61f` 绑定 `766eae3` 产品，八布局各 4 个真实 helper 子进程；不同对象并发、同 key/同 partial-final-stripe 几何唯一提交且 competitor busy、丢成员写 fail closed、Repair 中写、repair/delete 不复活、1/2-shard 降级 SHA 读回、RAID5/EC 去重/SIGKILL marker、EC FUSE 操作窗口重叠；[锁验证](array-multiwriter-lock-validation.md)与[d23299d 单 Writer 回归](multiwriter-arrays-nine-layout-d23299d.md)保留为底层/对照 | 共享 partial stripe 原位更新明确 unsupported；成员是同盘目录且失联由改名模拟，不含物理盘/控制器/掉电、跨机、S3、旧 Writer/Afero 或在线 TTL takeover；后台 metadata backup 与故障注入重叠有一条未复现 preflight 观察 |
| 13 | 压缩与去重不回归 | 真实（三 codec 单次功能） | [DataVolume 功能验证](data-volume-validation-20261118.md)真实多进程去重；[d23299d 三 codec 报告](multiwriter-gateway-three-codec-d23299d.md)：raw/gzip/zstd 各一次，两个 FUSE 客户端重复写后三 Data objects/bytes 不变，删除首引用后另一挂载完整读回 | 仅 4 MiB 单数据集、单机 loopback；未覆盖大文件、压缩 CPU 饱和、并发 miss/winner 压力和跨物理机 |
| 14 | 缓存一致 | 实现，证据部分 | [客户端元数据缓存](metadata-client-cache.md)默认 TTL=0 严格读取；正 TTL 是版本/代数/游标驱动的有界陈旧；[远端缓存验证](metadata-remote-fuse-lease-validation-20261116.md) | 正 TTL 不提供跨客户端线性一致；本地 cached FUSE 与另一导出/挂载之间没有页缓存失效协议 |
| 15 | Backend Durable | 真实（API 边界） | RF3 durable receipts → placement publish → metadata commit/sync；NBD FLUSH/FUA 走共享 `Sync`；[6c64cc1 Native checkpoint 块层六次](native-block-fsync-fault-validation-20261123.md)观察真实目录 fsync EIO，以及 `drop_writes` 成功返回后的 payload 丢失 | API 成功返回不等于物理介质/易失缓存掉电保证；Native 证据只覆盖同宿主、同 backing 的 checkpoint 目录边界和受控块栈重建，不覆盖物理掉电、torn write 或缓存重排 |
| 16 | 崩溃恢复 | 真实（进程故障 + VM guest 硬复位 + Native 块层故障） | Meta SIGKILL/重选/读回、InstallSnapshot、自动重开、WAL compaction 两个 SIGKILL 窗口；[两机 PASS](multiwriter-crosshost-validation.md)另覆盖本轮 Meta SIGKILL/FenceAll、Meta 重启、远端 authority-only 丢失恢复和 spare Data repair 后四路读回；[98a6f1c local-only 三轮](multiwriter-weighted-cluster-98a6f1c.md)在完整切断恢复后 SIGKILL active Meta，新 leader 提交读回并在被告知 Meta 重启、authority-only 丢失和 Data repair 后恢复；[ea1a7c6 QEMU 三轮](vm-hardreset-ea1a7c6.md)对确认的 Native+Local 写复核 QEMU 身份后 `SIGKILL`，用同一 overlay 冷启动并验证产品 format、完整 payload SHA、inode/size/mode/kind、rename 和二次重开；[6c64cc1 Native 块层六次](native-block-fsync-fault-validation-20261123.md)覆盖 checkpoint 目录 fsync EIO/poison，以及 `drop_writes` 后 `SIGKILL`、卸载和同 backing 换 loop/dm/ext4 的冷重开；[e67b933 Authority runner 静态 proof](authority-block-fsync-proof-20261123.md)新增 fault 前 sentinel、fault 效力、普通卸载与派生 reset 门禁 | 仍不是物理市电掉电、宿主重启、torn write 或控制器缓存重排；QEMU 和 Native 块层验证的宿主、页缓存均存活。Native 只覆盖 checkpoint 目录，不覆盖 Raft Authority/WAL、`publishSnapshot`、其他 metadata fsync 点、分布式 RF3 或跨机；Authority/Raft 的真实 loop/dm/ext4 四格矩阵仍未执行，静态 67 项不能替代；两机单次运行未覆盖全部 leader 恢复路径、Meta/Data 故障组合或 Auth crash/HA |
| 17 | Native/Afero/FUSE/NBD 兼容 | 真实（NBD 单主机功能） | Native+Afero+FUSE 的真实追加、CAS、窗口与导出回归；[46781d8 真实 /dev/nbd0](nbd-real-device-34787775.md)：四个独立进程写 64 MiB，fsync/syncfs/FLUSH/fstrim、只读冷重挂、e2fsck 和完整 SHA 均通过，设备终态空闲 | NBD 只覆盖单主机 Local backend；多主机共享块盘 fencing、物理掉电/控制器缓存、长期压力和吞吐仍未证明 |
| 18 | 百万级真实基准 | 1M 为 `f97823c` 真实（当前最新 1M）；100k evidence 为 `34ff102` 真实 | `f97823c` 的[cap1m 资格](multiwriter-cap1m-f97823c-qualification.md)及[精简 JSON](multiwriter-cap1m-f97823c-qualification.json)：clean detached source、1M 空普通文件/0 目录、c=32 seed/lookup/stat 各 1M 零错误、c=1 list 1M 且 sidecar 非零/全局唯一/严格递增；451.780 seed ops/s、3,644.662 lookup ops/s、1,829.388 stat ops/s、71,921 entries/s list；独立验证 51 checks；`bd163ca` 的[上一轮资格](multiwriter-cap1m-bd163ca-qualification.md)、`2f211af` 的[旧 cap1m 资格](multiwriter-cap1m-2f211af-qualification.md)与 `dca050b` 名称级[资格](multiwriter-cap1m-dca050b-qualification.md)保留；`34ff102` 的 [evidence 资格](multiwriter-evidence-34ff102-qualification.md)：326 stages、100k 文件、成功退出 | cap1m 只绑定 `f97823c` 的 metadata 基数；seed 为 setup-only，共享主机 loopback，不是隔离峰值；1M mutation/open、RAID/EC、崩溃恢复和跨物理主机吞吐不由该报告覆盖 |
| 19 | 多 Writer 扩展性数据 | 真实（`34ff102` evidence，观测非因果；inventory A/B 中性） | [evidence 资格](multiwriter-evidence-34ff102-qualification.md)：1k/10k 全并发与 100k c=1/32；c=1→c=32 观测比值 create 1.05×、rename 1.07×、delete 1.07×、write 1.19×、append 1.07×、random read 1.46×、random write 1.25×、list 3.93×；write 约 58 ops/s、3.6 MiB/s，append 约 63 ops/s；[inventory A/B](multiwriter-data-put-inventory-ab.md) 三轮真实 smoke 的 data median 变化仅 -1.94%～+0.88%，明确未证明吞吐收益 | cell 按并发升序各执行一次并复用热数据，不能称纯并发加速；没有旧版单 Writer 同提交对照；数据写吞吐明显是下一阶段 pprof 优化对象 |
| 20 | 测试环境可复现 | 真实，部分待补 | [实际环境](multiwriter-environment.md)、固定动态端口/隔离目录/所有权校验/清理规则；[两机报告](multiwriter-crosshost-validation.md)记录双 host/boot、kernel、binary/runner/helper SHA、work root 和原始 report/log SHA；[Native 块层六次](native-block-fsync-fault-validation-20261123.md)绑定干净 source、测试 ELF/runner、boot ID/kernel/Go、六个 report 与 `commands.jsonl` SHA 和设备终态 | 最终性能和兼容 smoke 的 current-HEAD 复跑仍待补；Native 六次只覆盖同一 kernel/宿主，不能外推为物理故障或真实重启 |
| 21 | 文档与研发记忆 | 实现，持续收敛 | 分层 `AGENTS.md`、`codemap/`、`.agents/note/{CURRENT,NEXT,ISSUES}.md`；f978 cap1m、evidence、两机 PASS 和 Native 块层六次 PASS 的 Markdown、精简索引及原始 artifact SHA 均已回填 | 最终全仓门禁、数据写 pprof、旧版单 Writer 对照与兼容 smoke 仍未闭合 |
| 22 | Git 历史清晰 | 真实 | 每个独立修复/验证有独立 commit；本轮 lease ratchet 为 `133eefe` | 最终干净 worktree、最新门禁和最终报告 commit 尚待完成 |
| 23 | 无已知严重数据一致性问题 | 不能签收 | 已有锁、fencing、CAS、候选校验和 fail-closed 修复 | ISSUES 仍记录旧 Writer/Afero 绕过、无在线 Array takeover、有界陈旧缓存、跨重启时钟等边界 |
| 24 | 未完成能力明确标记 | 真实 | 本矩阵与 [ISSUES](../.agents/note/ISSUES.md)逐项列出能力边界；Native 块层文档明确区分 fsync EIO、`drop_writes` payload 丢失与物理掉电/torn write；f978 cap1m 明确是 metadata 基数而非数据量 | 仍需把数据写 pprof、旧版单 Writer 对照和兼容 smoke 的结果回填；Native 六次、evidence 与两机 PASS 均不是全部故障组合或物理掉电证据 |

## 最短收口顺序

1. `98a6f1c` 的三节点 local-only 三轮已 PASS，cleanup、open-handle、全断网恢复和 SIGKILL leader 已回填；后续代码变化触及这些路径时必须从新干净提交重跑，不能回填本轮结果。
2. gateway raw/gzip/zstd 已在 `d23299d` 三次 PASS；继续用当前干净版本补 RAID/EC 九种布局和真实 NBD 的一次性功能 smoke；不把这些结果外推为物理故障或跨机性能。
3. Native 块层 `fsync-error` 3/3 与 `drop-writes-crash-reset` 3/3 已由干净 `6c64cc1` 完成，六份报告均 success/cleanup-safe 且设备终态为空；回填第 15/16/20/21/24 项。该证据只限同一存活 kernel/宿主，不升级为物理掉电、torn write、控制器缓存重排、真实重启或 Authority/WAL 结论；Native 写路径、同步边界、runner 或环境变化时重跑。
4. QEMU 三轮硬复位已由干净 `ea1a7c6` PASS，回填第 16 项；该证据只覆盖 VM guest `SIGKILL` 与同一 overlay 的 Native+Local 冷重开。独立 cap1m 已在 clean `f97823c` 完成（51m22s、1M 文件、51 checks），回填第 18 项；继续用同一当前系族完成数据写 pprof、旧版单 Writer 对照和全仓门禁，不把 `bd163ca` 或 `34ff102` 的数字回填为后续优化结果。
5. `34ff102` 的正式 `evidence` 已完成并单独资格化（326 stages、`success=true`、无残留）；两物理主机 Multi-Writer 仅为单次功能 PASS。代码变化或正式复验要求出现时再从干净 current HEAD 重跑。
6. 串行完成全仓 `go test ./...`、vet、race 目标和 `CGO_ENABLED=0` build，更新本矩阵、notes/codemap 后提交。
7. 对仍不能闭合的物理掉电、跨物理主机、旧 Writer/Array 互操作和严格跨重启 lease TTL，保留为真实阻塞或明确能力边界，不以单元测试或本地 loopback 替代。
