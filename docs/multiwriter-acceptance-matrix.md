# CompactFS 分布式 Multi-Writer 验收矩阵

日期：2026-11-23。静态审计基线：`133eefe`。本矩阵只记录源码、自动化回归、真实产品进程报告和已归档原始 JSON 能支持的结论；运行中的任务不计为通过。当前工作树尚含待合并的研发笔记，最终签收必须从干净提交重新构建并复跑门禁。

状态含义：

- **真实**：有本机真实多进程/网络/产品二进制证据。
- **实现，证据部分**：实现已接通，但当前版本、故障矩阵或物理节点覆盖不足。
- **待证**：只有单元/集成测试、旧版本结果或正在运行的任务。
- **明确边界**：文档已限制能力范围，不能外推为任务要求。

| # | 验收项 | 状态 | 当前证据 | 未闭合部分 |
|---:|---|---|---|---|
| 1 | Pure Go、`CGO_ENABLED=0` 构建 | 实现，证据部分 | 根 `AGENTS.md` 的统一 test/vet/build 门禁；当前提交历史持续使用纯 Go 构建 | lease ratchet 与块层 harness 合入后的全仓 test/vet/build 尚待最终串行运行 |
| 2 | 单机模式不回归 | 实现，证据部分 | 本地 FUSE/native/Afero 既有回归和[缓存/写回恢复](writeback.md) | 最终版本的全仓测试、真实挂载 smoke 与单 Writer 对照尚未在同一干净提交绑定 |
| 3 | 同机多进程 Multi-Writer | 真实 | [暂停 writer 与 Fence](multiwriter-delayed-writer-validation.md)的10项检查；[Quorum 验证](multiwriter-quorum-validation.md)的真实 Meta/Data 故障；[不同窗口写](multiwriter-window-validation.md) | 已充分覆盖同机逻辑节点；正式性能矩阵仍待补 |
| 4 | 多节点 Multi-Writer | 实现，真实证据缺失 | 三 Meta voter、三 RF3 Data、独立 Auth/Gateway 和多个 SDK/FUSE writer 的真实同机子进程报告；[两机验收模式](multiwriter-crosshost-validation.md)及 `verify-weighted-cluster.py --crosshost-multiwriter` 已实现双物理主机窗口/append/revoke/FenceAll/恢复读回的进程与报告门禁 | 新两机模式尚未从干净提交执行；不得把本机逻辑节点结果或 runner 静态单测外推为跨物理主机、网络分区或跨机吞吐证据 |
| 5 | 分布式元数据一致 | 真实 | namespace/placement/writerlease 共用 [Authority](../fs/cluster/authority/weighted_authority.go)；[Raft 快照验证](raft-snapshot-validation.md) | 活动 Store hot swap 与自动成员变更不在已验收范围 |
| 6 | Raft 选主 | 真实 | [Quorum 验证](multiwriter-quorum-validation.md)的多数分区、无多数拒绝、SIGKILL 选主；[快照安装](raft-snapshot-validation.md) | 任意非 relay 分区、跨物理机和长期压力仍待证 |
| 7 | Lease 与旧 Writer Fencing | 真实 | [Writer Lease 验证](multiwriter-lease-validation.md)：提交门禁、精确撤销、ESTALE、epoch/fence；[暂停 writer](multiwriter-delayed-writer-validation.md) | 上传 heartbeat、跨 leader 物理 GC、真实 OS 改钟和 Manager 重启后的严格 TTL 尚未闭合 |
| 8 | 同文件并发无 Lost Update | 真实（不同范围） | [不同窗口](multiwriter-window-validation.md)两个独立 writer 逆序提交仍保留两窗口；[原子追加](multiwriter-append-validation.md) | 重叠范围按 lease 确定性拒绝，不提供并发读改写合并；当前证据主要为 raw/固定窗口 |
| 9 | CAS | 实现，证据部分 | [路径项 CAS](entry-version-cas.md)：`EntryVersion`/`RenameEntryCAS`/`UnlinkEntryCAS`，真实两客户端一 winner；benchmark harness 已增加两进程竞争 | token 是完整 dentry image 的 SHA-256，不是单调 revision；无整文件正文 CAS、持久 idempotency 与 lost-reply exactly-once |
| 10 | Rename/Delete 原子 | 实现，证据部分 | [路径项 CAS](entry-version-cas.md)、[开放句柄 unlink/orphan](../fs/cluster/files/unlink_kind_test.go)、真实 FUSE 删除共享对象回归 | 当前三 voter/RF3 产品外部进程中，普通 Rename/Delete 与活跃 writer/open handle 的并发矩阵待补 |
| 11 | Chunk Mapping 一致 | 真实（RF3） | `direct.publish` 要求三 Data 持久 receipt，随后 Meta CAS/同步；[窗口验证](multiwriter-window-validation.md)与[Quorum 验证](multiwriter-quorum-validation.md) | 跨物理节点 RF3 与条件对象存储的端到端 durability 仍待补 |
| 12 | RAID/EC 多 Writer 安全 | 实现，证据部分 | [Array 多 Writer](array-multiwriter-lock-validation.md)：八种布局、真实 Local、独立子进程互斥、Repair/Delete 不复活 | 无 TTL/在线 takeover；Afero 与非合作旧 Writer 会绕过；旧版本可覆盖新提交，缺互操作 fail-closed |
| 13 | 压缩与去重不回归 | 待证（当前版本） | [DataVolume 功能验证](data-volume-validation-20261118.md)真实多进程去重；codec/raw fallback 与跨 codec 去重有单元/集成回归 | 旧报告绑定 dirty 源码；当前干净提交的两个 writer gzip/zstd/raw、并发 miss/winner 与删除首引用读回尚待跑 |
| 14 | 缓存一致 | 实现，证据部分 | [客户端元数据缓存](metadata-client-cache.md)默认 TTL=0 严格读取；正 TTL 是版本/代数/游标驱动的有界陈旧；[远端缓存验证](metadata-remote-fuse-lease-validation-20261116.md) | 正 TTL 不提供跨客户端线性一致；本地 cached FUSE 与另一导出/挂载之间没有页缓存失效协议 |
| 15 | Backend Durable | 真实（API 边界） | RF3 durable receipts → placement publish → metadata commit/sync；NBD FLUSH/FUA 走共享 `Sync` | API 成功返回不等于物理介质/易失缓存掉电保证；后者仅在块层故障负控中部分观察 |
| 16 | 崩溃恢复 | 真实（进程故障） | Meta SIGKILL/重选/读回、InstallSnapshot、自动重开、WAL compaction 两个 SIGKILL 窗口 | 不是物理掉电或 torn-write；Authority/Raft 在所有 fsync 故障点仍未完成真实块层注入 |
| 17 | Native/Afero/FUSE/NBD 兼容 | 实现，证据部分 | Native+Afero+FUSE 的真实追加、CAS、窗口与导出回归；[NBD 协议/卷测试](../export/blk/server_test.go) | 当前环境未挂载真实 `/dev/nbd` 做端到端回归；NBD 不提供多主机共享块盘 fencing |
| 18 | 百万级真实基准 | 旧真实，当前待证 | `dca050b` 的[1M qualification](multiwriter-cap1m-dca050b-qualification.md)；新 sidecar cap1m 正在独立 disk4 运行 | 运行中结果不得预填；新 cap1m 的 report/summary/manifest/SHA 与全副作用尚待审查 |
| 19 | 多 Writer 扩展性数据 | 待证 | `49330dc` 已完成 harness smoke：全局测量窗口、inode sidecar 全局唯一、CAS 一 winner、Sync setup barrier | 正式 evidence 矩阵尚未产出；当前 c=1 只是分布式产品单 writer，不是旧单 Writer 二进制对照 |
| 20 | 测试环境可复现 | 真实，部分待补 | [实际环境](multiwriter-environment.md)、固定动态端口/隔离目录/所有权校验/清理规则；块层私有 mount namespace runner | 最终性能与块层报告的 kernel/boot、二进制 SHA、原始 artifact SHA 和设备清理终态尚待回填 |
| 21 | 文档与研发记忆 | 实现，待最终收敛 | 分层 `AGENTS.md`、`codemap/`、`.agents/note/{CURRENT,NEXT,ISSUES}.md`、各真实报告和原始 JSON | 当前工作树仍有文档改动待提交；最终签收前必须清除陈旧或运行中结论 |
| 22 | Git 历史清晰 | 真实 | 每个独立修复/验证有独立 commit；本轮 lease ratchet 为 `133eefe` | 最终干净 worktree、最新门禁和最终报告 commit 尚待完成 |
| 23 | 无已知严重数据一致性问题 | 不能签收 | 已有锁、fencing、CAS、候选校验和 fail-closed 修复 | ISSUES 仍记录旧 Writer/Afero 绕过、无在线 Array takeover、有界陈旧缓存、跨重启时钟等边界 |
| 24 | 未完成能力明确标记 | 真实 | 本矩阵与 [ISSUES](../.agents/note/ISSUES.md)逐项列出能力边界 | 最终仍需把新 cap1m、正式 evidence、块层最终复跑和兼容 smoke 的结果回填 |

## 最短收口顺序

1. 完成当前 cap1m，核对 sidecar 全局唯一、1M seed 后 c=32 lookup/stat 与 c=1 list、artifact SHA 和清理残留；从同一干净提交运行正式 `evidence`。
2. cap1m 与其他跨机/块层负载结束后，从干净提交运行 `verify-weighted-cluster.py --crosshost-multiwriter --yes`，只以 `report.success=true`、双 host PID/starttime/PGID、窗口/append/revoke/FenceAll 原始结果及 `cleanup.status=clean` 判定两机验收；命令和证据字段见[两机模式](multiwriter-crosshost-validation.md)。
3. cap1m 结束且无其他回环负载后，至少三次复跑 Native 块层 `fsync-error` 和 `drop-writes-crash-reset`，保留原始报告、SHA、kernel/boot ID 与空设备终态。
4. 用当前干净版本补压缩/去重、并发 Rename/Delete、RAID/EC 八布局和真实 NBD 的一次性功能 smoke；不把这些结果外推为物理故障或跨机性能。
5. 串行完成全仓 `go test ./...`、vet、race 目标和 `CGO_ENABLED=0` build，更新本矩阵、notes/codemap 后提交。
6. 对仍不能闭合的物理掉电、跨物理主机、旧 Writer/Array 互操作和严格跨重启 lease TTL，保留为真实阻塞或明确能力边界，不以单元测试或本地 loopback 替代。
