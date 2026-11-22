# 当前阶段

- 起始提交：`51f9b7ef53760b3cb5331f4181d4174a4cdd8df9`，工作区初始干净；当前笔记所在提交：`git log -1 --oneline -- .agents/note`。
- 阶段 1：已完成面向 multi-writer 的[源码审查](../../docs/multiwriter-audit.md)，已在当前机器重跑基础集群回归。环境和命令见[验证环境](../../docs/multiwriter-environment.md)。
- 严格模式保留 Meta/placement 同一加权 Raft 日志；数据由独立 Data 持久化 RF3。已有上传计划按 handle/session 和 inode 失效，最终提交仍由 authority 门禁和 inode CAS 约束。计划没有持久 writer lease 记录。
- 现有空间、inode、引用和版本不另开元数据库；chunk/CDC/压缩/去重沿用不可变对象。RF3 与 Local/S3 阵列是两个不同保护层。
- 默认严格客户端验证权威读取；显式缓存允许陈旧视图。已获持久成功的分布式写入经过 RF3 和 Meta 提交；本地缓存接受不是相同确认级别。

- 阶段 4：上一提交 `fdbe6b0` 固化审查基线；本步向 Native/Afero 接入原子追加。Meta 只选 EOF，不提前增长长度；全部 immutable RF3 receipts 后一次 inode CAS，metadata callback 复核计划期限。无额外磁盘格式；旧服务不存在此可选能力。
- 真实两 writer、direct/代理双路和 Meta 强杀重开见[追加验证](../../docs/multiwriter-append-validation.md)。

- 上一步 `b18b684` 实现 Native/Afero 原子追加；本步把远端 FUSE 当前 WRITE flags 接入同一路径，F_SETFL 生效。旧版双挂载丢一半记录，修复版全部可读且 Meta 强杀重启后保持，详见[FUSE 对照](../../docs/multiwriter-fuse-append-validation.md)。

- 上一步 `f6c0f23` 接通远端 FUSE append。本步[三进程严格组验证](../../docs/multiwriter-quorum-validation.md)覆盖真实 TCP 分区、无多数、选主、Meta 强杀和空盘恢复、仅 WAL 丢失、Data 强杀补副本。
- 本机另外运行原版 `verify-arrays.py`：single/RAID0/1/5/6/10/50/60/EC 九种真实布局均通过；冗余布局验证失盘读取、修复和仅靠后端快照重建 Meta，原始报告 `/data1/cpfs-multiwriter-Racp62/arrays-basic/result.json`。该 runner 串行使用独占卷，不证明跨进程可变阵列安全。
- 上一步 `fbb6430` 验证三 Meta 严格组。本步缩小已存在范围内的写冲突边界；双 writer 在同一 inode 的不同窗口同时到达 RF3 PUT，与旧版只有一路的负控形成对照。完整数据在 Meta 重开后保持；详见[同文件写入验证](../../docs/multiwriter-window-validation.md)。
- 上一步 `ef951d0` 合并同 inode 独立窗口。本步加入元数据事务 admission 基础：严格 `replica.Engine` 在 Authority prepare 内执行外部检查，非严格引擎拒绝带检查的外部提交。下一步把 Raft 持久 writer lease 接到该边界。
- 提交 `1b86227` 把 `writer-lease` domain 接入同一加权 Authority：direct 写计划在 Data 上传前持久 Acquire，提交在 admission 中验证 token；新激活先 FenceAll 再开放文件服务。旧 writer 的同门禁提交拒绝、旧映射不变、新 token 可提交及完整/单空间恢复均已验证。
- 本步在可选 `volume.writer_renew` 握手下加入 `direct.renew`：计划返回 lease epoch/fence 与到期半程时间；客户端在跨窗口上传及最终提交前刷新，Meta 校验 handle/session/文件、精确 epoch/fence，先持久 Renew，再更新本地期限和窗口读取 STS。旧 epoch、伪造 fence 返回 ESTALE；关闭句柄继续按最新 epoch Release。协议测试覆盖慢计划续租、STS 期限前移、客户端安装新计划和能力降级拒绝；三进程暂停/迟到提交仍未执行。
- 本步加入 admin-only `writerlease.revoke|fence|list` 控制 RPC。精确撤销核对 ID/epoch/可选 fence；选择器覆盖 namespace/inode/writer/session/handle/range，并在单个 Authority prepare 内完成选择与撤销。product Fence 必须携带 list 的 generation。revoke 使用 version 2 事件并完整携带 targets；新 reader 兼容 v1 acquire/renew/release/fence，未知版本/操作 fail closed。真实 HMAC RPC、并发 Renew、WAL 重开及撤销后 external commit 拒绝已覆盖。

- 基线 `df5e138` 后完成真实三进程 paused-writer 回归：独立 writer 在首个 Data PUT 前持 durable lease/STS 并 `SIGSTOP`；admin 精确撤销后恢复，`direct.commit` 明确返回 ESTALE，旧 2 MiB 文件逐字节不变。第二个 writer 跨旧 leader 双向 Raft 分区，新 leader `FenceAll` 后 fence 1→2、旧 lease 消失；新 writer 窗口提交，恢复旧 writer 失败且旧窗口不变，后续 Meta 强杀/重开、authority-only 丢失和 RF3 修复后仍保持。详见[暂停 writer 验证](../../docs/multiwriter-delayed-writer-validation.md)。
- 本步同时修正 `direct.commit` admission 错误分类：经 `leaseError` 映射，撤销后的 RPC 返回 ESTALE 而非 EIO；新增 `TestDirectLeaseAdmissionKeepsStaleErrno`。原始报告留在仓库外 `/data1/cpfs-delayed-writer-yKFEdv/report.json`，产品 SHA256 `472777de9ce40d608513ef61963af817ffbc587e4d3d7daa9b66d6adff3a9066`。
- 在提交 `0520ed3` 后修复 `direct.renew` 的客户端 epoch 假设：writerlease `Epoch` 是 domain 全局事件序号，服务端续租成功时可能因其他 Writer 的 Acquire/Release/Renew/Revoke 而跳跃。客户端现要求同一 lease ID、fence 精确不变、epoch 严格前进且新期限有效，不再要求旧值 `+1`；协议测试先让另一 Writer Acquire/Release 推进两步，再验证续租结果被接受。
- 提交 `c4c0c42` 后收紧 admin exact revoke：认证 RPC 现在拒绝缺少或为零的 fence，只接受 `{id, epoch, fence}` 完整三元组；Manager 仍在 Authority prepare 内再次核对当前 lease 的 ID/epoch、目标 fence 和实时代理 fence。真实三进程 runner 已传入 list 的 fence 重跑，`report.json` 为 `/data1/cpfs-exact-fence-Ujjj8i/report.json`，`success=true`、10 项检查，产品 SHA256 `ab4982ed1458f6b595587ff9a516ac5886a3974ee6a5e32a02b4e4907a7c0988`。
- 本步新增 `cpfs server writerlease list|revoke|fence`。CLI 使用 `-c` 应用 TOML、`--cluster-config` admin JSON，复用 `cluster.LoadConfig`、`ControlEndpoint`、`DialRPC` 和 writerlease wire 类型；exact revoke 强制非零完整三元组，selector 支持 namespace/inode/writer/session/handle/range，file/range 要求非空 namespace ID。`ListRequest` 从私有类型提升为 CLI/handler 共用 schema；测试使用真实 HMAC RPC server、admin/client 身份、exact/selector/fence payload 和 stale 错误回归。
- 本步在提交 `0e09320`（writerlease mismatched fence RPC 回归）之后补上 `writer_renew_objects` 的真实三进程证明：新增独立 `scripts/verify-renewed-writer.go` 和 runner 屏障，在 unique 1 MiB `direct.prepare` 后经认证 `direct.renew_object` 把持久 lease epoch 从 6 推进到 7、fence 保持 1，ObjectID/Ref、三节点/incarnation、UploadID/AttemptID 逐项不变，三张 STS 指纹全部更新；随后只用新票据完成三个 durable Data PUT、publish，并在 commit 前用普通 SDK 确认 inode 仍读旧正文，commit 后读回新正文。原始报告 `/data1/cpfs-renewed-UfI09I/report.json` 为 `success=true`、11 项检查，产品 SHA256 `06cc25461d0deb8a4eb6d0ccce9a3f3d8a2a37d3a48a7a9424a6d8cc34258c3a`；详见[重签验证](../../docs/multiwriter-renew-object-validation.md)。runner 本次只执行 proxy 路由；PUT 失败后的自动重签重试、上传 heartbeat 和已准入慢 PUT 的跨 leader 物理 GC 仍未实现。
- 提交 `4acb211` 固化上一项真实重签回归。本步在 `utils/raft` 加入本机 applied snapshot 基础：`CreateSnapshot` 与 Apply 串行捕获 opaque payload，记录 generation/index/term/commit/applied/config hash/长度/XXH3；临时文件校验、fsync、原子 rename、目录 sync 后才在 bbolt 持久 anchor。恢复先调用 `RestoreSnapshot`，再从保留 WAL 的 `S+1` 重放，snapshot 不投票、不授权读且不参与 ACK。`TestRaftSnapshot*` 覆盖 applied 边界、tail 恰好一次、坏 payload/尾随字节/旧 generation/anchor 缺失/restore 失败/capture 失败不发布，普通与 race 均通过；详见[snapshot 验证](../../docs/raft-snapshot-validation.md)。WAL 仍完整保留，尚无 InstallSnapshot、压缩、成员变更或 Authority opaque payload 接入。
- 本步为 Authority snapshot 准备 writerlease 完整 domain 镜像：新增 `SnapshotState`/`RestoreSnapshotState`，同一读锁捕获 lease、绝对期限、fence、domain epoch 和 applied Authority 序号。Restore 只接受 fresh manager，并拒绝版本、容量、owner/range、lease fence/epoch、冲突及 watermark 关系错误；真实加权 Raft 测试先 Fence/Acquire/Renew/精确 Revoke，关闭重开 inactive 状态机后恢复，撤销和旧 epoch token 仍 stale、活动绝对期限不变、重复恢复拒绝。Authority 全局 payload、namespace/placement native 镜像与生产 `RestoreSnapshot` 仍未接通，WAL 不能裁剪。
