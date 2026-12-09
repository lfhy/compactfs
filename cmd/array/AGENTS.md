# cmd/array：阵列修复命令

2026-12-09 `array rebuild --rebuild-workers <1..32>` 暴露 `ArrayRebuildOptions.Workers`（默认1）；不改变写确认/Sync/卷格式。真实 RAID5 CLI 替换成员后 `--rebuild-workers 4` 完成17/17、failed=0并全读回，`--rebuild-workers 33` 被拒绝。验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/array -run TestArrayOnlineRebuildCLI -count=1` PASS。并行修复仍只是同宿主重建诊断，不是物理故障/性能资格。

继承[命令约定](../AGENTS.md)。
- 2026-12-09 `array rebuild --unavailable-member <id>` 接受可重复的显式不可用成员声明，写入 `ArrayRebuildOptions.UnavailableMembers`；只有这些成员会跳过 superblock/分片/record 写，未声明的任何错误仍 fail closed；`--status` 不能与该参数同用。v2 sidecar 保留 `pending_repairs`，成员恢复后同一 state-dir 无声明重跑会重访 pending。真实 RAID5 产品 CLI 替换成员为空目录：首次 complete、pending=9、全部读回；重跑后 pending=0、unavailable 为空、读回一致（0.148s）。见[记录](../../docs/array-tolerant-rebuild-20261209.md)。

- 2026-12-08 `array rebuild` 是在线对象重建入口：只打开阵列 backend，不打开 metadata、不取 metadata writer lock；`--state-dir` 必须显式提供且不得与任何本地成员目录重叠；`--status` 只读 sidecar，`--restart` 才重扫已完成状态，`--json` 输出状态。每个对象仍走原 `Repair`/owner marker，与活动 writer 的竞争按 `ErrArrayBusy` 有界重试后停在游标；进度由 `fs/backend` 的 v1 sidecar 持久化。测试 `TestArrayOnlineRebuildCLI` 在服务侧 storage 保持打开时替换 raid5 成员、完成 17/17 重建、读回全部对象并继续写入新对象；`TestArrayRebuildSIGKILLResumesFromDurableCursor` 在真实子进程观察到已 fsync 游标后 `SIGKILL`，断言下一次运行在该对象 owner marker 上 fail closed（不偷锁、无 TTL），经 `lock inspect/remove --fingerprint` 条件清理后从游标恢复至 162/162，重做窗口为 `total - killed.processed`。物理热插拔、torn write、跨机/掉电 OPEN。见[记录](../../docs/array-background-rebuild-20261208.md)。
- 2026-11-22 真实 CLI 负控：`TestArrayLockProcessCleanupDoesNotCheckOwnerLiveness` 为 opt-in（`CPFS_ARRAY_LOCK_BINARY` 指向已构建产品二进制）。测试进程持有 owner marker，独立 `compactfs array lock inspect` 读出指纹；错误指纹 remove 必须失败且 marker 保留；正确指纹 remove 在 owner 仍存活时成功，随后 inspect 无可读 marker。该测试证明 CLI 是停写后的离线维护入口，不是活性探测或在线 fencing。

array repair --all/--key 在原配置校验后取得 metadata writer 锁，只打开 backend，不创建 core 或 codec worker。已有 DB 校验持久布局；DB 丢失可先修对象后 rebuild。失败报告已完成数量，不把部分修复当成功。

array lock inspect/remove 是停写后的精确残留 owner-lock 控制面。两者都先取得同一 metadata writer 锁，因此活动本地 core/mount 会拒绝执行；必须存在已初始化 metadata、有效卷格式和匹配的 array backend identity，并使用 `ArrayConfig.OpenExisting`，不创建成员目录、spool 或 superblock。身份核验必须经 `meta.OpenReadOnly`：缺失路径、外来目录或 native 崩溃尾都拒绝，不初始化 metadata/LOCK/header，也不修复 WAL 尾；该只读保证依赖已持有的 metadata writer lock，其他机器 writer 仍须显式停写。inspect 只读并输出逻辑 key、物理 lock key、主成员身份、marker SHA-256 与长度；remove 还要求 `--fingerprint` 和显式 `--yes`，先重新 inspect 并比较公开摘要，再交给 backend 的 opaque marker 条件删除。变化、缺失、非 32-byte/非 owner 对象（含 FIFO 等特殊文件）或不支持能力都 fail closed。命令不能判断 owner 是否存活，也不是在线 takeover/fencing。

array lock probe 是显式的 S3 兼容性 preflight，使用同一 metadata writer lock、已有卷格式和匹配阵列身份。它在每个暴露 `OwnerCleanupProber` 的成员下写入唯一临时 32-byte marker，验证 `If-None-Match:*` 排他、错误 ETag 的 `DeleteObject.IfMatch` 被拒且保留对象、正确 ETag 条件清理成功；任何静默忽略、缺 ETag 或异常结果都失败。命令要求 `--yes`，只输出成员 ID/index，不输出 key/token/ETag；不得把本地签名服务或模拟测试说成真实云 bucket 已验收。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/array`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。残留锁测试须覆盖活动 metadata writer 拒绝、inspect/remove 对缺失 format、缺失或不匹配 identity 的拒绝、inspect 不改 metadata、stale fingerprint 保留 marker、精确 fingerprint 删除，以及 metadata 缺失时零 backend 初始化；CLI 还须对 native 崩溃尾做端到端负控并断言 WAL 尺寸/mtime/内容不变，把入口临时回退到 `meta.Open` 时必须失败；probe 须覆盖 `--yes`/冲突参数拒绝和无可探测成员 fail closed。
