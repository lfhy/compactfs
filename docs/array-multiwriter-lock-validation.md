# Array 多 Writer 锁与真实文件回归

## 结论

`backend.Array` 的 `Put`、`PutImmutable`、`Delete` 和 `Repair` 以前只有实例内 stripe 锁。
两个独立 `Array` 实例可同时读取同一旧提交记录；`Repair` 随后无条件重写分片和提交记录，
即使 `Delete` 已成功复制 tombstone 并删除分片，也可能把对象复活。该行为不依赖具体 RAID
级别，因为所有级别共用同一逻辑对象提交记录；RAID/EC 分片本身是完整 representation，
不存在需要原地更新的共享 partial stripe 或 parity 扇区。

修复在所选组的主成员上，使用既有 `ImmutablePutter` 条件创建一个短生命周期对象锁：

```text
cpfs-array/v1/parts/<layout-sha256>/locks/<logical-key-sha256>
```

锁覆盖旧记录读取、分片上传、提交记录发布/复制、tombstone 和删除。另一个进程并发修改同一
逻辑对象时得到 `ErrArrayBusy`；同实例不同对象仍可并行。锁对象不进入逻辑 `List`，不改
superblock、阵列指纹、`CPFSAO01` 提交记录或既有卷格式。操作返回前删除锁。进程崩溃或锁
删除失败会留下 fail-closed 标记，这是有意的安全选择，不会自动猜测旧 writer 已死亡。

## 修复前真实失败

根因回归使用两个独立 `Array` 实例和真实 `Local` 目录。测试只在真实分片 `Put` 前设置调度
屏障，不模拟磁盘故障，也不替换 Local 的读写：

1. 写入一个已提交对象。
2. 启动 `Repair`，停在重写分片之前。
3. 另一个实例完成 `Delete`。
4. 放行 `Repair`；旧代码重写未删除记录并返回成功。
5. 随后 `Get` 重新读到对象。

修复前：

```text
$ CGO_ENABLED=0 GOWORK=off go test ./fs/backend \
    -run TestArrayConcurrentRepairDeleteDoesNotResurrect -count=1 -v
--- FAIL: TestArrayConcurrentRepairDeleteDoesNotResurrect
    concurrent repair resurrected a completed delete: <nil>
```

这不是 mock 后端结果：两个成员均为 `backend.NewLocal`，分片和提交记录均通过真实文件
创建、同步、重命名和删除。

## 修复后覆盖

同一测试对 RAID0、RAID1、RAID5、RAID6、RAID10、RAID50、RAID60 和通用 EC 分别建立独立
Local 成员。修复后 `Repair` 或并发 `Delete` 在争用处返回 `ErrArrayBusy`；完成后重新执行
Delete，最终 `Get` 必须为 `ErrNotFound`。

另有一个独立子进程测试：父进程持真实对象锁，子进程打开同一 Local 阵列执行可变 `Put`，
必须得到 `ErrArrayBusy`；父进程释放后，另一个子进程必须成功。原有同进程不可变竞争测试
仍要求恰好一个成功、其余为 `ErrExists`。

PUT/Delete 共用同一锁的另一个真实 Local 回归会在 `Put` 完成分片上传、阻塞主成员提交记录
发布时启动 `Delete`。修复后 `Delete` 必须得到 `ErrArrayBusy`；放行 `Put` 后必须读回完整
replacement。测试也接受“Delete 先完成”的分支，但那时最终读取必须是 `ErrNotFound`，不能留下
主成员非删除记录引用已删除分片的悬挂状态。

```text
$ CGO_ENABLED=0 GOWORK=off go test ./fs/backend -count=1
ok   github.com/lfhy/compactfs/fs/backend
```

覆盖继续包括既有失败上传重试、成员替换、损坏分片重建、tombstone 清理和所有布局的
Local/Memory 既有回归。

## Owner-safe release

此后的锁 acquisition 改由可选 `ImmutableOwnerStore.AcquireOwner` 生成唯一 owner marker。
`ReleaseOwner` 必须把 acquisition 返回的 opaque lease 带到删除边界：

- Memory 在同一对象锁内核对 acquisition 代次和 token；
- Linux Local 在 marker 所在对象目录的 `flock` 内创建、完整比较 32-byte token、删除并同步目录；
- S3 从 PutObject 响应绑定 ETag，再用 `DeleteObject.IfMatch` 条件删除；
- `Prefix` 透传 lease，Afero、非 Linux Local 和缺少此能力的自定义叶使 Array 变更
  fail closed，返回 `ErrArrayUnavailable`/`ErrNotSupported`。

真实回归先取得第一个 owner，人工删除旧 marker 后由第二个 owner 接管，再执行旧 lease 的
迟到 release。它必须返回 `ErrOwnerLost`，第二 owner marker 必须仍存在；随后第二 lease
可正常删除，再次 release 返回 `ErrNotFound`。Memory、Local 和 Prefix 都执行该矩阵。
Array 层另验证 `arrayMutationLock.release` 的同一行为，并保留父进程持锁、独立子进程得到
`ErrArrayBusy` 的真实多进程回归。Linux Local 还有一个真实子进程持目录 `flock` 的测试：
父进程的 `ReleaseOwner` 在子进程解锁前必须以 context deadline 结束，解锁后才成功删除，
证明比较与删除确实位于跨进程临界区。

```text
$ CGO_ENABLED=0 GOWORK=off go test ./fs/backend -count=1
ok   github.com/lfhy/compactfs/fs/backend

$ CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend \
    -run 'TestImmutableOwner|TestArrayMutation|TestS3Owner|TestOwnerDirectoryFlock' -count=5
ok   github.com/lfhy/compactfs/fs/backend
```

S3 分支仍只连接进程内签名兼容服务，尚未连接真实云 bucket。服务端若不执行 ETag
precondition，客户端无法事后区分“条件成功”和“忽略条件后成功”，因此兼容服务必须
由部署方验证该能力。

## Crash-leftover inspection and offline cleanup

新增可选的 `ImmutableOwnerMaintenance`，与 `ImmutableOwnerStore` 分开。`InspectOwner`
只接受本实现发布的 32-byte marker，返回完整 body 的 SHA-256 与长度，不返回 acquisition
token 或 `OwnerLease`。`RemoveOwnerIfUnchanged` 接受 inspection 返回的 opaque marker，
并在 acquire/release 同一串行化边界重读：key、fingerprint 或实现代次（Memory owner
sequence、S3 ETag）任一变化都返回 `ErrOwnerChanged`，替代 marker 保留。Memory 的普通
`Put` 使 owner generation 归零，诊断会返回 `ErrNotOwnerMarker`，条件清理不会把普通对象
当锁删除。Linux Local 先以 `O_PATH|O_NOFOLLOW` 确认普通文件，再以
`O_RDONLY|O_NOFOLLOW|O_NONBLOCK` 重开并复核 dev/inode/size，FIFO、设备、目录和路径替换
均无阻塞拒绝；比较和删除仍在目录 `flock` 内完成。S3 重新 GET 后使用与当前响应绑定的
`DeleteObject.IfMatch`；`Prefix` 只改写一次 key 并透传 opaque marker。

阵列入口为：

```bash
cpfs array lock inspect -c /data1/my-volume.toml --key 'chunks/...' --json
cpfs array lock remove -c /data1/my-volume.toml --key 'chunks/...' \
  --fingerprint '<lock inspect 输出的 SHA-256>' --yes
```

两条命令都取得 metadata writer lock，并要求已初始化 metadata、卷格式和匹配的阵列身份；
使用 `ArrayConfig.OpenExisting` 而不创建成员目录、spool 或 superblock。身份核验使用
`meta.OpenReadOnly`：缺失路径、外来目录或 native 不完整尾都拒绝，不创建目录/header/LOCK，
不截断 WAL；bbolt 原生只读，Pebble 先 `Peek` 再用只读 FS 抑制 `LOCK` 的创建/截断。
inspect 不改变 metadata 内容、mtime 或文件树。remove 先重新 inspect 并核对运维提供的公开
摘要，再执行 backend 条件删除。`--yes` 只表示运维已停止全部本地和分布式 writer，不是活性判断。

真实回归包括：独立子进程 `AcquireOwner` 后收到 `SIGKILL`，父进程 inspect、错误摘要拒绝、
精确摘要清理、随后另一个子进程成功 acquire；Local 子进程持有目录 flock 时 inspect/remove
都按 context deadline 拒绝；Memory + Local + Prefix 的 replacement、普通对象 ABA、错误
长度、symlink 与 FIFO 无阻塞负控；S3 本地签名服务验证 replacement、缺 ETag、412 与条件
DELETE；CLI 验证活动 metadata writer、stale fingerprint、metadata 缺失、缺失 format、
缺失/不匹配 identity 的 inspect 与 remove 拒绝、拒绝后 marker 完整指纹保留，以及只读
inspect。CLI 另有 native 崩溃尾端到端负控：inspect/remove 必须拒绝，WAL 尺寸、内容和
mtime 不变；把入口回退到可修复的 `meta.Open` 时该测试实际失败，避免只由 helper 单测掩盖。

### S3 capability probe

`array lock probe -c <config> --yes [--json]` 使用相同的 metadata writer lock、已有卷格式
和匹配阵列身份，调用 `Array.ProbeOwnerCleanup`。每个暴露 `OwnerCleanupProber` 的成员会在
`cpfs-array/v1/probes/owner-cleanup/` 下获得唯一 32-byte marker；探测要求：

1. 第二次 `AcquireOwner` 的 `If-None-Match:*` 必须返回 `ErrExists`；
2. 故意使用错误 ETag 的 `DeleteObject.IfMatch` 必须返回 412/`ErrOwnerChanged`，随后 GET 仍读到
   同一 body 与同一 ETag；
3. 使用当前 ETag 的条件清理必须成功，并再次 GET 返回 `ErrNotFound`。

服务端静默忽略任一条件、在失败 DELETE 后删除对象、返回缺失 ETag 或清理后对象仍存在时，
命令失败；明确观察到忽略条件时返回 `ErrOwnerConditionUnsupported`。成功和失败只输出成员
ID/index，不输出临时 key、marker token 或 ETag。临时 marker 失败时走同一条件删除路径，
不会退化为无条件删除未知对象。

本地签名服务回归同时覆盖正确实现、忽略 `If-None-Match`、忽略 `DeleteObject.IfMatch`
三种服务端，并验证 Prefix 下探测键只改写一次且没有残留临时对象；CLI 回归覆盖 `--yes`、
互斥参数和无可探测成员 fail closed。该测试仍是 loopback 签名服务，不证明真实云 bucket、
IAM policy、对象锁或厂商兼容层已经支持条件删除。

```text
$ CGO_ENABLED=0 GOWORK=off go test ./fs/backend ./fs/meta ./cmd/array -count=1
ok   github.com/lfhy/compactfs/fs/backend
ok   github.com/lfhy/compactfs/fs/meta
ok   github.com/lfhy/compactfs/cmd/array

$ CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend ./fs/meta ./cmd/array \
    -run 'TestImmutableOwner|TestArrayMutation|TestS3Owner|TestOwnerCrash|TestOwnerInspection|TestOwnerMaintenance|TestArrayLock|TestArrayConfigOpenExisting|TestReadBackendIdentity' -count=3
ok
```

## Afero 跨进程负控

`fs/backend/afero_crossprocess_test.go` 增加两个默认运行的负控：

- `TestAferoImmutablePublicationIsNotCrossProcessAtomic` 启动两个真实子进程，各自构造 `NewAfero(afero.NewOsFs(), sameRoot)`。测试 FS 在目标 key 的 Stat 前后各设一道屏障，保证双方都先观察到 NotFound 再发布。结果两边 `PutImmutable` 都返回 nil，最终对象只剩一份 payload，且没有 `.compactfs-put-*` 残留。这说明 Afero 的 Stat+Rename 不具备跨进程 create-if-absent 语义，实例内 mutex 不能外推为跨进程锁。
- `TestArrayRejectsAferoOwnerMembersWithoutMutation` 用两个真实 Afero 成员初始化 RAID1，随后 Put/PutImmutable/Delete/Repair 都必须返回 `ErrArrayUnavailable` 且 `errors.Is(err, ErrNotSupported)`；操作前后逐文件大小与 SHA-256 完全一致，只允许初始化时写入的 superblock。

这两项不证明旧二进制或 Afero 叶在混跑时安全，只固定“Afero 不能作为 Array 变更主成员”的 fail-closed 边界，并为后续真实旧 Writer 覆盖负控保留基线。

## 旧 Writer 覆盖负控

`scripts/verify-array-legacy-writer.sh` 从固定提交 `94f72f7671cfc6cba5199770877f5dc461120419`（首个 per-object marker 提交的父提交，元数据版本仍为 8）创建隔离 worktree，把 `fs/backend/testdata/array_legacy_writer/main.go` 复制进旧模块并从旧源码编译；helper 使用 `-ldflags -X main.buildRevision` 自报 revision，脚本同时核对 worktree HEAD 和二进制 SHA-256。

负控流程使用两个真实 Local 成员和 RAID1：旧 Writer 读取空 record 并上传分片后，在提交记录发布前停在 publication gate；HEAD Writer 完成同 key 的 `Put` 并读回新 payload；释放 gate 后旧 Writer 发布自己的 record，最终读取旧 payload。实测输出：

```text
legacy writer returned success and restored "payload-from-legacy-94f72f7" after the new writer acknowledged "payload-from-new-writer"
{"legacy_revision":"94f72f7671cfc6cba5199770877f5dc461120419","helper_sha256":"03a00d7731bfd3f50c3f967c05c876480f7e7c653fceef8b06aaf70a42d8dd83","result":"legacy-negative-control-passed"}
```

这不是安全保证，而是证明旧二进制没有互操作协议：它既不读也不检查 owner marker，没有 `ErrArrayBusy`、等待或版本协商。测试为 opt-in（需要 `CPFS_LEGACY_ARRAY_WRITER`），默认 skip；测试结束后逐成员比较提交记录，避免只靠 `Array.Get` 的 primary 读判定。

## 真实 CLI 活跃 owner 负控

`cmd/array/array_lock_process_test.go` 的 opt-in 测试 `TestArrayLockProcessCleanupDoesNotCheckOwnerLiveness` 需要 `CPFS_ARRAY_LOCK_BINARY` 指向已构建产品二进制。测试进程通过真实 Local `AcquireOwner` 持有 marker，独立 `compactfs array lock inspect --json` 读出指纹；用 64 个 `0` 的 fingerprint 执行 remove 必须失败并保留 marker；再用正确 fingerprint 加 `--yes` 删除成功，即使测试进程（owner）仍存活；之后 inspect 返回失败。该证据说明 `array lock remove` 只能作为停写后的维护操作，不能解释为活性探测、TTL 或在线旧 Writer fencing。

## Divergent live record fail closed

`TestArrayDivergentLiveRecordsFailClosed` 在真实 RAID1 状态机上先提交旧表示，再提交新表示，
随后把旧 Writer 的完整有效 live record 只写回主成员。两成员记录各自 checksum 有效，旧实现
会按成员顺序返回其中一份；修复后 `Get`、`Stat`、`Repair` 和覆盖写都在修改任何记录前返回
`ErrArrayUnavailable` + `ErrArrayRecordDivergence`，并复验两成员记录保持原字节。部分 tombstone
仍由 `TestArrayRepairConvergesPartialTombstone` 证明 tombstone 优先收敛，不会因本保护而无法
修复。

```text
$ CGO_ENABLED=0 GOWORK=off go test ./fs/backend -run \
    'TestArray(DivergentLiveRecordsFailClosed|RepairConvergesPartialTombstone|DeleteRetryCleansPartsAfterTombstone)$' \
    -count=1 -v
PASS
```

代价是每次读/Stat 需要读取所选成员的记录副本；记录上限 64 KiB，分片正文仍按原路径读取。
这是为了在没有 generation 的兼容格式上避免静默 Lost Update。后续引入版本化记录时应重新
评估该扫描。

`TestArrayDivergentLiveRecordsFromAnotherProcess` 进一步通过一个新的 Go 子进程继承两个真实
Local 成员目录，在主 Writer 已发布新 record 后把保存的旧 record 原始字节只写回主成员。
测试不只构造进程内故障：父进程重新打开 Array 后验证 `Get`、`Stat`、`Repair`、`Put`、
`PutImmutable` 和 `Delete` 全部在修改前 fail closed，并逐成员读取物理 record，确认旧/新
两份有效记录都保持原字节。该 helper 只是在停写后模拟一个忽略 owner marker 的旧 Writer 的
最后发布，不证明旧二进制能在运行中与新 Writer 安全互操作；恢复仍要求停止全部 Writer 后由
运维选择权威副本。

## 2026-11-23 CPFSAO01 记录顺序负控

本次在三个真实 Local 临时成员上通过普通 Array API 和故障注入构造混合记录：一份 part 保留的
tombstone、两份不同的 live record；再以六种成员顺序覆盖 Get，另覆盖 Stat、List、Repair、
Put/PutImmutable/Delete。不同 live record 以及不同 live 与 tombstone 并存不能证明先后，均必须
fail closed，且测试重新读取每个成员的完整 record 字节确认零改动。只有运维在隔离目录显式把同一
tombstone 代表原字节覆盖到全部 live 成员后，Repair 才可收敛；只覆盖其中一份仍会留下 tombstone
与不同 live 的歧义。该操作不是自动选择，也不声称 tombstone 比 live 更新。

第二个 fixture 从已确认 live 记录出发，在全部成员确认 Delete（tombstone）和随后重建后，仅向
指定 Local 成员回放旧 tombstone，验证 Get/Stat/Repair 拒绝并保留所有已确认 part。第三个 fixture
让其中一个成员的 commit record 读取失败，验证可见副本仍可降级读，但 Repair/Delete/Put/Immutable
在发布前均拒绝；成员恢复读取后，两个不同 representation 仍要求离线人工选择。

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/backend -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend \
  -run 'TestArray(MixedLiveDivergence|TombstoneDivergence)' -count=3
```

两项均通过；普通包测试 7.193s，目标 race 1.201s。此证据是真实 Local 文件与完整 SHA/part 检查的
进程内故障注入，不替代 `TestArrayDivergentLiveRecordsFromAnotherProcess` 的独立进程边界，也不
覆盖物理掉电、SIGKILL 中间发布窗口、真实跨节点网络或全部 RAID/EC 布局。CPFSAO01、part key、
superblock 和卷格式未改变；升级不需要磁盘迁移，但仍禁止旧二进制与新 Writer 并发修改。

## 边界

- 跨进程条件性依赖叶 backend 的真实条件创建与 owner-safe 删除语义。Linux Local 与 S3
  已实现；Afero 公开契约仍只保证单个适配器实例，非 Linux Local 和没有该可选能力的叶会
  让 Array 变更 fail closed。
- 旧二进制不读取该锁。升级后的多 Writer 阵列必须统一使用支持此锁和条件释放的版本；
  旧 Writer 与新 Writer 不得并发修改。
- crash、取消后释放失败或外部删除锁失败都 fail closed。当前没有 TTL、自动猜测遗留 owner
  或在线 takeover；恢复必须在停止所有本地和分布式 Writer 后使用精确 fingerprint 条件清理。
  工具的 metadata writer lock 只能排除同一路径上的本地 core/mount。
- owner-safe release 只阻止旧 owner 的迟到释放误删新 marker。人工在旧 owner 仍在执行时
  删除锁并让新 owner 接管，旧 owner 已开始的其他数据或记录写入不会因此自动回滚；这不是
  在线接管协议。
- 锁无法为 CPFSAO01 恢复 generation/epoch。`readRecord` 会比较全部可达选中成员的完整有效记录：
  只有 tombstone 与所有可观 live 记录的 representation 完全一致时，才作为部分 Delete 的中间态
  优先收敛；不同 live 记录、或 tombstone 与不同 live 记录并存，均返回 `ErrArrayUnavailable`
  包裹的 `ErrArrayRecordDivergence`。严格读取还要求每个选中成员的 record 可读可解析，避免未读
  成员隐藏已确认数据；Stat、Repair、Put/PutImmutable/Delete 遇此立即停止。这是 fail-closed，不是
  “自动选择最新副本”。恢复必须停止所有 Writer，由运维按可信备份/版本明确选择权威副本记录，
  再在隔离副本验证后统一发布；旧版本或历史分叉不得通过成员顺序静默裁决。
- 读取可并发；`Get` 在另一进程修改同一对象时可能返回暂时不可用，但不会把未完成 representation
  当成功数据返回。`Stat` 只做条件补齐，不做覆盖式提交。
- 仍未实现失败上传孤立分片的自动 GC、跨节点物理 GC、在线 reshape 或真实掉电/torn-write
  注入。S3 条件路径由本地签名服务测试，本次没有连接真实云 bucket；capability probe 只能
  证明被探测 endpoint 的条件语义，部署方仍需为目标云/兼容服务实际运行并保存结果。
