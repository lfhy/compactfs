# RAID/EC 在线后台重建状态机（2026-12-08）

事实源：`fs/backend/array_rebuild.go`、`cmd/array/array_command.go`、当前测试。
本文只记录本轮同宿主证据；物理热插拔、掉电、torn write、跨机仍 OPEN。

## 1. 为什么不是把前台 Repair 改个名字

`Array.Repair` 只重建一个逻辑对象，并要求调用方逐个枚举 key。本轮新增的是：

- 有版本的外部进度 sidecar（v1），记录 `idle/rebuilding/complete/failed`、
  当前游标、总数、已处理、本轮重写数与最后错误；
- 从任意可达成员的 `objects/` 记录并集枚举 key，因此空替换成员不需要先有
  superblock；
- 每个 key 仍走原 `Repair`（原 mutation lock、owner marker、降级读、校验和、
  重编码与逐成员分片发布），没有第二条修复路径；
- 每个成功 key 后原子发布进度；重启/取消后从游标继续，同一 key 重做是幂等的；
- 失败停在最后一个成功游标，不会把未修复对象跳过；
- `complete` 默认直接返回，只有显式 `Restart` 才重新全量扫描；
- RAID0 成员缺失时直接 `ErrArrayUnavailable`，因为丢失成员上的 key 无法从冗余发现。

进度文件固定为 `compactfs-array-rebuild-state` v1，位于**操作员显式提供的
state directory**，文件名由 `array-v1:<fingerprint>` 的 SHA-256 前缀生成。
它不属于 CPFSAO01 record、superblock 或 part 命名空间，因此卷格式、对象格式、
superblock 和现有读写路径都没有变化。未知 format/version、外来 array identity
或 layout 一律 fail closed。

## 2. 写入门禁与在线窗口

写路径没有放宽：选中一个没有 superblock 的替换成员时，`Put`/`PutImmutable`
仍返回 `ErrArrayUnavailable`，任何成员都不得发布 record。重建第一次为该组
`Repair` 一个对象时会按原 `initializeMember` 重建 superblock 与全部分片；
此后同一组的新写入正常包含该成员。未选中该成员的条纹在整个窗口内继续写入。

`RunRebuild` 不持有 metadata writer lock，只打开阵列成员，并按对象竞争原
owner marker/mutation lock。因此它可以在服务进程继续读写时由独立维护进程运行；
它与活动 writer 冲突时重试有限的 `ErrArrayBusy`，仍冲突则停在游标等待下次重试。
它不打开、不修复 metadata 数据库；metadata 丢失仍走原 `array repair`/backup
rebuild 路径。

CLI：

```bash
cpfs array rebuild -c volume.toml --state-dir /srv/.../array-rebuild \
  [--status] [--restart] [--json] [--timeout 1h]
```

`--state-dir` 必填，且不能与任何 local member 目录重叠；重叠会在打开 backend
之前拒绝。`--status` 只读进度，不创建目录或扫描对象。`rebuild` 不接受
`--key/--prefix/--all/--fingerprint/--yes`，避免与离线修复语义混淆。

同一 state dir 上同时只允许一个重建进程：`RunRebuild` 在进度文件旁持有
`utils.LockState` 的非阻塞文件锁（无 TTL；进程退出/崩溃由内核释放），第二个
并发调用直接 fail closed（`already in use`）。这把锁只串行化维护进程，不替代
per-object owner marker，也不是分布式 writer fence。

## 3. 实测

`fs/backend`：

- `TestArrayBackgroundRebuildRestoresReplacedMember`：raid1/5/6/10/50/60/ec，
  每个布局 12 个对象（0/1/4097/64 KiB+3 字节轮换），在线替换一个成员为空
  memory，重建后全对象读回，逐成员分片 SHA-256 等于 record，替换成员
  superblock 恢复；再次调用不重扫。
- `TestArrayRebuildResumesFromDurableCursor`：取消后持久游标非空且未完成；
  第二次从未处理的 key 继续并完成。
- `TestArrayRebuildRejectsForeignOrUnknownState`：外来 array identity 与
  version=2 都在读取/执行前拒绝。
- `TestArrayRebuildRejectsRaid0MissingMember`：raid0 空成员直接
  `ErrArrayUnavailable`。
- `TestArrayRebuildRejectsConcurrentRunner`：同一 state dir 已持有维护锁时，
  另一 `RunRebuild` 在扫描前 fail closed。
- `TestArrayRebuildRepairsCorruptPartWithAllMembersOnline`：RAID5 一个成员分片
  被覆盖为错误字节，重建后读回与逐成员摘要恢复。
- `TestArrayRebuildLetsIndependentWritesProceed`：RAID50 空成员期间阻塞重建，
  不选中该成员的条纹写入成功；选中它的写入仍 fail closed；重建完成后同一
  写入成功并读回。

结果：focused normal PASS 0.52s，`-count=3` 1.46s，focused race 2.15s。

`cmd/array`：

- `TestArrayOnlineRebuildCLI`：真实 TOML raid5 卷，服务侧 storage 保持打开，
  写入 16 个对象，操作员式整目录 rename 换空成员，CLI `array rebuild
  --state-dir` 完成 17/17（含一个 metadata backup 对象），`--status` 可读，
  服务侧读回全部对象并在重建后继续写入新对象；state dir 指向成员目录时拒绝。

结果：focused normal `-count=3` PASS 0.66s，focused race 1.36s；真实
`fs/backend` 与 `cmd/array` 整包 normal PASS 7.99s / 0.46s。

## 4. SIGKILL 真实子进程回归

`cmd/array/array_rebuild_sigkill_linux_test.go`（linux）启动第二个测试进程执行
真实 `array rebuild`，在观察到一个已 fsync 的 `processed >= 1` 游标后向该进程
发送 `SIGKILL`，并断言退出状态确实是 `Signaled/SIGKILL`。被终止的进程通常在
Repair 持有一个 per-object owner marker 时死亡；下一次重建必须在该对象上
`ErrArrayBusy` 失败、游标停在上一个成功对象，而不是偷锁或引入 TTL。随后测试
走产品 CLI `array lock inspect --json` 读取精确指纹、`array lock remove
--fingerprint ... --yes` 条件删除该 marker，再恢复重建至 `complete`。

实测（RAID5、160 个 32 KiB 对象加一个 metadata backup 对象，共 162 key）：

- kill 时 `state=rebuilding`、`processed=1`、`repaired=1`，对象为
  `chunks/sigkill-rebuild-000`；
- 第一次恢复 `state=failed`，`cursor` 保持 `...-000`，`last_error` 精确指出
  `chunks/sigkill-rebuild-001` 上的 owner marker；条件删除后恢复完成
  162/162、`repaired=161`、`failed=0`；
- 最终 `started_at` 与 kill 前一致（同一 run identity）；重做数量等于
  `total - killed.processed`（界内最多再多一个在途对象）；全部对象经重新打开
  的服务侧 storage 读回逐字节一致；
- focused normal 1.88s、`-count=3` 5.58s PASS。

该用例证明的是同宿主真实子进程 kill 与持久游标/owner marker 的 fail-closed
语义，不是掉电、torn write 或跨机结论。

## 5. 仍未闭合

- 物理热插拔、真实 torn write、重建期间成员再次掉线/换新；
- 部分分片已上传后的失败回滚、降级写（当前仍 fail closed）；
- 跨物理机与正式性能；本轮只是同宿主、同进程（cmd 测试）或库级并发证据。
