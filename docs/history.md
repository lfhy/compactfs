# 文件历史版本

历史版本复用 compactfs 的不可变 chunk：记录文件的属性、原路径、base chunk 引用与可选写入增量，数据对象继续按内容去重。设计参考了 ContextFS 的不可变对象、checkpoint 和回滚时隔离旧句柄的思路；不引入其 C++ 实现、分支进程或整棵目录树复制。

## 元数据与持久化

`fs/meta/history.go` 提供 `RecordHistory`、`HistoryVersion`、`ListHistory`、`PruneHistory`、`WalkHistory`。记录和 inode/路径索引使用现有 bbolt/Pebble 引擎，独立二进制格式带 SHA-256 校验；追加、索引和保留策略在同一事务完成，再显式同步。历史只接受 backend 引用，拒绝本地 staged 引用。元数据层调用方必须在修改前完成旧内容上传，记录失败时停止修改。

`HistoryVersion` 表示操作前的状态，包含 operation、label、原始绝对路径、时间和写入范围；一次失败的修改也可能留下其操作前版本。`Namespace.RestoreEntry` 将完整版本原子发布为新 inode，防止旧 inode 的句柄直接覆盖恢复对象。替换目标需要调用方事先停止相关导出并处理配额、缓存及目标历史；不能将此低层接口直接当成在线 FUSE 回滚。

Unix 路径 socket/FIFO 的历史仅保存类型、路径和属性，size 为零且没有 chunk 或数据 patch；属性修改、删除、重命名及 checkpoint 沿用同一历史与离线恢复流程。恢复节点不会恢复监听状态、已有连接或 FIFO 缓冲，也不将 IPC 消息写入历史。

硬链接共享 inode 历史；自动写入、属性变更与按 inode 的 `CheckpointFile` 使用当时的 canonical 路径，
不会为每个别名各生成一份写前记录。按 inode 查询可查看这些共享版本，按路径查询只匹配记录保存的路径。
`Unlink` / `RenameEntry` 保存实际所选名字的前镜像，目录 `CheckpointTree` 按遍历到的每个名字记录；
单文件 checkpoint 最终仍按 inode 记录。历史版本不保存完整链接表，恢复文件时只给选定路径发布新 inode，
其他别名继续引用原 inode；递归按时间恢复也不重建硬链接组。需要完整保留链接关系时使用元数据备份/重建。

默认保留每 inode 64 个版本、7 天、全卷 256 MiB 的序列化记录。记录容量不包括索引/数据库页开销，也不限制旧 chunk 实际占用。追加时清理涉及 inode 的超额版本，并执行全局时间/记录容量清理；显式 prune 执行全局时间/容量清理。容量无法保存本次操作的完整版本时拒绝操作，不静默跳过历史。清理记录不删除共享 backend 对象；引用计数式 backend GC 尚未实现。

历史记录不进入 Namespace 的全量 RAM 索引。列表支持 inode 或历史路径索引及游标分页，删除后仍能按原路径查询。元数据 export/import/migrate、backup/rebuild 保留历史 bucket；备份检查和恢复依赖检查包含仅被历史引用的对象，丢失这些对象会拒绝恢复。备份的保留周期和文件历史的保留周期彼此独立。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/meta`，覆盖两种生产引擎、保留/容量事务回滚、删除后迁移备份恢复、损坏校验及新 inode 原子恢复。

## 共享 Go 选项与 API

```go
storage, err := core.New(config,
    option.WithHistory(option.HistoryConfig{Mode: "journal", MaxVersions: 64, JournalBytes: 64 << 20, JournalCodec: "minlz"}),
)
// err 必须检查。之后可以选择任意导出：
// compactafero.New(storage)、compactfuse.Mount(storage, ...)、blk.Open(ctx, ...)。
versions, err := storage.HistoryVersions(ctx, meta.HistoryQuery{Path: "/notes.txt", Limit: 100})
checkpoint, err := storage.CheckpointFile(ctx, inode, "before editing")
// 停止导出并关闭全部句柄后：
restored, err := storage.RestoreVersion(ctx, checkpoint.ID, parent, "notes.txt", true)
// 或按时间选择目录及子文件的各自镜像；先用 DryRun 预览：
result, err := storage.RestoreHistory(ctx, core.HistoryRestoreOptions{
    Path: "/projects", At: cutoff, Recursive: true,
    Replace: true, DryRun: true,
})
// cutoff 是有明确定义时区的 time.Time；错误时也检查 result.Completed。
```

自动历史默认关闭。开启后记录实际到达共享 core 的每个非空 Write/WriteAt，以及 SetAttr/Truncate、Remove、替换 Rename、Discard/TRIM 前的状态；第一次写入的 preimage 是空文件。内核或应用可能合并多次 write，因此这里不等同于每次应用系统调用都对应一条历史。显式 checkpoint 保存当前状态，可标注 label。

开启时，同 inode 的修改串行，重命名/恢复与所有被保护修改互斥。提供两种明确的写入确认边界：

| 模式 | Write 成功 | 本地 fsync | backend sync / 备份 |
| --- | --- | --- | --- |
| `backend`（兼容默认值） | preimage、当前内容均已上传并同步 metadata | 已满足 | 已满足 |
| `journal`（高吞吐，需要 Staging） | 新数据及写前属性已追加本地增量日志；当前内容继续按窗口聚合 | 日志、raw 和 metadata 持久，可本机恢复 | 打包增量上传，历史版本与 epoch 原子提交；之后回收日志 |

使用 `go test -race -count=3 ./fs/core -run '^TestJournalPreservesLocalAndBackendSyncBoundaries$'` 复核同步顺序。
本地同步的限时和后端编码器进入阻塞后的观察窗口独立。后端必须能取消，解除编码阻塞后重新同步并回读成功。
测试使用受控时钟，50 毫秒观察窗口不承诺实际磁盘的最大延迟，真实落盘耗时需要另测。

journal 遵循普通 buffered I/O：未 fsync 的 Write 不承诺断电持久，每 50 ms 尝试同步一次日志；SIGKILL 后完整日志记录会被回放。应用需要可靠确认时调用文件 Sync/fsync，要求远端确认则选择 backend sync。`WithSyncBackend(true)`、NBD FUA/FLUSH 的更强要求仍生效，不能借历史模式降低它们。

每个日志 epoch 默认最多 64 MiB（按编码前数据和记录头计量，压缩后仍不扩大预算），独立于 raw cache 额度，并限制 256 次写、256 个 inode、约 16 MiB 临时版本编码估算（同时受记录容量上限约束）。达到任一界限、空闲超过 1 秒、显式 backend sync、查询历史、备份或关闭时建立 checkpoint：排空当前窗口一次；整个 epoch 纯追加的 inode 经过原文校验后直接复用最终 backend 窗口，避免不对齐导致重复压缩；有覆盖的 inode 将增量按 chunk-size 打包（继续使用所选 gzip/FPGA/CDC 和去重）。相邻同对象范围合并，提交独立可恢复版本及 epoch，然后原子换新日志。checkpoint 暂时阻塞历史写入，backend 慢时施加有界反压；没有无限队列。日志 CRC32C 验证完整记录，只有不完整尾帧可丢弃。

本地日志默认使用现有纯 Go MinLZ SuperFast block，仅在变小时采用，不能压缩则写 raw；这一小步在 Write 内完成以减少复制到内核和 SSD 的字节，backend 仍按选择的 gzip/FPGA 等算法异步压缩。`--history-journal-codec raw` 可关闭；它不改变卷和 chunk 的算法。CRC32C 校验实际日志帧，解码先检查原文长度及预算，编码/解码缓冲有界复用。

`compactfs stat /mnt/docs --json` 的 `history` 显示物理/原文日志用量、预算、待提交写数、编码缓冲和 checkpoint 次数；后台错误进入 `log`。

epoch 的 base 必须已在 backend；首次写已有脏文件时会先排空一次。单次请求或 base manifest 大于日志预算时回退严格 backend 写，不静默跳过历史。截断、删除、改名、TRIM 等破坏性操作先处理日志，再沿用严格 preimage 路径。默认关闭时不获取历史锁、不追加记录、不改变异步尾块聚合。

恢复校验所有历史 backend 对象存在且长度正确，然后将完整文件版本原子发布为新 inode；读取仍执行原有内容校验。替换前保存目标的 restore-replace 版本，逻辑配额仍检查当前卷，历史内容不计入逻辑 quota。替换硬链接的一条路径时，原 inode 只有失去最后链接才释放用量；递归恢复预检按逐项执行时的剩余链接数计算配额，不能重复减去同一 inode。替换/恢复不是在线缓存失效协议：调用方必须停止 FUSE/Afero/NBD 和所有句柄；CLI 使用离线存储锁。单个目录版本仅代表目录自身；时间命令可递归选择子项的独立版本，不提供整卷事务撤销。

NBD 使用 `/.blk/<volume>` 文件的版本。恢复 provenance 与新 inode 同一事务发布，blk 通过原始 inode 校验不可变卷几何，备份和双引擎迁移保留这些扩展记录。恢复期间必须先停止 NBD，guest 应卸载或冻结文件系统后创建 checkpoint，逐次块写历史不保证 guest 应用事务一致。

直接调用 Namespace/Engine 的低层编辑不经过自动历史；创建本身不记录版本，根目录属性不保存版本。关闭 WithHistory 后可继续查询旧版本，再显式启用后可 checkpoint/restore。

## CLI 和 setup

`-c/--config` 可省略，以下命令默认创建或读取 `~/.compactfs/config.toml`。`cpfs config path` 可查看实际路径；其他卷在创建、挂载和每次维护时使用 `-c /path/to/volume.toml`。

新卷交互引导会询问是否记录历史，默认 false。非交互：

```bash
compactfs new --yes --root /data1/docs-state \
  --mountpoint /mnt/docs --history --history-mode journal --history-max-versions 64
compactfs mount
```

现有卷也可在下一次 mount/blk 启动时加 `--history`，或保存：

```toml
[storage.history]
enabled = true
mode = "journal"                  # backend 为逐次远端确认
journal_bytes = "64MiB"           # 独立本地日志原文额度
journal_codec = "minlz"           # 本地日志轻量编码；raw 可关闭
max_versions = 64
max_age = "168h"
max_bytes = "256MiB"
```

块模式使用 `[block.storage.history]`，同样支持全部 `--history*` 标量参数。CLI 参数优先于 TOML；`--history=false` 仅关闭未来记录，已有版本保留。`config set --key storage.history.enabled --value true` 也可修改配置，下次启动生效。默认 nil/false 保持原异步路径。

所有 history 命令先取得元数据 writer 锁，活动挂载/块服务会拒绝访问。先卸载/停止并等 daemon 释放锁，再操作：

```bash
fusermount3 -u /mnt/docs
compactfs history list /notes.txt
# 目录默认递归，包含子目录、子文件和已删除路径
compactfs history list /projects
compactfs history versions /projects --after 20 --limit 100
compactfs history list /projects --recursive=false
compactfs history list --inode 123 --after 20 --limit 100 --json
compactfs history show /notes.txt --version 42 --json
compactfs history rollback /notes.txt --version 42 --replace
compactfs history checkpoint --path /notes.txt --label before-edit
compactfs history restore --version 42
# 原路径仍存在时，显式允许替换；也可另存而不替换
compactfs history restore --version 42 --replace
compactfs history restore --version 42 --to /recovered/notes.txt --parents
compactfs history status
compactfs history prune
compactfs mount
```

路径是卷内绝对路径，例如挂载点 /mnt/docs 下的 projects 对应 /projects；不是宿主目录路径。位置路径和 --path 等价，每次只接受一个路径。文件查询自身；目录默认包含所有后代，不要求目录仍然存在。--recursive=false 只查询指定路径，/ 查询全卷历史；/projects 不会匹配 /projects-old。versions 是 list 的别名。show/rollback 指定路径时必须与版本原路径一致，另存使用 --to。

列表是 ID 升序分页，下一页的 --after 使用上一页最后一条 ID。递归查询通过持久祖先路径索引定位，不扫描无关目录，不把整个目录装入内存；追加和清理在同一事务维护索引。按历史路径查询包含已删除或已改名的记录；操作后新路径的历史和原路径分别索引。`show --json` 包括完整属性/chunk 引用，普通 list JSON 只列摘要。新增索引的开发格式不兼容缺少 tree_index 标记的旧历史库，拒绝静默返回不完整目录结果；无历史的卷不受影响。

`rollback` 与 `restore` 是同一实现的子命令别名，可选择 `--version ID` 或 `路径 --at 时间`，两者互斥；支持 `--to`、`--replace`、`--parents`、`--json`、`--block`。恢复默认使用版本保存的路径、拒绝覆盖；回滚现有文件请加 `--replace`，替换前保存目标版本。`--parents` 为丢失的父目录建立 0755 目录；这些新目录若后续恢复失败可能仍保留。目录递归回滚使用 --at；只恢复一个目录的属性用 --recursive=false --version ID。checkpoint/restore 显式操作可在自动 history 关闭的配置上运行，只对本次操作启用，不改写配置。不存在的本地元数据库会报错，不初始化新卷。

### 文件与目录的时间回滚

```bash
# 列出整个目录的历史，包括已删子文件
cpfs history versions /projects
# 预览各路径选中版本，并检查现有目标和逻辑配额
cpfs history rollback /projects \
  --at '2026-11-05T12:00:00+08:00' --replace --dry-run --json
# 恢复原路径，递归处理子目录和子文件
cpfs history rollback /projects \
  --at '2026-11-05T12:00:00+08:00' --replace
# 也可另存整组版本；树内缺少的目录自动建立
cpfs history restore /projects \
  --at '2026-11-05T12:00:00+08:00' --to /recovered/projects --parents
# 同样适用于单文件；false 明确只选择这个历史路径
cpfs history rollback /projects/readme.txt \
  --at '2026-11-05T12:00:00+08:00' --recursive=false --replace
# 为以后选择恢复点保存当前子树的每项镜像
cpfs history checkpoint /projects --label before-edit --json
```

--at 接受带时区的 RFC3339/RFC3339Nano（Z 或 +08:00），按各路径的镜像时间选择 `Time <= at` 中时间最大的一项，同一时间取 ID 最大。保存的是写前镜像或 checkpoint，并非每次修改后的状态；因此所选镜像可能早于请求时间，不能把这个命令当成“精确重建任意时刻”的完整事件日志。结果展示选中镜像的实际时间。过期或从未记录的路径不能重建；整组没有可选版本则报错。

默认递归包括目录自身、子目录、子文件及历史中已删除的路径。不会删除指定时间以后新增的路径，也不会自动移走改名后的新路径；现有未选中子项保留。目录历史只有属性，树内缺少的中间目录以 0755 创建；有可选目录镜像时恢复其属性。已有目录原地恢复属性并保存 restore-directory 前镜像，保留 inode 和所有子项；文件使用新 inode。文件/目录类型冲突直接报错，不自动删除目标树。根路径 / 可选择全卷各文件历史，但根属性本身没有版本。

选择完成后，先检查所有目标类型、--replace、父目录和逐项配额；实际恢复还在首次命名空间修改前验证全部所选 backend 对象的存在和大小。--dry-run 只做选择与命名空间/配额检查，不检查远端对象；journal 模式开库时仍会恢复/提交原缓存日志。该选项仅用于 --at。

恢复计划只保存路径摘要，默认约 64 MiB 估算预算；--plan-bytes 可设 1 KiB..1 GiB，超限在修改前报错，可缩小目录范围。它不是整个进程的严格 RSS 限额。完整选中镜像顺序写入 0600 临时文件，默认系统临时目录，--restore-temp-dir 可选已有 SSD 目录；这样替换目标触发保留清理后，待恢复镜像仍可读取。临时盘需容纳所选版本的编码元数据，不复制实际文件数据；内存最多额外持有一条完整版本和一个有界列表页，退出清理临时文件。

每个文件独立原子发布，目录操作整体不原子。错误或崩溃可能留下部分恢复和新建父目录；JSON 的 completed 是已确认完成数量，items 的 inode 标识完成项，命令失败仍返回非零退出码。同步失败时最后一项也可能已发布，重新检查目标后重试。CLI 和 SDK 均要求先停止所有导出；这不是在线缓存失效方案。逐项 checkpoint 同样不提供一个整树版本 ID，--json 递归 checkpoint 按行输出每项 JSON 对象，单文件保持单对象。

`backend` 模式的 `list/show/status/prune` 仅打开本地元数据库。`journal` 模式先用共享 core 回放、提交本地日志，因此需要原 raw cache、backend 和完整 Namespace；维护命令使用 CPU raw，无需原 FPGA，恢复重放时产生的对象可能以 raw 存储。checkpoint/restore 同样复用 core、关闭自动备份。历史读取仍需 chunk/CDC/阵列配置匹配。

块模式停止 guest 与 NBD 后使用相同命令加 `--block`，路径如 `/.blk/disk`。恢复保持原卷名时可以直接重新打开对应 NBD 卷；单独备份 guest 内某个文件不属于此层能力。

历史路径只为仍有 mutable/in-flight/staged 引用的 preimage 排空 raw；已确认 backend 的旧内容不重复同步。bbolt 在空队列时直接执行文件 Sync，避免额外空事务，但不会忽略持久化错误。这些优化不降低 preimage 和成功写入的持久化边界。

历史列表每页最多 8 MiB 编码记录，单个更大的版本独占一页（单记录最大 64 MiB）。因此可能少于 --limit，SDK/CLI 分页应继续使用最后 ID，直到空页；该限制不等于严格的 Go Heap 字节上限，解码对象仍有额外开销。

历史二进制记录 `CPFSHV07` 支持不可变 base manifest 与 `Patches` 范围列表；保存属性是回放后的状态，增量对象可由多个版本共享。备份、迁移及恢复同时验证两类对象；恢复只物化受修改窗口，完成后再原子发布新 inode。journal 模式产生此类增量版本；backend 模式继续产生完整引用版本。本次 schema8 开发格式不兼容先前的 CPFSHV01/02/03/04/05/06 测试记录，base及patch引用都保留DataVolumeID/EncodedHash。symlink 历史保留原始 target 字节，设备节点历史保留类型和 rdev，两者均不包含数据 patch；历史 preimage 精确保留 atime/mtime/ctime；恢复保留保存的 atime/mtime，并给新操作分配 ctime。

## 源码参考与验证

参考目录实际为 `/root/ContextFS`。其中 `src/cas/working_tree.h` 的 base+delta/tombstone 保存目录变化；`write_buffer.h` 与 Linux `cas_write/cas_flush` 将句柄修改合成不可变 blob；`checkpoint.cpp` 在 checkpoint 时同步可达对象后推进 commit/ref，rollback 重建 working tree 并使旧句柄失效。compactfs 复用已有 chunk 引用、元数据事务和备份，当前提供更细的 core 写前版本和可选本地增量日志；未复制其 C++ 实现或引入分支运行时。

真实 FUSE、raw/gzip 覆盖、SIGKILL、双引擎/EC 备份恢复、journal 性能和路径/时间回滚见[11 月 5 日实测报告](history-performance-20261105.md)。旧严格模式控制数据见[11 月 4 日报告](history-validation-20261104.md)。

restore --version 发布所选文件的保存状态；重命名后的新路径不会因此自动移走。目录可用 restore 路径 --at 递归选择镜像，不提供整卷事务撤销或对新建路径的反向删除。

未处理日志的 epoch 在首条记录前提交到元数据库，local/backend fsync 同步这个绑定与日志；换缓存、禁用 journal 或裸元数据迁移时显式拒绝遗漏日志。请先在原配置上 `compactfs sync` 并正常卸载，再切换模式或迁移。原缓存丢失且尚未 backend sync 的历史无法由旧的远端备份凭空重建；只有完成的 backend 快照是独立恢复点。

本地 journal 的写记录使用 tag 4（raw）/5（MinLZ），94 字节头保存 inode、offset、旧 size、旧/新 mtime 与 ctime、操作时间和原文长度。每条时间用 presence、64 位 Unix 秒、32 位纳秒，避免 UnixNano 截断；恢复精确保留已确认写的时间，按原记录顺序重新分配运行期排序。该记录变化不修改原始数据对象、压缩格式、日志容量限制或 local/backend 确认边界。
