# `/data1` 下一轮保守清理候选只读审计（2026-11-23）

审计抓取时间：`2026-11-23T14:17:00+08:00`。本报告只记录只读检查，**没有删除、移动、`chmod`、终止进程或写入 `/data1`**；也没有创建归档。

## 结论先行

- **零删除、零移动、零权限修改、零进程终止、零 `/data1` 写入。**
- 本次没有执行清理，直接原因是 **formal old-singlewriter benchmark 仍在运行**：PID `3445735`，父进程 `3445543`，抓取时已运行 `16,386 s`，命令明确包含 `--execute --rounds 3 --scales 1000,10000,100000`。其工作根在 `/srv/compactfs-xfs/disk1/cpfs-oldcmp-formal-IuDBLg5W`，但仍可能争用共享主机 I/O、内存和 CPU；审计任务本身也只授权只读检查与报告。
- A 级是有明确生成物/重复件证明、当前无精确引用的小集合：**8 个路径、12 个普通文件、分配块合计 117,706,752 B（约 112.25 MiB）**。
- B 级是三个 old Multi-Writer smoke evidence 整根：**336,429,056 B、5,385 个普通文件**。它们无 Git exact-name/文档引用、smoke 成功、worktree 干净且无活动进程，但仍是 registered Git worktree；**必须先整根可恢复归档，再在后续获准的破坏性步骤中解除 worktree 登记**。
- C 级均被 Git 文档、worktree、历史 evidence 完整性、未跟踪文件或未完成的 harness 语义阻断，**不进入下一轮自动清理集合**。
- D 级是活动缓存、受保护用户/AI/FPGA/xfstests/媒体目录及证据 symlink，**禁止触碰**。

## 容量与挂载快照

| 项目 | 只读结果 |
|---|---|
| `/data1` 文件系统 | `/dev/nvme3n1`，XFS，`rw,relatime,attr2,inode64,logbufs=8,logbsize=32k,noquota` |
| `/data1` 字节容量 | total `3,838,880,395,264`；used `2,285,239,664,640`；avail `1,553,640,730,624`；60% |
| `/data1` inode | total `375,073,792`；used `338,204`；free `374,735,588`；1% |
| 子挂载 | `findmnt -R /data1` 只返回 `/data1 /dev/nvme3n1 xfs`，未发现候选子树下额外挂载 |
| disk4 归档候选文件系统 | `/dev/nvme0n1`，avail `3,255,216,582,656` B（16% used） |

`du -sB1` 记录的是 XFS 当前分配块，不等于物理擦除、逻辑文件大小或全系统净回收；本报告没有执行清理，不能把候选分配量写成已经释放的空间。

## 只读检查方法

1. 以顶层名称模式限定范围，只对给定 CompactFS 候选根做有界元数据遍历；最大候选 `xc-ipafw3d9` 为 4,258 entries，没有遍历百万文件用户树。
2. 每个根使用 `du -sB1`，以及 `find -P ... -xdev -printf` 统计 entries/普通文件/目录/symlink/hardlink 和最大 mtime。
3. 二进制使用 `stat`、`file`、`sha256sum` 检查分配块、nlink、类型和重复关系；小 JSON 使用只读 `jq`。
4. 进程检查读取 `/proc/<pid>/{cwd,root,exe,fd,maps,cmdline}` 的精确前缀；扫描器以 `python3 -B` 运行并排除自身，未生成 `__pycache__`。
5. 引用检查使用 `rg -F -l` 对当前仓库和候选根做 exact path/name 搜索；Git 使用 `git --no-optional-locks worktree list`、`status` 和 `rev-parse`，避免可选 index/lock 写入。
6. 挂载使用 `findmnt -T`/`findmnt -R`；顶层类型使用 `find -P -maxdepth 1`，没有跟随 symlink。
7. 检查期间只读取其他 agent 修改中的 `scripts/verify-old-singlewriter-formal.py` 及其测试状态，没有打开编辑、暂存、还原或提交它们。

## A：可精确恢复的生成物/孤儿完成件

这 8 个路径是下一轮最小候选集合。全部没有活动 `/proc` 精确引用、没有子挂载、本身不是 symlink；除 `client-check` 的相同副本外，没有发现被报告或源码引用的必要角色。

| 精确路径 | 分配块 B | 文件数 | 最近 mtime（+08:00） | 证据与判断 |
|---|---:|---:|---|---|
| `/data1/compactfs-eventual-fuse-aeb8-j0oc6m54/__pycache__` | 40,960 | 1 | 2026-11-17T16:35:51 | 2 entries；未跟踪的 Python 生成字节码；无文档 exact ref；只移除 cache，不改变同根 runner/report/log |
| `/data1/cpfs-mw-evidence-329bfab-kSU5Cw/src/scripts/__pycache__` | 147,456 | 1 | 2026-11-22T20:21:21 | 2 entries；`git check-ignore` 证明由 `__pycache__/` 规则忽略；不改变源码、smoke report 或 `src/bin` |
| `/data1/spdk-array-raid0-validation-173v3d_u/__pycache__` | 77,824 | 5 | 2026-11-11T10:29:33 | 6 entries；生成字节码；同根正式 report/manifest/metrics 全部保留 |
| `/data1/xc-ipafw3d9/__pycache__` | 16,384 | 1 | 2026-11-12T23:39:15 | 2 entries；生成字节码；同根 `compact-summary.json` 和其它 evidence 全部保留 |
| `/data1/cpfs-mw-evidence-a29db58-BKI20a/bin/compactfs` | 57,221,120 | 1 | 2026-11-22T20:00:48 | 生成 ELF；nlink=1；与保留的 `src/bin/compactfs` 同为 `b5a066b4419838c54fc86e35283dea6251d051850328bc9a5c3a0d2ead5c57e8`；根内无该顶层副本路径引用，报告引用的是 `src/bin` |
| `/data1/cpfs-mw-evidence-329bfab-kSU5Cw/client-check` | 30,076,928 | 1 | 2026-11-22T20:21:22 | 生成 ELF；nlink=1；与另一副本同为 `d71ad55daf1fff4926dc2faf9a26543d999f1d73938d51b96bed708ded9f2895`；根内 `client-check` exact ref 为 0 |
| `/data1/cpfs-mw-evidence-bd7d4b6-Uh5vCi/client-check` | 30,076,928 | 1 | 2026-11-22T20:25:55 | 上一行的相同 SHA 副本；根内 `client-check` exact ref 为 0；bd7 的失败 report 与 smoke 资料不在本候选内 |
| `/data1/cpfs-weighted-crosshost-20261109-final-attempt1.json` | 49,152 | 1 | 2026-11-09T23:41:22 | 顶层旧测试完成件；有效 JSON，`success=true`；当前仓库 exact ref=0；进程引用为 NONE；nlink=1 |

A 合计：**12 个普通文件、4 个 cache 目录、分配块 117,706,752 B**。其中第 1—4 项合计 282,624 B，三个二进制合计 117,374,976 B，孤儿 JSON 为 49,152 B。

### A 的精确恢复映射

当前没有创建归档。后续如获准执行，必须建立唯一、no-replace 的 disk4 归档根 `<ARCHIVE>`，并保持以下无损映射：

```text
<ARCHIVE>/data1/compactfs-eventual-fuse-aeb8-j0oc6m54/__pycache__
<ARCHIVE>/data1/cpfs-mw-evidence-329bfab-kSU5Cw/src/scripts/__pycache__
<ARCHIVE>/data1/spdk-array-raid0-validation-173v3d_u/__pycache__
<ARCHIVE>/data1/xc-ipafw3d9/__pycache__
<ARCHIVE>/data1/cpfs-mw-evidence-a29db58-BKI20a/bin/compactfs
<ARCHIVE>/data1/cpfs-mw-evidence-329bfab-kSU5Cw/client-check
<ARCHIVE>/data1/cpfs-mw-evidence-bd7d4b6-Uh5vCi/client-check
<ARCHIVE>/data1/cpfs-weighted-crosshost-20261109-final-attempt1.json
```

恢复时把 `<ARCHIVE>/data1/...` 放回对应的 `/data1/...` 即可。执行前仍应重新检查 exact 进程/挂载/引用，保存逐文件 SHA-256、size、mode、mtime、nlink、xattr 和目录清单，复制后做目标内校验与 `fsync`；只有复核通过后才允许使用精确 `unlink`/`rmdir`。

## B：整根归档后、先解除 worktree 登记的条件候选

| 精确根 | 分配块 B | entries/files | 最近 mtime（+08:00） | 证据 |
|---|---:|---:|---|---|
| `/data1/cpfs-mw-evidence-329bfab-kSU5Cw` | 113,045,504 | 1,898 / 1,789 | 2026-11-22T20:25:26 | HEAD `329bfabcbc238559490d92b1b1fde0eb7fef54f6`；worktree clean；smoke `success=true`、`still_running_owned=[]`；当前仓库 exact ref=0 |
| `/data1/cpfs-mw-evidence-91cbf24-yLlwDY` | 83,472,384 | 1,921 / 1,811 | 2026-11-22T23:11:09 | HEAD `91cbf24c84ca6591fde7d6995872506652c11198`；worktree clean；smoke `success=true`、`still_running_owned=[]`；exact ref=0 |
| `/data1/cpfs-mw-evidence-a29db58-BKI20a` | 139,911,168 | 1,893 / 1,785 | 2026-11-22T20:07:45 | HEAD `a29db5870ba6c870e47e212009a538a99b25bc9d`；worktree clean；`smoke-report.json` 和 `smoke-summary.json` 均 `success=true`、`still_running_owned=[]`；exact ref=0 |

B 合计：**336,429,056 B、5,385 个普通文件、5,712 entries**。三者均无 symlink、无 hardlink、无活动精确进程/挂载引用，smoke 已结束并清理自有进程。A 中的 `src/scripts/__pycache__` 与 a29 顶层重复二进制属于 B 根的子项；归档/删除顺序必须避免重复计数和丢证据。

### B 的 worktree 阻塞

`git worktree list` 仍登记：

```text
/data1/cpfs-mw-evidence-329bfab-kSU5Cw/src  -> 329bfab...
/data1/cpfs-mw-evidence-91cbf24-yLlwDY/src  -> 91cbf24...
/data1/cpfs-mw-evidence-a29db58-BKI20a/src -> a29db58...
```

因此这些顶层目录**不是当前可普通移动/删除的未登记目录**：只移动 `src` 会破坏 worktree 路径关系，只移动包装根会让 Git 登记指向旧路径。建议顺序是：

1. formal benchmark 结束并获得新的明确破坏性清理授权。
2. 再次执行精确进程/挂载/worktree/引用检查。
3. 将**整个包装根**（`src`、reports、logs、smoke、`bin`）复制到唯一 no-replace 归档；不能只保存源码。
4. 校验全部 SHA、元数据、worktree `.git` 文件、目标内 checksum，并 `fsync`；确认归档可独立恢复。
5. 归档已验证后，才在单独的破坏性步骤中处理 Git worktree 登记（受控 `git worktree remove` 或移动后 `prune`），再复核目标与引用。

## C：保留，不能进入下一轮自动清理

| 路径 | 分配块 B | files | 最近 mtime（+08:00） | 阻断原因 |
|---|---:|---:|---|---|
| `/data1/cpfs-mw-evidence-bd7d4b6-Uh5vCi` | 114,626,560 | 1,791 | 2026-11-22T23:03:44 | historical failure evidence；`evidence/report.json` 为 `success=false`，但失败记录需保留；`docs/multiwriter-evidence-bd7d4b6-qualification.md` exact ref |
| `/data1/cpfs-mw-evidence-dca050b-6f82NH` | 83,337,216 | 1,810 | 2026-11-23T00:12:52 | successful cap1m qualification；docs `.md`/`.json` 两个 exact ref；source/report 必须成组保留 |
| `/data1/cpfs-mw-clean-446c27b` | 82,276,352 | 1,774 | 2026-11-22T19:26:15 | registered clean worktree HEAD `446c27b...`；两个未跟踪 benchmark 脚本 `scripts/benchmark-multiwriter-client.go`、`scripts/benchmark-multiwriter.py`；不能按普通 clean worktree 删除 |
| `/data1/spdk-go-opt-_4c4x7zb` | 10,944,512 | 885 | 2026-11-23T11:29:00 | 无 Git exact path ref，但 registered clean baseline worktree + harness snapshots/plans；未证明 harness 已完成且全部结果另有归档，故保留 |
| `/data1/compactfs-eventual-crosshost-4w06imh9` | 70,373,376 | 122 | 2026-11-17T17:00:23 | `eventual-meta-crosshost-validation-20261117.{md,json}` 两处 exact ref |
| `/data1/compactfs-eventual-crosshost-f5lxa9k7` | 70,369,280 | 120 | 2026-11-17T16:56:16 | 同一 crosshost 文档两处 exact ref；失败尝试也是保留 evidence |
| `/data1/compactfs-eventual-crosshost-o_07uxcx` | 83,185,664 | 152 | 2026-11-17T18:39:20 | `eventual-meta-snapshot-validation-20261117.{md,json}` 两处 exact ref |
| `/data1/compactfs-eventual-fuse-aeb8-j0oc6m54` | 59,498,496 | 179 | 2026-11-17T16:36:36 | `eventual-meta-fuse-validation-20261117.{md,json}` 两处 exact ref；只把 A 的 `__pycache__` 单独列为生成物 |
| `/data1/compactfs-eventual-multipeer-ix9wctx1` | 12,288 | 4 | 2026-11-18T11:33:27 | `eventual-meta-functional-validation-20261118.json` exact ref；`package.log`、`race-package.log`、`vet.log`、`report.json` 均实际存在 |
| `/data1/compactfs-eventual-snapshot-fuse-158r5gnf` | 93,061,120 | 242 | 2026-11-17T18:36:40 | snapshot 文档两处 exact ref；原始日志和 DB 证据成套 |
| `/data1/compactfs-eventual-snapshot-fuse-5okw8xi2` | 116,727,808 | 233 | 2026-11-18T11:40:58 | functional 文档两处 exact ref |
| `/data1/compactfs-eventual-snapshot-fuse-i15sbhtz` | 92,696,576 | 234 | 2026-11-18T11:34:20 | functional 文档两处 exact ref；正式结论依赖该根 |
| `/data1/cpfs-weighted-local-h5x_dl7l` | 111,620,096 | 148 | 2026-11-22T13:16:02 | `docs/multiwriter-delayed-writer-validation.md` exact ref；成功 report 在另一根，不能拆散工作目录与报告关系 |
| `/data1/cpfs-delayed-writer-yKFEdv` | 73,728 | 1 | 2026-11-22T13:16:02 | `report.json` 是 h5x 对应的成功报告；`.agents/note/CURRENT.md` 与 delayed-writer 文档均有 exact ref |
| `/data1/cf27-v55hg4z6` | 851,034,112 | 1,697 | 2026-11-12T21:01:19 | `metadata-cache-validation-20261112.json` exact ref；3 个内部 symlink；Pebble/bbolt/native 结果成套 |
| `/data1/xc-ipafw3d9` | 898,813,952 | 3,250 | 2026-11-12T23:43:30 | kernel-cache 文档/JSON 两处 exact ref；3 个内部 symlink；`cases` 主体不能按 cache 处理 |
| `/data1/cpfspebble` | 782,594,048 | 649 | 2026-11-16T06:36:15 | `xfstests-current-validation-20261116.md` exact ref；1 个内部 symlink；Pebble 27-case 证据 |
| `/data1/csx-h2184v17` | 262,193,152 | 527 | 2026-11-17T12:48:26 | rename/getattr scope 文档/JSON 两处 exact ref |
| `/data1/spdk-array-raid0-validation-173v3d_u` | 97,968,128 | 138 | 2026-11-11T10:46:58 | spdk-array 文档/JSON 两处 exact ref；`pycache` 已单列 A，其余 harness/result 保留 |

顶层 `cpfs-weighted-crosshost-20261109-final-attempt2.json`、`final-attempt2.log`、`final.json`、`cpfs-weighted-crosshost-20261109.json` 各有 1 个 exact Git ref，均保留；只有无引用的 `final-attempt1.json` 进入 A。

cf27、xc、cpfspebble 的 symlink 均指向 `/data1/compactfs-xfstests-2j7p51gc/xfstests/tests/generic/035.out.default` 或同根输出。本审计没有进入或修改该外部目标；这些内部 symlink 使整根不满足“无 symlink”候选条件。

## D：禁止触碰与保护根

### 活动或受名称保护

- `/data1/jcache`：jcli PID `2472228` 持有 cache、`.jcli-state` writeback 文件描述符。
- `/data1/jcache-maxread`：PID `3219088` 持有 checkpoint 与 writeback FD。
- `/data1/jcache-sep-ckpt`：PID `3223681` 持有 writeback FD。
- `/data1/jcache-agg`：PID `3227203` 持有 writeback FD。
- `/data1/jcache-pre-cold4`：当前进程引用为 NONE，但仅 4,096 B 分配、3 文件；仍属于受保护 `jcache*` 用户 cache，暂无非活动/过期证明，不能因暂时无 PID 就列为可删。

### 用户明确保护的数据

- `/data1/datanext2-s3-2t-20261118`：PID `2438337` 持有 simulator DB/WAL/SHM 及只读映射。
- `/data1/media-gateway`：PID `3215800` 持有 `results.sqlite3`、WAL、SHM 及 SHM 映射。
- `/data1/tiered-vgpu`、`/data1/ai-bench`、`/data1/models`。
- `/data1/codex-ai-ckpt-20261119`、`/data1/codex-ai-suite-20261119`。
- `/data1/compactfs-xfstests-full-5yu7jf78`、`/data1/compactfs-xfstests-full-audit-TEOWAvlp`。
- 所有 `fpga-*` 目录、文件与 symlink，包括现有 FPGA 构建、输入、CSV、日志和 QZ 迁移 symlink。
- 所有其他非 CompactFS 用户目录均按默认策略保护。

### 证据/迁移 symlink

- `/data1/cpfs-multiwriter-Racp62`、`/data1/cpfs-renewed-UfI09I`、`/data1/cpfs-exact-fence-Ujjj8i` 均指向 disk4 的历史证据归档所有者，不是本轮候选。
- `/data1/spdk-array-optimization-dhpv1w7d`、`/data1/spdk-xfs-final-x3vgr7kj` 是指向 `/srv/compactfs-xfs/disk2/data1-relocate-20261123k.gwbftO/data1/` 的迁移 symlink；本审计没有跟随、移动或改写。迁移根是数据所有者，后续清理也不得把 symlink 目标当临时目录。

## 下一轮精确建议

1. **正式 benchmark 结束后**重新执行本报告中的精确进程/挂载/worktree/ref 门禁；不要在 PID `3445735` 仍运行时归档或删除。
2. 若获得新的清理授权，先处理 A 的 8 个精确路径；它们是生成 cache 或已证明的重复/无引用完成件，体积小且可逐文件恢复。
3. B 的 3 个 old smoke evidence 整根列为第二优先级，但必须先满足“整根归档、校验、再解除 worktree”的顺序；不把 B 当作现已可移动目录。
4. C 不进入下一轮自动集合。需要未来另立证据生命周期规则，并同步修改 exact Git 引用、补全归档与 qualification 记录后才可重新评估。
5. D 保持不触碰；jcache 的“暂时无活动 FD”不是删除授权。

本报告的 A/B/C/D 仅是只读审计结论，不是清理授权，也不是空间已释放的声明。

## 执行后记（同日）

该报告提交后，已仅对 A 级 8 个精确路径执行可恢复清理；首次 runner 在删除 12 个文件后因目录 mtime 变化主动停止，失败原样保留，随后独立复核空目录并精确 `rmdir` 完成。归档为
`/srv/compactfs-xfs/disk4/data1-safe-r-20261123T062319Z-3c2135ae`，`/data1` 观测减少
117,772,288 B、16 inode。B/C/D 仍完全未处理，正式 benchmark 未重启。详见
[A 级清理记录](data1-safe-r-cleanup-20261123.md)。
