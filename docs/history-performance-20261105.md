# 文件历史性能与路径回滚实测（2026-11-05）

本轮实际实现了显式 journal 历史模式，并完成文件路径、递归目录查询和指定时间恢复。最新代码 `c5a6c12` 的 512 MiB 可压缩数据首轮，bbolt/Local 的 Write 为 **940.82 MiB/s**，等待 backend 完成为 **911.53 MiB/s**；旧版严格逐次确认分别为 32.07/32.05 MiB/s，约 **29.34/28.44 倍**。最新三轮中位数为 1157.48/1113.69 MiB/s，包含两轮去重，不能用它冒充首次编码速度。

**没有实现所有场景稳定提升 30 倍。** 路径索引加入前的 `8d74739` 在同规格首轮达到过 30.75 倍 Write；最新版本、其他引擎、小数据集、不可压缩数据的结果一并列出。journal 与 backend 的 Write 确认边界不同，这些倍数不是相同持久性承诺下的纯实现优化。

完整原始报告、二进制 SHA-256、环境、分轮数据、校验结果与序列化微基准样本见[配对 JSON](history-performance-20261105.json)。JSON 的 `runs` 使用下文标识；原有 11 月 4 日报告不改写。

## 条件和计量边界

- 本机 `/data1`，`/dev/nvme3n1`、XFS；所有卷/缓存/阵列成员均在新隔离目录。Local 和 EC 成员共用同一块 NVMe，未测试真实跨盘或 S3 时延。
- Go 1.26.0、Linux/amd64、`CGO_ENABLED=0 GOWORK=off`；CPU gzip level 1、进程内 worker、4 MiB raw 窗口，未使用 FPGA，未限制宿主 `GOMAXPROCS`。
- 一条应用写流，预生成内容，256 KiB pwrite；512 MiB 每轮 2048 次 core Write。worker 数均明确标出，不代表客户端并发。
- raw/编码合计 cache 256 MiB，raw 默认占 80%；decoded cache=0，raw refill=false；宿主页缓存没有清空。新卷或全新 compactfs cache 不等于冷 SSD。
- 测试保留上限 **512 版本/inode**，区别于产品默认 64；其他保留/日志参数用默认值。关闭历史不改变默认数据路径。
- 每组第一轮实际压缩，后续文件重复相同内容，后台编码操作为 0；从时间统计中排除数据生成，读回在计时和 stats 采集之后。
- Write：最后一次 pwrite 返回；local fsync：随后 fsync 的额外耗时；backend 完成：从首次写入到 `compactfs sync` 返回，包含 CLI 启动时间。
- 这些是历史策略的真实 FUSE 顺序微基准，不是 fio、mdtest、裸盘持续速度或独立编解码吞吐。已有元数据/fio/FPGA 指标仍见[性能总览](performance.md)。

| 历史模式 | Write 返回时确认 | local fsync | backend sync |
| --- | --- | --- | --- |
| 关闭 | 既有异步写回路径 | 本地可恢复 | backend 数据与元数据提交 |
| backend（开启历史的默认值） | preimage 与当前内容都已在 backend | 已满足 | 已满足 |
| journal（显式选择） | 写入有界本地增量日志，普通 buffered I/O | 日志/raw/metadata 持久 | 打包并上传全部保留镜像，原子提交 epoch 后回收日志 |

journal 的无 fsync Write 不承诺断电持久，50 ms 日志同步只是后台策略。`WithSyncBackend(true)` 和 NBD FUA/FLUSH 的最低同步边界保持。SIGKILL 恢复不等于断电验证。

## 最新版：512 MiB 可压缩数据，2 workers

`runs.path_time_512_workers2`，代码 `c5a6c12`，3 轮，所有 SHA-256 与功能校验通过。

| 存储 / 历史 | 首轮 Write MiB/s | 首轮 backend 完成 MiB/s | 三轮 Write 中位数 | 三轮 backend 中位数 | 首轮编码次数 |
| --- | ---: | ---: | ---: | ---: | ---: |
| bbolt/single，关闭 | 2515.82 | 1609.90 | 2558.60 | 2375.45 | 128 |
| bbolt/single，backend | 45.23 | 45.19 | 77.99 | 77.89 | 2048 |
| pebble/ec，backend | 40.16 | 40.13 | 73.09 | 72.99 | 2048 |
| bbolt/single，journal | 940.82 | 911.53 | 1157.48 | 1113.69 | 136 |
| pebble/ec，journal | 768.35 | 746.29 | 1162.83 | 1114.78 | 136 |

严格模式与 journal 在同一新版中处理相同数量的 Write。首轮编码从 2048 次降到 136 次：journal 保留 4 MiB 窗口聚合，只在 checkpoint 排空；追加镜像复用经过内容校验的不可变窗口。136 次共 530 MiB 编码输入，大于文件的 512 MiB，仍有 checkpoint 尾窗口开销。两轮重复数据的 encode_operations=0，不能称为压缩器吞吐。

旧版控制 `517694f` 使用相同数据/2 workers，每组 512 MiB 一轮：

| 存储 | 旧版 backend 首轮 Write / 完成 MiB/s | 最新 journal 首轮 Write / 完成 MiB/s | 首轮倍率 Write / 完成 |
| --- | ---: | ---: | ---: |
| bbolt | 32.07 / 32.05 | 940.82 / 911.53 | 29.34× / 28.44× |
| pebble | 36.44 / 36.42 | 768.35 / 746.29 | 21.09× / 20.49× |

旧版控制仅一轮，所以这里始终比较首轮；不把新版去重中位数除以旧版首次编码值。保持逐次 backend 确认时，bbolt 首轮只从 32.07 提高至 45.23 MiB/s（1.41 倍），Pebble/EC 从 36.44 至 40.16 MiB/s（1.10 倍）；大部分提速来自用户选择的新日志确认/聚合策略。

## 逐步优化与分配成本

下表均为 bbolt/Local、512 MiB 可压缩数据、2 workers 的首轮；不同时间运行，有宿主页缓存和系统负载差异，不是严格隔离的配对实验。

| 提交 / 变更 | Write MiB/s | backend 完成 MiB/s | 证据 run |
| --- | ---: | ---: | --- |
| 517694f：原严格历史 | 32.07 | 32.05 | `baseline_512_workers2` |
| ebc6b3c：增量 journal、MinLZ 日志、即时屏障 | 394.91 | 369.47 | `iteration_journal` |
| 5a52c4c：不对齐追加复用已验证窗口 | 527.83 | 491.20 | `iteration_reuse` |
| 88024b8：复用 checkpoint 读取缓冲、观测阶段 | 716.84 | 667.93 | `iteration_buffer` |
| 96c227a：减少 manifest 校验和编码分配 | 876.24 | 831.58 | `iteration_serialization` |
| 8d74739：共享只读 mmap、懒分配 pack、16 MiB 版本预算 | 985.96 | 952.64 | `journal_512_workers2` |
| c5a6c12：递归索引、路径和时间回滚 | 940.82 | 911.53 | `path_time_512_workers2` |

`3c546cd` 曾试验用重新编码验证压缩日志；没有稳定收益，已在 `49780d8` 撤回，不作为最终优化。最终仍解码、核对原文/hash，没有跳过完整性检查。祖先索引按目录深度增加 KV 开销；历史元数据额度只统计编码记录，不含索引与数据库页。

新版 bbolt/Local journal 首轮具体耗时：Write 544.20 ms、追加 local fsync 2.88 ms、追加 backend drain（含 CLI）14.61 ms。9 次成功 checkpoint 累计 338.77 ms：backend 等待 156.16 ms、pack/校验 101.85 ms、metadata 76.27 ms、换日志 2.19 ms；少量控制开销使阶段之和不完全等于总值。这些是墙钟累计，不把并行 worker 的累计编码时间当成一个串行阶段。

| 512 MiB 首轮，bbolt | 计时窗口分配总量 MiB | GC 次数增量 | GC pause 累计 ms |
| --- | ---: | ---: | ---: |
| 88024b8 journal | 350.23 | 26 | 3.86 |
| 96c227a journal | 235.95 | 21 | 2.75 |
| c5a6c12 journal | 138.74 | 16 | 2.83 |
| c5a6c12 严格 backend | 9192.09 | 734 | 89.05 |

这是采集前后 total_alloc/GC 差值，不是 RSS，也不是 KV 引擎独占用量。新版 journal 首轮排空后、读回之前 HeapAlloc 12.15 MiB、HeapObjects 17633、staged_inodes=1；没有据此推断长期内存峰值。

### 记录序列化微基准

`BenchmarkHistoryRecord`，128/1024 个 base refs，加 16 个 delta refs；`88024b8 + 仅测试代码` 对比 `96c227a`。每组两次，以均值展示 us/op；完整样本从本轮工具输出记录在 JSON。未包含磁盘事务、fsync 或文件数据压缩。

| refs / 操作 | 原 us/op | 新 us/op | 原 allocs/op | 新 allocs/op | 原 B/op | 新 B/op |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 128 / encode | 123.82 | 31.42 | 1347 | 43 | 124642 | 35200 |
| 128 / decode | 119.19 | 30.24 | 1592 | 293 | 100903 | 17872 |
| 1024 / encode | 833.13 | 205.51 | 9418 | 50 | 836768 | 263040 |
| 1024 / decode | 831.74 | 205.53 | 11449 | 2085 | 694144 | 121168 |

约四倍是记录序列化结果，不是全文件系统元数据 stat/lookup 提速四倍。优化包括直接校验哈希、普通叶子不构造 LeafRefs/对象路径、编码预留容量、解码不做 bytes→string→bytes；CPFSHV02 字节布局不变。

## 小数据集、更多 worker 和不可压缩数据

16 MiB、5 轮、2 workers，`8d74739` 的五轮中位数（包含重复去重）：

| 存储 / 历史 | Write MiB/s | backend 完成 MiB/s |
| --- | ---: | ---: |
| bbolt/single，关闭 | 2533.76 | 1027.13 |
| bbolt/single，backend | 104.56 | 97.98 |
| pebble/ec，backend | 87.80 | 83.36 |
| bbolt/single，journal | 2039.18 | 734.76 |
| pebble/ec，journal | 2000.49 | 700.06 |

该组 bbolt journal 2039.18 MiB/s，对旧版同规格严格模式中位数 77.81 MiB/s 为 26.21 倍，没有达到 30 倍。这是较早的数据路径版本，不冒充 c5a6c12 的五轮重测。

512 MiB、3 轮、8 workers，`8d74739` 的 bbolt journal 中位数 925.44/897.82 MiB/s，Pebble/EC 1212.56/1163.04 MiB/s；对应旧版 8 workers 严格模式为 50.87/50.82 和 69.25/69.17 MiB/s。旧版 runner 仅将 worker 字面量 2 改为 8，源码/二进制未改，JSON `runner_override` 保留说明。更多 worker 没有稳定加速 bbolt，不能据某一轮峰值推荐无限增加并发。

不可压缩数据固定种子 20261105、512 MiB、一轮；没有对应旧版随机数据控制，不报告提升倍数：

| 提交 / worker | 存储 / 历史 | Write MiB/s | backend 完成 MiB/s |
| --- | --- | ---: | ---: |
| 8d74739 / 8 | bbolt/single，关闭 | 2436.98 | 2132.83 |
| 8d74739 / 8 | bbolt/single，journal | 509.89 | 495.51 |
| 8d74739 / 8 | pebble/ec，journal | 398.53 | 384.13 |
| c5a6c12 / 2 | bbolt/single，关闭 | 1396.16 | 682.36 |
| c5a6c12 / 2 | bbolt/single，journal | 426.75 | 414.69 |
| c5a6c12 / 2 | pebble/ec，journal | 221.08 | 215.24 |

两组 worker 数不同，不能将它们归因于代码回归/改进。不可压缩日志不能获得 MinLZ 的少写收益，raw 与历史日志双写、gzip 尝试后回退 raw、checkpoint 和 EC 额外 I/O 都会增加成本。当前没有稳定的随机数据 1 GiB/s 或通用 30 倍结论。

## 恢复、备份和真实挂载验证

最新版 512 MiB 可压缩组、不可压缩组均通过以下实挂载检查：

- bbolt/Local 与 Pebble/EC(2+1)；可压缩组同时验证 backend、journal。覆盖写、truncate、rename、unlink 后按版本恢复原文，原本 raw 的历史在后续压缩覆盖后保持不变。
- 强杀前核对测试配置/PID，SIGKILL 后重新挂载校验完整写；备份/rebuild 丢弃原元数据，再用新 cache 恢复历史。没有操作用户已有挂载，没有全局 drop_caches。
- `history list/versions /timeline` 包含已删除/改名子路径；`checkpoint /timeline` 输出目录及三个后代的四条独立镜像。
- 按带时区 --at 预览，选中 ID 精确匹配 checkpoint；另存到 /timeline-copy、原地 --replace 各恢复四个路径。从全新 compactfs cache 读回原文校验通过；时间后新文件、改名后的新路径保留。
- `2b78b8b` 的独立 alias 检查还用全新 cache 读回两种引擎各 3×512 MiB 基准文件，共 3 GiB SHA-256 全部一致；替换前生成的 restore-replace 版本也能再次恢复，见 `runs.rollback_cli`。

共享 SDK 测试覆盖 Afero/FUSE Node/blk、fixed/CDC、两种引擎、epoch 重放、local/backend 同步边界、错缓存拒绝和跨引擎备份恢复。新增时间恢复测试覆盖预览无副作用、完整计划冲突拒绝、镜像预算、后续源被保留策略清理、临时文件释放、缺 backend 对象在首次修改前失败、目录 inode/子项保留、时间不随 ID 单调时的选择与增量 quota。

--at 选择的是各路径不晚于时间的最新保留镜像，不是任意时刻的完整事务快照；不反向删除后建路径。每个文件原子发布，整棵树不原子，错误返回确认完成数。用法和边界见[文件历史](history.md)。

## 复现与剩余工作

```bash
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/... ./fs/core ./fs/meta
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
python3 scripts/verify-history.py --mib 512 --runs 3 --workers 2 --history-mode both
python3 scripts/verify-history.py --mib 512 --runs 1 --workers 2 --history-mode journal --data random
```

脚本只创建新的 /data1/cpfs-history-*；数据和命令/日志留在该目录。最新两组分别位于 /data1/cpfs-history-7l8xufr2 与 /data1/cpfs-history-83tk79eh。旧版控制在 /data1/cpfs-history-baseline-kpvd5_5u 的独立 worktree，从 517694f 构建，不修改主工作树。未修改全局 GOPROXY，未创建 /root/go.work。

最新实测二进制在功能提交前构建，代码与 c5a6c12 一致，内嵌 VCS 戳仍为 25926e5+dirty；runner 的 source_commit/source_dirty 描述启动时的工作树。原始 SHA-256 和完整 go version -m 在 JSON，已将该二进制另存 /data1/cpfs-history-7l8xufr2/compactfs-measured，避免把提交戳与构建时间混淆。

当前主要限制：

- checkpoint 仍持独占拓扑锁，等待 backend、pack 校验和 metadata；大 manifest/慢 backend 会对前台施加反压。需要进一步测混合随机覆盖、长时间持续写、更多数据类型与 tail latency，不能由这组短顺序实验外推。
- 每路径镜像计划有内存估算预算，完整镜像需临时盘；百万路径的时间恢复耗时/RSS、异常中断后续恢复尚无大规模实挂载数据。
- 保留默认 64 版本/inode；大量小写很快滚出旧镜像。历史容量不包含索引/页和物理共享 chunk，物理 backend GC 未实现。
- 元数据的 Namespace 仍有全量 RAM 索引；本轮没有重测百万文件 stat/mdtest 或将独立 Pebble 原型指标冒充生产结果。
- 树的精确任意时间回滚需完整 create/rename/删除事件与事务恢复点；当前提供逐路径保留镜像恢复，不作此承诺。
