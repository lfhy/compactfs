# Pebble 元数据实验与选型

2026-11-04，在 `/data1/compactfs-meta-20261104-Th2mUZ/metastore-run` 实测。
主机、FUSE 基线、真实源码研究见[元数据性能调查](metadata-performance.md)。本页的数字是
**独立元数据 API**，不代表 FUSE，也不包含压缩、缓存文件读写和 backend 上传。

## 实现与权威状态

[fs/meta/pebble](../fs/meta/pebble/README.md) 是实际编译、测试的最小原型，固定 Pebble v2.1.7：

```text
I | inode_id (big endian uint64) → 72-byte versioned Attr
D | parent_inode | filename     → inode_id + kind (9 bytes)
N                              → next inode
V                              → prototype schema version
```

普通 inode 不保存名字或父目录；硬链接共享 inode。目录存 Parent 用于 rename 环检查。
目录修改同时更新 Nlink、父目录时间及 inode/dentry，使用同一个 indexed WriteBatch。
写入检查和提交受单 writer mutex 保护，不把 WriteBatch 当成可串行化事务。
GetAttr 单键原子读取，Lookup 与 ReadDir 用 Snapshot 保证 dentry/inode 是同一版本。
每页只保留有限记录，不把 iterator/snapshot 跨调用保存在句柄里，也不永久 pin SST。
所有借用数据在关闭 closer/iterator 前解码，返回名称独立复制。

默认修改同步 WAL；显式 NoSync 仅承诺写入 WAL/内存，不承诺系统掉电持久。
Sync 在写锁内同步 WAL；一旦 Commit/Sync 失败，后续写入返回同一失败，避免继续确认未知状态。
Close 排除所有进行中的操作。默认 block cache 64 MiB，MemTable 16 MiB ×停止阈值 2，
每层 Bloom 10 bits/key，文件句柄软限制 256。CacheBytes **不是 RSS 上限**。

没有添加 L1，也没有启动扫描 inode/dentry。Pebble 是这个实验包的唯一权威存储；
CLI 另提供生产 meta.PebbleEngine，与 bbolt 共用现有 Namespace；它仍加载全量索引，不是本实验的 I/D 按需格式。本文历史实测保持不变，不能据此推断生产切换后的性能。

## 与当前 RAM 索引比较

[完整结果](benchmark-metastore-20261104.json)：每个引擎各建 100 万平目录文件和
1000×1000 分层文件。创建先 NoSync，最后显式 Sync 并 Flush；随后关闭并用独立进程查询。
每个随机案例 20 万请求，1/32/64/128 并发，覆盖 10 万和 100 万候选集。
每案例先重新打开进程与 block cache，再重复相同请求；容量不足时重复轮仍会 miss，不能一概称“全热”。
每项都检查 inode ID；目录检查名称、位图去重和完整数量。NS 使用属性专用 GetChunk(-1)，
不故意复制 manifest 拖慢基线。两者都包含基准循环与计时成本。

百万平目录候选集，以下为第二轮：

| 独立 API | 当前 RAM Namespace | Pebble only，64 MiB |
| --- | ---: | ---: |
| GetAttr，1 并发 | 1,892,544 ops/s | 221,602 ops/s |
| GetAttr P50 / P99 | 0.307 / 0.743 µs | 2.840 / 9.601 µs |
| Lookup，1 并发 | 1,405,011 ops/s | 96,590 ops/s |
| Lookup P50 / P99 | 0.495 / 1.012 µs | 11.253 / 18.812 µs |
| GetAttr，32 并发 | 8,625,902 ops/s | 519,491 ops/s |
| Lookup，32 并发 | 6,091,019 ops/s | 270,380 ops/s |
| ReadDir(256)，1 并发 | 3,149,430 项/s | 446,832 项/s |
| GetAttr 案例打开数据库 | 1.168 s | 0.004 s |
| GetAttr 案例保留堆 | 312.5 MiB | 78.7 MiB |
| 同案例 HeapObjects | 1,014,020 | 54,905 |
| 同案例 RSS | 579.6 MiB | 192.5 MiB |

NS 进程包括全量 map 与 bbolt mmap；Pebble 只按需加载，两者内存预算和存储结构不同。
Pebble 保留堆减少约 75%，RSS 减少约 67%，代价是失去全量 RAM 索引的查询速度。
这说明它更适合解决启动和容量增长问题，不能从“换了数据库”推导出 FUSE stat 必然更快。
分层目录也完整读取 100 万项，第二轮约 44.2 万项/s；详细并发及延迟见 JSON。

所有进程都保留宿主页缓存；报告 `/proc/self/io` 的 physical_read_bytes 差值为 0 的案例
属于 OS 页缓存服务的读取，不是冷 SSD 随机 IOPS。block cache miss 不能等同于物理盘读取。
每轮末尾显式 GC 后记录保留堆，报告 GC 次数和 STW pause，因此次数包含工具自身这一次 GC。
独立 API 进程的 RSS 不能与含 core/缓存/完整 go-fuse inode 的 daemon RSS 直接相减。

## L1 的实测比较

[完整结果](benchmark-metacache-20261104.json)：同一不可变百万文件数据集，只有 GetAttr，
每轮 100 万均匀随机请求，共三轮，后续轮使用不同请求序列。缓存完整 Attr，不缓存假的 inode 占位值。
FreeCache v1.2.7 与 Ristretto/v2 v2.4.2 通过临时 modfile 编译，不加入产品依赖或可变元数据路径。
Ristretto 每项显式计费 80 bytes 并保留 internal cost，NumCounters≈容量估计的 10 倍，
异步 Set 的 Wait 计入时间；同时记录 queue dropped 与 admission rejected。

第三轮结果：

| 方案 | 1 并发 ops/s | 32 并发 ops/s | 32 并发 RSS | L1 命中率 |
| --- | ---: | ---: | ---: | ---: |
| Pebble 64 MiB | 227,718 | 543,691 | 213.0 MiB | — |
| Pebble 64 + FreeCache 64 MiB | 409,380 | 1,295,482 | 408.2 MiB | 64.6% |
| Pebble 64 + Ristretto 64 MiB cost | 320,247 | 937,814 | 576.6 MiB | 49.4% |
| Pebble 128 MiB | 376,961 | 3,608,597 | 188.9 MiB | — |

FreeCache 的固定字节区、索引、复制缓冲与 Pebble 各自需要内存；Ristretto 的计费容量也不是 RSS，
准入统计、索引、Go 分配/回收和额外缓冲需要另计。32 并发 Ristretto 三轮累计拒绝 103,775 次、
Set 队列丢弃 712,863 次，不能依赖 Set 返回作为权威发布。

本工作集下，扩大 Pebble block cache 的并发收益和实际内存表现更好；单线程 FreeCache 虽略快，
需要明显更多 RSS。64 MiB 方案的较多 cache miss 还增加了分配和页缓存读取，不能认为更小预算必然
产生更小瞬时 RSS。这不是所有分布与负载的结论，但没有数据支持现在增加生产 L1。

若后续接入可变 L1，必须验证读 miss 与并发修改的旧值回填竞争，并处理 dentry、负查找、inode、
rename/Link/Unlink 的跨键失效。这里的只读实验没有解决该一致性问题，也没有把缓存升级为权威状态。

## 持久性与并发验证

- 同名并发创建只产生一个 inode；Snapshot 目录读取与反复 rename 并发，无撕裂 inode/dentry。
- 普通硬链接共享 Nlink；rename 两个同 inode 名称保持无操作；替换和最后 unlink 退休正确。
- 目录跨父级替换、空目录限制、类型冲突、目录环和父目录 Nlink 一致性。
- 删除分页 cursor 后继续读取；无永久 iterator/snapshot；关闭、取消、错误回滚边界。
- 32 writer 混合 Create/Link/Rename/Unlink/Rmdir，检查最终无 dentry、无退休 inode 泄漏、根 Nlink=2。
- 默认规模及百万文件 SIGKILL 恢复：先生成 SST，再写硬链接/rename 到 WAL 并 Sync；
  在后续不承诺持久的 tail 修改中 SIGKILL。重开逐项检查全部已确认文件，并完整枚举目录。
  实际百万恢复测试通过（24.77 s，包含造数与校验，不当作恢复打开耗时）。

全量 pure Go 测试、相关 race、vet、构建通过。SIGKILL 是进程崩溃测试，未模拟断电、介质故障或
fsync I/O 失败；不能将其描述成已验证所有硬件故障恢复。

## 复现

```bash
CGO_ENABLED=0 GOWORK=off go build -o /data1/metastore-bench scripts/benchmark-metastore.go
PYTHONDONTWRITEBYTECODE=1 python3 scripts/benchmark-metastore.py --binary /data1/metastore-bench
# 输出的新工作目录含结果、数据和归属标记；相同数据重跑可传 --directory ... --reuse。

# 单次案例；路径必须是上一步创建的 pebble-flat 子目录。
/data1/metastore-bench -directory /data1/<工作目录>/pebble-flat \
  -operation lookup -concurrency 32 -cache-bytes 134217728

# 缓存库仅用于开发工具，通过独立 modfile 安装，保留全局 GOPROXY 和 go.mod。
BENCH_MOD_DIR=$(mktemp -d /data1/compactfs-metacache-build-XXXXXX)
cp go.mod "$BENCH_MOD_DIR/cache.mod"
cp go.sum "$BENCH_MOD_DIR/cache.sum"
CGO_ENABLED=0 GOWORK=off go get -modfile="$BENCH_MOD_DIR/cache.mod" \
  github.com/coocood/freecache@v1.2.7 github.com/dgraph-io/ristretto/v2@v2.4.2
CGO_ENABLED=0 GOWORK=off go build -modfile="$BENCH_MOD_DIR/cache.mod" \
  -o "$BENCH_MOD_DIR/metacache" scripts/benchmark-metacache.go
"$BENCH_MOD_DIR/metacache" -directory /data1/<工作目录>/pebble-flat \
  -l1 freecache -concurrency 32
```

缓存工具只供没有其他 writer 的独立测试数据库，不能用于声称生产缓存一致性。
三个原始 JSON 的 binary SHA-256 固定对应测量工具；后续源码变化不重写历史结果。

## 尚未接入和剩余瓶颈

原型尚无 chunk CAS、quota、volume format、backend 快照/恢复与 compact/rebuild 契约；
不能直接替换现有 Namespace 而丢失文件内容引用。没有文件句柄存活层，最后 unlink 立即退休 inode，
完整 open-unlink 语义还需接入 core。未增加 FUSE/Afero/blk 的 Pebble 选择 option，避免提供半成品导出。
下一步接入必须在 `fs/option` 统一暴露并核对三种导出，而不是单改 FUSE。

当前 FUSE 查询已先命中 RAM，单线程约 5.2 万 stat/s，与 XFS 约 50 万/s 的差距不能归因于 bbolt Get。
仍需在现有导出路径定位请求往返与无效属性/xattr 请求。不要为这组均匀读基准调高 TTL 隐藏一致性问题。
未对千万文件、真正冷 SSD、长期生产混合负载、ext4 和硬件掉电作已验证承诺。
