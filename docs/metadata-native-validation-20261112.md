# 2026-11-12：自研元数据引擎实现与两轮实测

已经实现可选的 `native` 引擎，在线元数据的索引、事务、WAL、恢复和检查点不调用数据库。两轮优化后，真实 FUSE 的多数操作接近 bbolt，rename 略快，目录遍历和部分修改仍较慢；尚未达到整体替代 bbolt、更未达到原生 XFS 的性能。默认引擎保持 bbolt，现有 `/cpfs` 没有升级。

实现与同步契约见[原生引擎设计](metadata-native.md)。本报告的[配对 JSON](metadata-native-validation-20261112.json)保留两轮全部 19 类工作负载的四次样本、微基准和证据摘要；两轮原始文件分别保留在：

- 首版 `0fb402058426d95cf5d71cd99cac07dfbfb5cb64`：`/data1/compactfs-meta-native-xr72elgu`。
- 批量提交版 `63ffec893105befb205d99d4732fde24a5ecdb08`：`/data1/compactfs-meta-native-batched-hvlo8zif`。

## 实现与第二轮优化

第一步提供不可变 AVL 有序索引、事务 overlay、CRC32C 版本化 WAL、连续序号恢复、进程锁和原子检查点。View 捕获旧根，writer 复制修改路径；RAM 读锁不跨磁盘 I/O。完整坏记录拒绝打开，只允许丢弃物理不完整的普通 WAL 尾部；检查点另记录必须完整的边界。

首轮实测显示：单独四键事务较快，但 Namespace 修改和目录分页更慢。因此第二步加入容量 512 的异步队列、最多 256 回调的批量追加和 100µs 收集窗口；取消与同步门禁按事务实际接受阶段处理。Range 改为每次调用独立、迭代间复用的借用缓冲，避免逐项分配 key/value。回调不得跨迭代保留切片，Get 仍返回独立副本。提交器逐帧编码写入，大组只在事务边界拆分，失败后停止写入。

这些变化没有删除校验、改用 SyncNever、放宽文件 fsync 或集群 quorum。Namespace 普通修改成功只表示队列接受，显式 Sync 才建立本地持久边界；这一点与 bbolt 的异步路径一起验证。冷备份继续使用已有 bbolt 二进制交换镜像，项目本身仍有数据库依赖。

## 真实 FUSE 与同盘 XFS

以下为批量提交版四轮中位数，单位为次/s；目录行为项/s。CPFS 三种引擎使用同一干净版本二进制及相同参数。

| 操作 | 并发 | 原生 XFS | CPFS bbolt | CPFS Pebble | CPFS native |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1,024 文件热集 stat | 1 | 668,328 | 608,745 | 608,478 | 607,233 |
| 10 万文件随机 stat | 1 | 567,955 | 96,138 | 97,813 | 97,168 |
| 10 万文件随机 stat | 16 | 3,258,142 | 341,650 | 306,930 | 340,535 |
| 10 万文件 ReadDir(256) | 1 | 5,645,763 | 248,925 | 240,489 | 237,249 |
| 10 万文件 ReadDir+Info | 1 | 726,561 | 201,689 | 193,726 | 202,498 |
| 创建空文件并 close | 1 | 75,339 | 16,153 | 13,739 | 15,771 |
| 创建空文件并 close | 16 | 79,868 | 19,915 | 16,768 | 19,745 |
| chmod | 1 | 546,374 | 67,805 | 61,081 | 66,712 |
| chmod | 16 | 2,929,330 | 119,022 | 102,207 | 110,144 |
| 同目录 rename | 1 | 130,123 | 18,501 | 18,468 | 19,433 |
| 同目录 rename | 16 | 123,675 | 20,709 | 20,717 | 21,855 |
| unlink | 1 | 117,418 | 37,357 | 32,964 | 34,977 |

10 万文件 `ls -ln --color=never`：XFS 0.403 秒，bbolt 3.113 秒，Pebble 3.132 秒，native 3.130 秒。stdout 丢弃，只验证退出成功，不声称逐行核对 ls 输出。

native 相对本轮 bbolt：单线程 rename 吞吐约高 5%，create 低 2%，chmod 低 2%，纯遍历低 5%，unlink 低 6%。四个样本不足以证明微小差异稳定；没有置信区间或专用空闲机器的结论。相对首版 native，第二轮单线程 create 从 14,455 到 15,771，chmod 从 56,952 到 66,712，rename 从 15,534 到 19,433；这是两个时间段的结果，不能把全部变化严格归因于一个实现点。

XFS 与 native 的宽集 stat 仍相差约 5.8 倍，纯遍历约 23.8 倍，单线程 create 约 4.8 倍。热集 stat 接近 XFS 主要反映 VFS 命中，不能当作引擎查询吞吐。换引擎没有消除 FUSE 往返、READDIRPLUS 组装或共享 Namespace 的修改门禁。

## 分层微基准

同一 `/data1` 上，每项固定 1,000 次、重复三次，以下为 `ns/op` 中位数，越低越快。写基准的连续计时包含最后一次 Sync；API 返回和排空分项保存在 JSON。第二轮同时测 bbolt/Pebble，首版 native 保留作实现迭代参照。

| 操作 | 首版 native | 批量版 native | 本轮 bbolt | 本轮 Pebble |
| --- | ---: | ---: | ---: | ---: |
| 四键事务，SyncInterval | 3,269 | 4,687 | 11,509 | 3,320 |
| 四键事务，SyncAlways | 38,104 | 41,413 | 38,633 | 43,587 |
| Namespace 属性修改 | 2,101 | 1,046 | 812 | 1,979 |
| Namespace create+remove | 10,343 | 6,695 | 4,088 | 14,174 |
| 10 万目录中取 256 项 | 85,694 | 67,263 | 43,338 | 79,230 |

属性修改约减少一半耗时，create+remove 约减少 35%，目录页约减少 22%。目录页分配从 781 次降到 266 次、约 50.4 KiB；本轮 bbolt 为 270 次、约 50.8 KiB。虽然分配已接近，native 页耗时仍更长。队列交接使同步四键事务增加成本；逐事务 fsync 没有优势，不能只挑 SyncInterval 的四键结果宣布整体提速。

微基准的四键每值 64 字节，固定键集合；属性交替修改同一 inode；create+remove 一次迭代包含两次修改。目录已准备并 Sync，固定读取起点、四分位点和末页，不含 FUSE、冷缓存或 Compaction 生命周期成本。默认 50ms 周期同步仍开启。固定引擎执行顺序和仅三次样本也限制了微小差异的解释。

## 数据集、确认边界与验证

每轮比较四个系统：原生 `/data1` XFS 和三个自有 FUSE 卷。每个系统包含 1,024 文件热集、单目录 100,000 文件宽集；随机 stat/O_PATH 各 100,000 次，并发 1/16，目录页 256。每轮另建 5,000 文件修改夹具，按 create→chmod→rename→unlink 执行，并发 1/16。操作前后验证名字、模式、inode、nlink 和删除结果；目录用位图验证完整性。O_PATH 只对 EINTR 重试并计入延迟，修改使用同样的 Go os API 和其标准 EINTR 处理，rename 包含标准库目标 Lstat。

四轮采用 XFS/Bbolt/Pebble/Native 的循环顺序，每个系统在各位置各出现一次；这只平衡位置，没有平衡全部相邻执行效应。每个版本有 8 个准备样本、304 个正式样本，即 19 类×4 系统×4 轮，共 76 个含系统组、每组 4 份；两版合计 608 个正式样本。准备记录不算正式样本。

二进制纯 Go，CPU 为 Intel Xeon Gold 6336Y；caller 与 daemon 都绑定 CPU 0–7、GOMAXPROCS=8，但 CPU 未独占。现有 `/data1` 为 `/dev/nvme3n1` XFS，CPFS 元数据和 Local backend 也位于该盘；原生 XFS relatime，FUSE noatime/nosuid/nodev。未 drop_caches，宿主页缓存为热；小热集每次查询前预热，FUSE Entry/Attr TTL 仍为默认 1 秒，宽集保留正常 TTL 行为。O_PATH 可能由 VFS 服务，实际 FUSE 请求计数在原始样本中。

CPFS 使用 raw、4MiB chunk、4 个写 worker、4 个读 worker、32MiB 读缓存、队列 32；无 staging/writeback/history/metadata-backup，sync-mode=backend，本地默认 cached/write-through，不启用内核 WRITEBACK_CACHE。没有文件 payload、FPGA 或压缩吞吐负载。

真实 FUSE 表中修改速度是 API 返回吞吐，未逐文件 fsync。utility 完成校验后，父进程另同步子目录、夹具和父目录，单独记录等待时间；不能简单加到 API 计时当作连续持久吞吐。XFS 目录 fsync 不保证所有 chmod 子 inode 已持久，CPFS Fsyncdir 则会同步元数据。daemon CPU/计数窗口还包含完整校验和父进程屏障，caller CPU 只包含子进程，不共用 API-only 时间分母。

两轮每种引擎均正常关闭，再用相同命令重开：完整核对 hot/wide 名字集合、无重复或遗漏，每项 Info 成功，且八个预期修改夹具目录均存在、只剩空的 `d000000`。重开工具没有逐字段比较原属性值，属性持久化语义由另列集成测试验证。所有正式样本零错误、close_errors 为空，测试挂载和进程已释放；原始数据与日志保留。独立审计检查矩阵、原始 JSON/stderr 哈希、构建信息、参数、重开及清理，不以结果文件自述代替校验。

批量版整个进程的峰值 RSS：bbolt 408,972 KiB、Pebble 469,272 KiB、native 482,868 KiB；这是进程生命周期高水位，含 Namespace、FUSE 和运行时，不是元数据引擎独占内存。native 同时维护原始 KV 与 Namespace 对象，不能声称省内存。

最终干净产品源码完成全仓 `go test ./...`、`go vet ./...` 和纯 Go build；native 单元/race 覆盖回滚、取消、实际满 512 队列、拆帧、I/O 失败、Close/Compact 排空和检查点恢复。跨导出矩阵覆盖 FUSE/Afero/blk、fixed/CDC、history backend/journal、备份恢复、未知扩展、xattr 和多命名空间；真实 native FUSE 为 7 个顶层测试、18 个叶子项，零跳过。它们不是完整上游 xfstests，也不是分布式跨机一致性证明。Sync 后 SIGKILL 只验证进程崩溃，不等于物理断电。

工作树阶段的集成报告早于最后一次取消处理修改，保留为历史证据；最终集成另以 `integration-final-validation.json` 绑定 `63ffec8` 的产品哈希。完整报告索引及每份 SHA 在配对 JSON 中，不覆盖旧报告。

## 当前限制与后续方向

当前 native 仍是通用 KV 接口下的第一版本：不可变树复制路径，Namespace 另有对象与 children 索引，尚未统一所有权。引擎缓存没有字节预算，日志没有自动回收，显式检查点暂停 writer；不适合仅凭短测就作为长期大规模卷的默认选择。

数据支持继续优化目录分页和 Namespace 提交路径。AVL 节点的缓存局部性、事务准备/COW/WAL 的分配、共享修改门禁与 READDIRPLUS 组装是下一轮应拆开 profile 的候选项；本轮没有各阶段 CPU profile，不能给它们分配精确瓶颈占比。进一步的原生 inode/dentry 紧凑页索引、统一 RAM 对象与分段检查点应以这些测量决定，尚未实现。

本机已有 `/cpfs` 仍使用匹配 schema6 的旧程序；安装二进制、配置 SHA 和挂载行在前后核对一致。不能把新隔离卷的性能与兼容结果归到该生产挂载，也不能原地用 schema7 程序直接打开它。

## 复现入口

微基准创建并删除指定隔离根目录下的私有临时子目录；以下只测引擎/Namespace，不挂载文件系统：

```bash
mkdir -p /data1/my-owned-metadata-bench
CGO_ENABLED=0 GOWORK=off GOMAXPROCS=8 \
  COMPACTFS_META_BENCH_ROOT=/data1/my-owned-metadata-bench \
  taskset -c 0-7 go test ./fs/meta -run '^$' \
  -bench '^BenchmarkMetadataEngines$' -benchmem -benchtime=1000x -count=3 -cpu=8
```

真实 FUSE 对照脚本、辅助 Go 源码、二进制、精确命令和逐样本日志保留于上述自有目录并绑定 SHA；不将运行数据提交到仓库。新建卷可通过 `--metadata-engine native` 或 `storage.metadata_engine = "native"` 选择；已有卷先停止导出，按[迁移说明](metadata-native.md)迁移到新路径。
