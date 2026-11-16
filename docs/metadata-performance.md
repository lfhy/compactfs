# 单机元数据性能调查

[当前 native 自然 GC 归因](metadata-native-natural-create-profile-20261116.md)完成原版P1/P16共1048576次create-close与原卷重开；CPU样本GC约29%–31%、readRequest约14%、native准备约6%。自然分配样本中树节点占比更大，但可能有发布滞后，不能外推wall或提速；没有新A/B或XFS结论。

[大读缓冲新建诊断](metadata-fuse-readpool-allocation-diagnostic-20261116.md)完成bbolt/native、P1/P16四个固定50k create-close窗口，观察到31/86/30/37次大缓冲申请。其量级不能解释全部进程分配增量；未验证GC/P迁移原因或换池收益，没有A/B或XFS吞吐结论。

[native 创建分配水位合并](metadata-native-allocator-validation-20261116.md)在RAM提交阶段省每callback8alloc并缩小WAL，真实50k/native三轮CREATE却未通过采前收益门；36 FUSE/18 XFS共270万次修改及完整重开通过，候选拒绝，V1/V2分别绑定。

[FUSE 请求缓冲池筛选](metadata-fuse-readpool-screen-20261116.md)完成36个FUSE/18个同盘XFS样本：局部每请求省24B/1alloc，真实create/unlink小幅正向、rename方向混合，未采用。保留原sync接口失败、目录fsync和原卷重开边界，命名修改仍明显落后XFS。

[当前 CREATE 分配归因](metadata-create-allocation-profile-20261113.md)及[配对 JSON](metadata-create-allocation-profile-20261113.json)完成262144次创建与两代完整校验；树节点分配占采样字节26.06%，批次描述符扩容6.85%。下一步检查已知多callback的前缀复制与有界描述符复用；两次边界GC和后台尾部使它不能作为精确API成本、吞吐或XFS达标证据。

[父目录协议请求追踪](metadata-parent-request-trace-20261113.md)及[配对 JSON](metadata-parent-request-trace-20261113.json)完成当前 14841fb 的四个 Debug 小窗口。2368 次 GETATTR 全部指向被修改的 job 父目录；P1 回复均为 1h，P16 仅 22 次为零 TTL。本轮不支持通过收窄全局 stamp 消除这组负载的主要请求，保留父目录 prefence；这只是请求归属证据，不测吞吐或内核租约采纳，既有 XFS 差距仍未解决。

[错误转换快路径验证](metadata-errno-fast-validation-20261113.md)及[配对 JSON](metadata-errno-fast-validation-20261113.json)记录已采用的 nil/exact Errno 快路径，减少错误链遍历与转换分配。RAM 收益与真实吞吐分开：正式 CREATE P1/P16 配对中位为 +1.584071%/+0.021322%，mixed CPU/op 为 −3.713253%/−2.225480%；各负向配对仍保留。相对同轮 XFS 仍慢 4.613728/3.421085 倍，UNLINK 也仍有差距，整体目标尚未达到。

[当前 CREATE CPU/cycles 诊断](metadata-current-create-profile-20261113.md)完成两例1130496次创建和完整重开校验。成功关闭仍走Errno反射给出下一步候选；本轮仅诊断，5字节perf控制ACK与无ACK的GoHTTP边界分列，不把累计CPU或旧样本换算成吞吐。

[单链接索引V2真实对照](metadata-inode-links-v2-validation-20261113.md)通过RAM资格及正确性检查，完成同盘18例36窗、20201472次创建/删除与36代正常关闭；创建P1/P16配对中位−1.23848%/+4.55667%，逐对门槛失败未合入，候选创建仍慢于XFS约4.81304/3.55817倍。保留P16组中位之比+9.16611%与配对中位的区别、删除近零、CPU/完整校验边界，不把构造分配节省算成产品提速。

[单链接内联RAM资格](metadata-inode-links-validation-20261113.md)的7组/42行对照中，单链接构造分配减少53–56%，但四别名构造耗时配对中位+9.99909%、分配+28.10%，超过预设回退门槛，停止候选并保留现有索引。没有进入FUSE/XFS吞吐或把内存收益当作产品提速。

[热缓存内核路径采样](metadata-warm-kernel-profile-20261113.md)用冻结runtime194/tool78完成8窗145464320次stat，零metadata RPC仍实际执行FUSE权限/dentry/属性缓存hook；wide窗口FUSE内核self约8.5–9.1%，不是全部吞吐差距的归因。wholehelper周期、self/inclusive与样本限制分别记录，未改产品或权限配置，不替代未加采样器的吞吐对照。

[当前热读对照](metadata-warm-read-validation-20261113.md)完成六项三轮36窗：hot stat为XFS的92.6%/93.4%，宽集89.6%/91.8%，Names116.6%，Info95.7%。stat实际协议请求增量为零，剩余差距未进入Meta；首次访问尚缺匹配对照，命名修改仍有差距。新helper口径、全量预热/字段校验、固定次数及普通关闭重开分别绑定，不与历史绝对速率直接混比。

[Unlink准备预编码对照](metadata-unlink-preparation-validation-20261113.md)的微筛从336→240B/5→3alloc，但18例同盘真实吞吐P1/P16配对中位+0.0081%/+3.6673%，因逐轮门槛失败停止不合入；XFS仍快2.68176/2.12050倍。阶段移动、首次fixture失败及完整回归/关闭边界见报告。

[Go1.26 collector/runtime编译配置对照](metadata-collector-runtime-diagnostic-20261113.md)完成12例360万次删除；P1/P16配对中位+3.21%/+1.68%，P16首轮−5.38%，未达预设逐轮收益/回退门槛，停止此轴并保留默认构建。CPU略降不抵消吞吐失败；完整回归、同步重开及编译合变边界见报告，无同轮XFS。

[当前干净版本 unlink profile](metadata-current-unlink-profile-20261113.md)以 P1/P16 各 30 万次删除重新采集 CPU/cycles，保留完整同步、校验和重开。FUSE 收发、GC 与 native 准备均有 CPU 开销；没有 offCPU、队列满或单锁等待占比证据，不将诊断时长写成吞吐或与旧 profile/XFS 混算。

[目录 GETATTR 有界重读资格](metadata-fuse-getattr-reread-diagnostic-20261113.md)通过普通/race 内核时序回归，但四例自然 P16 对照的 GETATTR 均未减少，两配对变化为 −0.00153%/−0.02443%；未达预定门槛，停止候选、不进入正式吞吐或产品。71 次内部重读的长 TTL 不等于内核实际采纳租约，短窗及启动前脚本失败单列。

[同一ELF的内存引擎对照](metadata-fuse-memory-engine-diagnostic-20261113.md)完成12例360万次删除，Memory/native配对中位P1 −5.55%、P16 −4.10%，全部配对负向；请求数量基本不变。保留内存无持久保证、完整引擎路径合变、12显式ServeDone/6native重开及首个pre-API路径失败，不作为纯磁盘成本或XFS达标证据。

[TryGetattr自然触发诊断](metadata-fuse-trygetattr-diagnostic-20261113.md)中，P1/P16共2600次forced目录stat全部成功，但热窗Try attempts/hits/misses均为0；每代窗口前的一次hit单列。停止候选、不做正式性能或XFS推断，不改产品、reader预算或追参数；资格与真实busy-INTR未执行边界分列。

[真实卷GMAX4/8负结果](metadata-fuse-gmax-real-validation-20261113.md)使用同一干净ELF完成18例540万次删除：P1/P16六个配对全负，中位−5.09686%/−8.66547%，不改默认或追参；159次自有daemon runtime核验与源码maxReaders联动分别记录，不混用旧污染RAM数据。

[Native lastPut负结果](metadata-native-lastput-validation-20261113.md)分开保留V1准备微筛与V2同盘18例真实删除：V2配对中位P1−0.08520%、P16+0.86552%，未通过每轮≥3%的采用门槛，不合入候选；同轮XFS仍快约2.65798/2.17303倍。

[Inline reader RAM诊断](metadata-fuse-inline-reader-validation-20261113.md)保留12例600万次成功属性修改：P1配对中位+7.10%、P16−29.24%，未达门槛不引入产品。备用reader移除同时改变处理并行和缓冲预留，不是单纯goroutine创建成本；阻塞handler取消/NotifyReply风险独立阻止采用，无同轮XFS。

[固定树directRaw控制](metadata-fuse-direct-raw-validation-20261113.md)保留12例670万次RAM修改、CPU及全部配对：P1/P16中位+0.09%/+2.28%，未达门槛，不改写产品bridge。布局/派发合变不作单锁归因，无同轮XFS或动态回收证明。

[runtime-netpoll负向验证](metadata-fuse-netpoll-validation-20261113.md)记录同GMAX8的12例RAM FUSE对照：P1/P16六个配对均回退，中位−13.31%/−11.31%，不采用外部fork。保留CPU窗口区别及实际NB/epoll证据，不把读串行源码事实归因为已证瓶颈，不与受污染GMAX或历史XFS混算。

[GOMAXPROCS探索](metadata-fuse-gmax-exploration-20261113.md)保留24个RAM FUSE样本和CPU/配对数字；因外部枚举进入活跃挂载整组降级为受污染探索，不用于判断稳定收益、调整默认值或改变XFS差距结论。

[native准备暂存复用对照](metadata-native-prepare-validation-20261113.md)区分十组RAM准备微基准与18例同盘FUSE删除：多回调分配下降，单同步Put微回退1.51%；真实P1/P16配对变化+0.67%/+0.32%且轮次符号混合，没有确认FUSE提速，XFS仍快约2.70/2.32倍。

[native启动回放对照](metadata-native-replay-validation-20261113.md)在同一1.58GB WAL上以六个独立进程验证局部私有节点复用，暖态Open中位32.71→13.81秒；包含原fsync/init，不包含Namespace/FUSE，不能换算为日常修改吞吐。

2026-11-13 的[本地独占内核缓存](metadata-kernel-cache-validation-20261113.md)使预热查询接近 XFS，修改仍有明显差距；[native 私有节点复用](metadata-native-ownership-validation-20261113.md)的同轮 chmod P16 提升约4.3%，仍慢于 XFS 约11.2倍。[多FD传输实验](metadata-fuse-clone-validation-20261113.md)只有约0.8%的 P16 配对收益，未引入产品。各报告使用独立数据集，不能混合分母或称当前 HEAD 全矩阵已重测。

[原子删除门禁对照](metadata-typed-unlink-performance-20261113.md)记录同盘18例、540万次成功删除：新版相对旧版单并发配对中位回退3.47%、16并发提升6.47%，仍未达到XFS。保留末例启动超时后只续未执行样本的事实；独立小诊断确认连续删除之间的GETATTR来自父目录，CPU归因另测。

当前schema7版本的三轮同盘XFS对照见[2026-11-12实测](metadata-xfs-comparison-20261112.md)：热集接近原生，宽集查询、目录与修改仍有差距。下文保留2026-11-04的历史源码、数据和逐步优化，不用旧的xattr禁用结果代表当前版本。

本轮先检查现有实现，在独立目录建立基线，再验证可复用的优化。开发阶段不提供旧版本升级路径；schema 变化后创建新测试卷，不修改已有用户数据。
测试数据：`/data1/compactfs-meta-20261104-Th2mUZ`，代码基线 `19a613c`。

## 现有调用链

```text
Linux dentry/inode cache（Entry/Attr 默认 1 s）
  → go-fuse/v2 v2.12.1 的 fs.Node + RawBridge
  → export/fuse.Node.Lookup / Getattr / Readdir
  → fs/core.Attr（合并尚未落盘的 raw 写入大小）
  → fs/meta.Namespace（完整 inode map + parent/name 子项 map）
  → 修改进入有界异步队列 → bbolt 分组事务 → 50 ms fsync / 显式 Sync
```

现有 metadata schema v2 已是紧凑二进制、稳定 inode 和独立 chunk 记录，并非 JSON。
但 dentry 目前只在 RAM 中，数据库 entries 记录带 parent/name；启动扫描全部 entries/chunks 建索引。
OpenNamespace 经 NewStore.Load 后又 Load 一次，存在重复扫描、解码和分配。
Lookup 复制完整 Chunks，即使调用者仅需属性；Getattr 已使用 GetChunk(inode,-1) 避免此复制。
Namespace.List 克隆整个目录的 Entry（含 Chunks）并排序，FUSE 再转换完整 DirEntry 列表并再次排序。
Afero 的 Readdir(n) 首次也加载整个目录和所有 FileInfo，n 并未限制初次工作量。

启用 raw cache 时，core.Attr 调用 stagedFile，给仅被查询的 inode 建立写状态和三个 map；
这会使只读遍历也增长写状态表。Namespace.mu 的全局读锁、结构写锁和 go-fuse inode 生命周期
同样可能影响并发，但需基准区分，不能把所有开销归因于 bbolt。

现有 RawBridge **已经能处理 READDIRPLUS**。当前适配器没有 FileLookuper，桥接器于是逐项再次
调用 Node.Lookup，未复用刚读取的 Entry。当前没有数据库目录游标，也没有有界 L1；完整 map 是常驻索引，
不应把它称作有容量限制的缓存。替换 bbolt 而继续 Load 全量 map，无法兑现低内存目标。

## 阅读的上游源码

- [go-fuse v2.12.1 fs/api.go](https://github.com/hanwen/go-fuse/blob/v2.12.1/fs/api.go)：
  NodeOpendirHandler、FileReaddirenter、FileLookuper、FileSeekdirer、FileReleasedirer。
  [fs/bridge.go](https://github.com/hanwen/go-fuse/blob/v2.12.1/fs/bridge.go) 的 readDirMaybeLookup
  负责 READDIR/PLUS、溢出重放和 cookie；实现 FileLookuper 才能复用目录句柄属性。
  EntryTimeout/AttrTimeout 可以复用 VFS 缓存，但不能通过延长 TTL 掩盖失效或一致性问题。
- JuiceFS 阅读的是 `ef423267a0a3e1636689b6332da286331a101f5c`：
  [pkg/meta/tkv.go](https://github.com/juicedata/juicefs/blob/ef423267a0a3e1636689b6332da286331a101f5c/pkg/meta/tkv.go)
  中 inodeKey/entryKey、doLookup、fillAttr、kvDirHandler/getDirFetcher 将 dentry 与 inode 分开，
  用 parent/name 范围、最后一个名字作为 cursor，并处理 cursor 恰被删除的情况；plus 批量获取属性。
  [pkg/meta/base.go](https://github.com/juicedata/juicefs/blob/ef423267a0a3e1636689b6332da286331a101f5c/pkg/meta/base.go)
  的 dirHandler 只保存当前 batch，顺序读取复用 cursor，非顺序 offset 则重新定位。
  [pkg/vfs/vfs.go](https://github.com/juicedata/juicefs/blob/ef423267a0a3e1636689b6332da286331a101f5c/pkg/vfs/vfs.go)
  将 handler 绑定目录 fh；[pkg/fs/fs.go](https://github.com/juicedata/juicefs/blob/ef423267a0a3e1636689b6332da286331a101f5c/pkg/fs/fs.go)
  的 lookup 分别检查 entry/attr 过期。不能直接照搬其额外缓存和分布式组件。
- [Pebble v2.1.7](https://github.com/cockroachdb/pebble/tree/v2.1.7)：读取 options.go、db.go、
  batch.go、snapshot.go、iterator.go、internal/cache/clockpro.go。
  Get 的 value 必须在 closer.Close 前解码/复制，迭代值也受生命周期限制；LowerBound/UpperBound 与 SeekGE
  可以实现有界目录页。Block cache 复用 SST 解压块，MemTable/WAL/批次与缓存不是同一部分内存。
  **WriteBatch 不是数据库事务**：需要串行化写入检查和提交，多键读取需要 Snapshot，不能仅靠 batch
  防止重名创建、rename 竞争或读到新旧混合的 dentry/inode。

## 缓存选择

| 方案 | 值得验证的收益 | 额外代价和一致性问题 |
| --- | --- | --- |
| Pebble only | 无额外属性副本，直接评估 block cache/MemTable | dentry + inode 通常两次 Get；并发配对须读 snapshot |
| 普通/分片 map | 热读简单；分片可减少锁竞争 | Entry/字符串/指针增加 GC，必须自行限制容量和淘汰；不保留全量索引作为新方案 |
| FreeCache | 固定主要字节区、分片、紧凑编码 | Get 默认复制 value，仍需编解码；条目可被淘汰，修改后必须可靠失效 |
| Ristretto | 计费容量、准入和淘汰适合倾斜热点 | Set 经过异步缓冲，可能拒绝；普通 Del 不足以解决并发旧值回填，不能承担权威读取 |
| BigCache | byte queue 降低逐值指针扫描 | 需配置 HardMaxCacheSize，默认并非严格内存上限；仍有索引及复制开销 |
| Otter | 类型化热点缓存、容量和过期策略 | Go 对象成本仍存在；entry 数上限不等于 RSS 字节上限 |

对应源码：[FreeCache](https://github.com/coocood/freecache/blob/master/cache.go)、
[Ristretto](https://github.com/dgraph-io/ristretto/blob/main/cache.go)、
[BigCache](https://github.com/allegro/bigcache/blob/main/bigcache.go)、[Otter](https://github.com/maypok86/otter)。
先测试 Pebble only；独立 L1 只有在 KV 查询确实成为端到端瓶颈时才考虑接入。

## 基线与复现

[2026-11-04 原始结果](benchmark-metadata-baseline-20261104.json)；主机 Xeon Gold 6336Y、96 logical CPU，
Go 1.26.0、Linux 6.12.0-211.73.1.el10_2.x86_64，`/data1` 是 `/dev/nvme3n1` 的 XFS。
测试卷含 10 万平目录文件、100 万平目录文件、1000×1000 分层文件，共 210 万个零字节文件。
codec=raw，fixed 4 MiB，原有 raw cache/writeback 开启，独立算法进程关闭，自动备份关闭以避免干扰。
seed 只测 create/close 返回；随后显式 compactfs sync，卸载再挂载。

| 场景 | XFS | compactfs 基线 |
| --- | ---: | ---: |
| 10 万集合随机 stat，1 并发 | 509,731 ops/s | 85,296 ops/s |
| 100 万集合随机 stat，1 并发 | 502,996 ops/s | 52,118 ops/s |
| 百万单目录 ReadDir(256) | 5,496,491 项/s | 173,780 项/s |
| 同目录首批返回 | 0.082 ms | 726.93 ms |
| 百万单目录 ls -ln | 4.358 s | 30.371 s |
| 1000×1000 ReadDir(256) | 5,343,867 项/s | 189,538 项/s |

每次随机查询 20 万次，也覆盖 32/64/128 并发；完整延迟 P50/P95/P99 见 JSON。
lookup 使用 openat(O_PATH)+close，可能全在 VFS 命中，不能将其吞吐当成数据库 Lookup。
ReadDir(256) 也是内核自行选择 READDIR/PLUS；目录遍历不是一次一项的独立 syscall。
ls -ln 包含排序、格式化和属性 syscall，输出丢到 /dev/null，避免终端刷新影响。

210 万文件冷进程挂载 5.213 s、就绪时峰值 RSS 1.953 GiB，全部查询后峰值 3.141 GiB。
RSS 包含整个 daemon（全量索引、raw 状态、go-fuse 已引用 inode、mmap 等），不是每条 KV 的成本。
本轮没有 drop_caches：重新挂载只清空该 FUSE 挂载和进程缓存，宿主页缓存仍热；
不能把它称作冷 SSD 读取。XFS 也不是无缓存裸盘基准；未发现可直接使用的 ext4 测试卷。
未影响已有 `/mnt/model` 挂载，所有数据留在新建测试目录。

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o /data1/compactfs-bench .
CGO_ENABLED=0 GOWORK=off go build -o /data1/metadata-bench scripts/benchmark-metadata.go
PYTHONDONTWRITEBYTECODE=1 python3 scripts/benchmark-metadata.py \
  --binary /data1/compactfs-bench --bench /data1/metadata-bench --label before
# 使用输出工作目录，换新二进制复测同一卷：
PYTHONDONTWRITEBYTECODE=1 python3 scripts/benchmark-metadata.py \
  --binary /data1/compactfs-after --bench /data1/metadata-bench \
  --directory /data1/<上一步工作目录> --reuse --skip-native --label after
```

小规模验证可以传 `--small 100 --large 1000 --tree-dirs 10 --operations 1000`。
基准不清理用户卷，也不删除留下的测试证据；重新使用工作目录必须匹配工具自己的归属标记。

## 第一步优化：查询不建立写入状态

已消除 OpenNamespace 的第二遍全量加载，新增 LookupAttr 供 FUSE/Afero 路径查询使用；保留 Lookup
获取完整 manifest 的语义。core.Attr 只检查已有 staged 状态，仍合并未落盘的 size/mtime，不能因为
减少分配而漏报写入。FUSE 改用 NewInode，让内核 FORGET 后释放适配节点；由 bridge 负责登记
Lookup 返回的节点，去掉一次多余的 AddChild。稳定 inode ID 不变，下一次 lookup 可重建。
这些属于共享实现修复，无需新增存储 option；FUSE/Afero/blk 现有选项及同步边界保持原语义。

[同一 210 万文件卷复测](benchmark-metadata-memory-20261104.json)：冷进程挂载从 5.213 s 到
3.811 s（缩短 26.9%）。百万集合单并发 stat 从 52,118 到 51,241 ops/s，差异未显示吞吐改善；
不能将内存修复包装成 stat 加速。完成全部纯查询后 staged_inodes 始终为 0，新增回归测试也验证
1000 个 stat 不创建写状态、并发首次写入和尚未落盘的大小仍正确。

峰值 RSS 为 3.199 GiB，基线为 3.141 GiB，没有降低。当前全量 Namespace map 和内核还在引用的
go-fuse 节点仍占主导；NewInode 只允许 FORGET 后回收，不保证内核立即发出 FORGET。
末次 Go HeapAlloc 2.403 GiB、HeapObjects 21,591,655、GC 23 次，累计 STW pause 6.76 ms。
这些是同一 daemon 的总量，不是每百万 KV 的常驻成本；HeapAlloc 在两次 GC 之间也包含待回收对象。
`compactfs stat --json` 的 memory 字段现在暴露这些计数和 staged_inodes，便于区分后续变化。

纯 Go 全量测试、相关层 race、vet、构建通过。RawBridge 回归用实际 Lookup→Forget→Lookup 验证
节点能释放并以相同 inode 重建；本轮同时完成真实 FUSE 挂载和百万文件重新读取。

## 第二步优化：持久 dentry 与有界目录页

metadata schema v3 新增 `dentries[parent inode | name] → child inode`，与 inode 在同一事务创建、
删除和重命名，启动校验二者一致。chunk 编码、卷 format v2、备份/重建数据路径继续使用原实现。
旧 schema 明确拒绝，不添加迁移和双读。`ReadDirPage` 在名字后 Seek，每次短读事务返回有限属性，
不复制 manifest。异步更新通过 Barrier 与 RAM 可见性对齐；闲置 Barrier 不写事务，分页不 fsync。

FUSE 和 Afero 均逐页读取，默认 256、范围 1..4096；统一设置
`option.WithDirectoryPageSize(n)`、`--directory-page-size`、`[storage].directory_page_size`，
blk 也接受同一配置，但 NBD 没有目录操作。每个句柄保留一页，Afero 的 `Readdir(n<=0)`
仍按调用方要求返回剩余全部 FileInfo。页面之间允许目录修改，不长期保留数据库快照。
cookie 是遍历序号，倒退到很早的旧 cookie 可能重新扫描，内存保持有界；rewind 重新读取。

真实百万挂载发现了必须先修的正确性问题：go-fuse v2.12.1 的 `readDirMaybeLookup` 重放部分
消费的 READDIR 后缀时，如果切换到容量更小的 PLUS 回复，会覆盖 overflow 并遗失后缀。
[失败记录](benchmark-metadata-directory-rejected-20261104.json) 中百万目录只返回 960,498 项，
这些吞吐数据无效。新增 raw 回归覆盖不同 buffer、部分消费和模式切换，另有
`COMPACTFS_TEST_FUSE=1` 真实内核多轮遍历回归。没有改模块缓存或引入私有 go-fuse fork；
`directory_raw.go` 仅处理目录回复，保留最多一条协议回复的 cookie/name，其他请求与
Lookup 登记、引用计数、FORGET 全部交回上游。Lookup 刷新 core 属性以涵盖尚未落盘的大小。

[修正后 210 万文件复测](benchmark-metadata-directory-20261104.json)，所有目录按名称、位图
去重和条目数校验，随机操作也没有错误：

| 场景 | 初始基线 | 有界分页后 |
| --- | ---: | ---: |
| 百万单目录首批返回 | 726.93 ms | 2.302 ms |
| 百万目录完整遍历 | 173,780 项/s | 168,437 项/s |
| 百万集合随机 stat，1 并发 | 52,118 ops/s | 51,678 ops/s |
| 百万单目录 ls -ln | 30.371 s | 33.684 s |
| 1000×1000 完整遍历 | 189,538 项/s | 177,016 项/s |

首批延迟下降约 316 倍，句柄不再复制/排序整个大目录；**完整遍历和随机 stat 没有提速**。
本次增加逐项校验且使用新的独立数据卷，总吞吐的小幅差异不能全部归因于分页。
全进程峰值 RSS 3.270 GiB，依然受全量 namespace 和 go-fuse/VFS 引用影响，不能声称内存问题
已经解决。这一阶段解决大目录首批延迟和句柄内存上界；下一阶段要验证直接访问数据库的方案。
全量 pure Go、相关层 race、vet、构建及真实 FUSE 回归通过。

## 独立 Pebble 原型与缓存实验

已完成[真实实现、百万文件基准与 L1 对比](metadata-pebble.md)。Pebble 在实验包中是权威状态，不加载全量 map；当前主存储路径仍是 bbolt，文件内容引用、quota、backend 备份/重建未迁入实验包。

使用新增名称/位图校验工具也[重新测量了 XFS 与第一步版本](benchmark-metadata-verified-baseline-20261104.json)，避免把漏项当成优化。历史报告保留，首批延迟与完整吞吐分开分析。

## 第三步优化：消除未实现 xattr 的逐文件往返

`compactfs stat` 人类与 JSON 输出新增 `fuse_metadata`：独立 lookup/getattr/opendir/
readdir/readdirplus/getxattr 回调次数。固定原子计数，无文件名字缓存，不写逐请求日志。
READDIRPLUS 为登记 inode 而内部调用的 Lookup 不计为另一条内核请求；其他导出不产生 FUSE 计数。
它表示 go-fuse 实际交给适配器的请求，不是所有 syscall、磁盘读取或应用的命中次数。

[同卷修改前](benchmark-metadata-xattr-before-20261104.json) 与
[修改后](benchmark-metadata-xattr-after-20261104.json)，数据和执行次序相同，均完整验证目录项：

| 场景 | 修改前 | 修改后 |
| --- | ---: | ---: |
| 10 万文件 ls -ln | 3.513 s | 2.065 s |
| 该次 GetXAttr 回调增量 | 100,001 | 1 |
| 100 万文件 ls -ln | 35.368 s | 20.905 s |
| 该次 GetXAttr 回调增量 | 1,000,001 | 0 |
| 百万单目录完整 ReadDir | 173,084 项/s | 169,940 项/s |
| 百万集合随机 stat，1 并发 | 51,200 ops/s | 50,913 ops/s |

`ls -ln` 耗时下降约 41%，纯目录遍历和 stat 没有显示提速。
导出未实现 xattr，原来上游默认按每项返回 ENODATA，应用遍历时仍逐文件查询。
现在返回 ENOSYS；Linux 在首次失败后记住本挂载不支持 getxattr，应用收到 EOPNOTSUPP。
百万案例的 0 是因为此前 10 万案例已经建立了这个挂载级状态，并非首次查询也不需要请求。
机制来自 [Linux v6.12 fs/fuse/xattr.c 的 fuse_getxattr](https://github.com/torvalds/linux/blob/v6.12/fs/fuse/xattr.c)。
真正实现 xattr 时必须移除这个能力应答；目前没有改权限、codec、持久化边界或扩大 TTL。

这一百万目录的 ls 仍产生 41,668 个 READDIRPLUS 请求，独立 Getattr 只有 1 次；所以已利用 PLUS
带出的属性，没有再逐项向 daemon stat。剩余 20.9 s 包括 Linux 返回、ls 本身 syscall、排序和格式化，
不能简单认为每个慢点都在数据库。相同本机 XFS 复测为 4.381 s，差距约 4.8 倍。

随机百万集合的 20 万 stat 中约 191,580 次是独立 Lookup，独立 Getattr 为 0；默认 1 s TTL 和
宽工作集让大部分名称重查。NS 已走 RAM，没有触发 bbolt Get，不应通过加 L1 声称解决它。
真实挂载测试另外确认单个未修改 inode 在 TTL 内连续 stat 不增加 lookup/getattr，内核缓存确实生效。
GetXAttr 能力回归在不同 inode 连续调用 50 次，daemon 最多收到一次；raw 计数回归确认 PLUS 内部
Lookup 不重复计数。全量 pure Go、相关 race、vet、构建及实际百万 FUSE 读取通过。

2026-11-12 的挂载进程元数据缓存、RAM目录、默认PLUS与显式AUTO对照及验证范围见[集成实测](metadata-cache-validation-20261112.md)和[摘要JSON](metadata-cache-validation-20261112.json)。旧报告保留原版本与结果。

[稀疏反向索引RAM负结果](metadata-sparse-links-validation-20261113.md)保存仅硬链接inode分配集合的六进程资格：单名构建省分配、Namespace setup改善，但四别名耗时回退9.31%未过门槛，未采用、未运行挂载矩阵；不将构造期B/op写成RSS或XFS吞吐。

[稀疏索引V2真实对照](metadata-sparse-links-v2-validation-20261113.md)保留RAM通过后的18例36窗：P16创建配对中位+9.21%，P1为−1.51%且逐对门槛失败，未合入；完整记录12个C/B配对、CPU、XFS仍快2.06–4.68倍及全部同步/重开边界，不以局部内存或多并发收益代替整体目标。
