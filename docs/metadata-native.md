# 原生元数据引擎

[父目录布局对照](metadata-parent-geometry-diagnostic-20261114.md)保留单父/16父的八个实际FUSE/XFS窗口和完整验证。分散布局同时改变父锁、单目录基数、属性失效和引擎局部性，不把其1.52–1.67倍吞吐变化当作native单点优化收益；split更多GETATTR只作为后续缓存假设，运行时和持久边界未变。

[CREATE客户端内核等待诊断](metadata-create-client-wait-diagnostic-20261114.md)补充实际helper栈：同父目录P16在进入daemon前等待VFS父写锁，另有FUSE回复等待。这只改变当前负载的排查优先级，不推导引擎不存在瓶颈、纯锁时长或XFS差距比例；单父/多父对照仍待测，native运行时和持久边界未变。

`BenchmarkNativeCommitEncodeCallbacks` 在相同实际Create3Put/4Put回调上测完整RAM提交路径，包含准备、编码/CRC、假Write和根发布，排除队列、磁盘/fsync与FUSE；时钟外核验原回调、旧/新根及实际frame。[原帧内WAL合并筛选](metadata-native-wal-coalescing-validation-20261113.md)的六个多回调CREATE编码字节虽减14%–39%，提交耗时均未过门槛，因此候选未合入。当前编码器仍保留原操作流，基准结果不表示持久吞吐。

`--metadata-engine native` 选择项目自己的本地事务引擎。在线查询、更新、恢复和日志压缩不调用 bbolt/Pebble；默认新卷仍使用 bbolt。它复用当前 Namespace、schema v7、history 和复制批次，不另建一套文件语义。

## 设计取舍

XFS 使用 WAL 保证元数据修改的原子性和可恢复性，并通过延迟日志降低重复记录开销；ext4 的 journal 同样区分事务提交与最终位置写回，fast commit 记录可恢复的增量。参见内核的 [XFS 日志设计](https://docs.kernel.org/filesystems/xfs/xfs-delayed-logging-design.html)与 [ext4 journal](https://docs.kernel.org/filesystems/ext4/journal.html)。这里借鉴内存索引、事务日志、检查点和明确同步边界；不实现 XFS/ext4 的磁盘布局、空间分配器或内核 VFS。

```mermaid
flowchart LR
    N[共享 Namespace] --> Q[有界 512 项事务队列]
    Q --> T[私有事务修改集与合并]
    T --> W[顺序追加完整事务日志]
    W --> I[短锁原子发布 AVL 有序索引]
    I --> R[点查与有界目录分页]
    W --> S[显式 Sync / 周期 fsync]
    I --> C[离线维护 Compact 检查点]
    C --> W
```

- **内存有序索引**：bucket 前缀与键组合保存在 AVL 树中，目录使用 parent+name 的现有编码；分页直接 seek，复杂度为 O(log N + 页大小)。已发布节点不可变，View 捕获树根后继续看原状态。同一次批量准备的前四次修改沿用逐路径复制，第五次起分配私有代数；之后首次触及复制路径，后续回调可复用本轮私有节点。不原地修改读者能看到的节点。
- **顺序事务日志**：一个事务同时修改 inode、dentry、父目录时间、chunk 或 xattr。回调在同一次私有准备树上顺序执行，各自保留独立修改记录和事务上限；完整记录写入后才原子发布最终引擎索引。同组小事务合为一个 WAL frame；大组按回调边界分帧，不拆单个事务。同步回调失败不发布该回调；已接受的异步回调失败则 poison 并由后续 Barrier/Sync 报错，不能静默丢弃。
- **读取与 I/O 分离**：writer 串行，RAM 读锁不跨日志写入、fsync 或检查点 I/O。引擎 Update 等待日志写入，Namespace 普通修改通过容量 512 的队列接受后发布 RAM，仍不表示掉电持久。后台 writer 用 100µs 窗口收集最多 256 个回调，同步操作立即结束收集。
- **故障停止写入**：已接受的异步回调、日志追加或同步失败后记住错误，后续修改和同步返回失败；同步回调拒绝只移除该回调，不使引擎停止写入。不以静默重试或截断掩盖写入失败。
- **可恢复格式**：引擎目录内保存版本化日志和稳定的进程锁；CPFSNAT1/NTX1 使用 CRC32C 校验头及事务，校验长度与连续序号。仅物理不完整的末尾允许截断；完整坏记录拒绝打开。检查点头记录必须完整的结束位置与批次数，检查点缺失尾部不能当成普通 WAL 尾部丢弃。恢复不接受半个多键事务，不自动读取旧 LogEngine 格式。
- **检查点**：`cpfs compact` 将完整活跃键空间分批写入同目录临时文件，同步后原子替换并同步目录。此版本检查点串行阻塞修改、允许引擎 View 和 Namespace RAM 属性/目录读取；显式同步需等待。没有自动阈值触发，也没有增量后台检查点。

私有节点的所有权代数与 AVL 高度共用一个 64 位字段，不写入 WAL。代数在进程内跨引擎唯一，遍历开始前丢弃当前代数并重新计数，后续启用复用时领取新代数，确保 `Range`、`ForEach`、`Buckets` 的回调内修改和嵌套遍历仍使用各自冻结的快照。代数耗尽后退回逐路径复制，永不循环复用；回调失败或追加前取消重试时，从已发布树重新准备。同一准备 attempt 的 Tx 连续保留 owner 状态，前四次修改不另分配 owner 对象或申请全局代数；WAL frame 只保留不可变修改记录，不保存会被后续回调修改的中间树根。amd64 节点仍为 64 字节；32 位平台的字段布局会增大，本轮性能验证仅覆盖 amd64。

启动回放同样只构造尚未发布的私有 AVL：一个局部 owner 贯穿已校验的检查点与后续完整 WAL 帧，复用路径而不改变记录格式。完整帧的长度、连续序号、CRC 和全部操作解码通过后才应用；坏记录仍拒绝打开，物理不完整尾部仍只截到上一完整帧。回放没有外部 View 或迭代回调，不需要逐帧冻结；owner 不传给后续 writer，后续准备继续领取不同的进程唯一代数，耗尽沿原规则退回路径复制。Open 仍在回放和文件/目录同步成功后才发布引擎、启动后台任务。这一步只针对启动构树的分配，不减少 WAL 读取、校验、Namespace 装载或普通 API 的确认工作。

目前引擎原始键值与 Namespace 都保留 RAM 索引，内存随活跃元数据增长；`metadata_cache_bytes` 只约束 Pebble block cache，对 native 不构成内存上限。日志在显式 Compact 前保留历史修改，启动需要重放；需要在维护窗口管理日志体积。后续可以统一 inode/dentry 的对象所有权、做分段日志和后台增量检查点，但这些尚未实现。

当前单个 key 上限 1MiB、value 上限 64MiB、事务 payload 上限 128MiB、单事务最多 1048576 条修改；超限事务拒绝发布。批量导入和检查点分批执行，调用方整卷 Save 仍需满足单事务上限。同步失败的完整事务可能在重开后出现，失败回复不保证未执行；不要自动重试非幂等修改。恢复依赖底层 fsync 的存储保证，不能区分已确认 WAL 后来被外部截短与未完成写入尾部。

提交器逐帧编码和写入，一次只保留一个编码 frame。队列的 512 项是回调数量上限，不是整个引擎的内存额度；已准备的不可变值、COW 树和 Namespace 仍占内存。

每次私有准备 attempt 只持有一个 callback-scoped Tx，顺序回调分别重置上下文、树根、字节计数与操作长度，保留本 attempt 的 owner 冻结状态。操作暂存切片从 nil 按需增长；成功回调先将描述符复制到独立的 frame backing，下一回调前再清空暂存引用。容量最多保留 64 个描述符，超过即丢弃该暂存 backing；这不限制合法大事务或已准备 frame/value 的内存。最后一个回调结束后随整个 attempt 释放，不跨 attempt 或引擎建池；失败重试仍重新准备完整 attempt。不可变 value 字节不会被清零，队列、WAL 和同步确认规则不变。

## 配置与确认边界

```toml
[storage]
metadata = "/data1/compactfs/meta-native"
metadata_engine = "native"
```

SDK 通过所有导出共用的 `option.WithMetadata(meta.Options{Path: path, Engine: meta.EngineNative})` 选择；FUSE、Afero 和 blk 不各自实现引擎。CLI 的 `[block.storage]` 使用同名选项。

Barrier 等待此前接受的队列更新可见，不执行 fsync。同步 Update 成功入队后等待 writer 决定；开始追加前取消可拒绝，开始追加后不再用请求取消覆盖提交结果。异步更新一经接受即使原 context 取消也必须执行。Close 停止同步任务、封闭准入、排空队列，再同步并释放资源；Compact 也先封闭准入并排空队列，防止切换丢更新。

默认每 50ms 请求一次后台 fsync，调度或设备阻塞时不承诺严格延迟上限。SDK `SyncAlways` 对每个提交批次同步，Engine.Update 等待完成；Namespace 的 UpdateAsync 仍只确认接受，逐次持久需显式 Sync。`SyncNever` 仍在显式 Sync/Close 同步。文件 fsync、local/backend sync 和集群多数派提交沿原确认边界执行；不能将普通 API 返回速度作为持久事务速度。

已有卷需要停止导出并迁移到新路径；不能只改变原库的引擎配置：

```bash
cpfs metadata migrate --config /etc/compactfs/volume.toml \
  --metadata /data1/compactfs/metadata.db \
  --to /data1/compactfs/meta-native --to-engine native
```

通用导出、备份与恢复继续使用原有二进制 bbolt 交换镜像，保留未知扩展 bucket、多命名空间、硬链接、xattr、历史和稳定 inode；因此项目依赖中仍有 bbolt，备份冷路径仍会调用它。在线 native 引擎自身不依赖数据库实现。

## 验证范围与性能解释

引擎契约需要覆盖事务回滚、读取所有权、范围游标、锁冲突、尾部恢复、完整记录损坏拒绝、写入错误、检查点重开，以及 Sync 后 SIGKILL。跨导出回归复用相同 schema，并核对备份恢复、fixed/CDC、history 与真实内核 FUSE 行为。单元与选定挂载测试不代表完整 xfstests 已通过。

当前 `LookupAttr` 原本就在 Namespace RAM 中。替换引擎不会自动消除 FUSE 请求、READDIRPLUS 编码、内核 dentry 管理或 `ls -l` 的 xattr 查询；原有与 XFS 的差距见[同盘实测](metadata-xfs-comparison-20261112.md)。Range 为回调复用本次调用独有的 key/value 缓冲，回调不得跨迭代保留借用切片；Get 仍返回独立字节。嵌套 Range 有独立缓冲，回调写入不污染不可变树。

`BenchmarkMetadataEngines` 分开测同一 Engine 事务、Namespace 修改和目录分页。[两轮实现与实测](metadata-native-validation-20261112.md)记录 608 个真实 FUSE/XFS 正式样本及各轮 45 个微基准样本：批量提交和 Range 缓冲减少了首版开销，但多数端到端操作仍未超过 bbolt，与原生 XFS 仍有明显差距，当前保留为可选引擎。

[私有索引节点复用验证](metadata-native-ownership-validation-20261113.md)另外记录同十万文件32个四轮真实 chmod 样本：P1持平、P16组中位提高4.29%，仍比同轮XFS慢6.17/11.19倍。新增路径只减少未发布批次的索引复制，不改变WAL或同步确认；小事务微回退和额外386既有依赖失败保留。

[CREATE 可见 WAL 帧诊断](metadata-create-visible-wal-diagnostic-20261114.md)只读六份既有完整日志，目标创建全部为四Put，六例每目标帧CREATE数的中位均为4。singleton目标帧不足0.3%，其中CREATE不足总数0.063%；保留含零bin的完整直方图与按帧/按CREATE两个分母。这里只观察已提交原始帧，不能恢复空回调、失败尝试或完整prepare分组，不据此推导队列等待、CPU因果或新吞吐；引擎策略未改。

[CREATE前台等待诊断](metadata-create-wall-trace-diagnostic-20261114.md)补充固定短窗的真实Go trace：P1/P16的parent_wait和enqueue_wait没有阻塞Waiting，同父目录CREATE在daemon最大在途1。这里的队列region只覆盖准入、callback只覆盖update.fn，不能推成整次WAL/持久化成本或长时间反压结论；trace扰动和内核边界另列，native策略未变。

`BenchmarkNativeReplay` 单独测已有日志的 ReadAt、校验、解码及构树：三个形状分别为十万键有序/打乱检查点，以及4096活跃键上的十万次混合修改。数据准备与最终键值核对不计时，不含 Open/Close 的 fsync、Namespace 装载或 FUSE；已写入的样本具有暖页缓存，不声称冷盘恢复速度。可用 `COMPACTFS_META_BENCH_ROOT` 指向自有目录。

[启动回放对照](metadata-native-replay-validation-20261113.md)用同一份1.58GB既有WAL做三轮暖态 public OpenNative：中位32.71秒降至13.81秒，六次完整KV/WAL验证通过。该计时包含原有fsync和引擎初始化，不是上述微基准，也不能换算成日常API或FUSE吞吐。

`BenchmarkNativePrepareCallbacks` 单独测内存准备阶段：同一十万空文件的 inode/dentry 索引，每组固定 1/4/16/256 个已接受异步回调，分别为单 inode Put 和空文件最后 unlink 的三操作形状；另列单回调同步控制。每次从同一旧根开始，fixture、预编码输入和全键结果/旧根核对不计时。ns/op、allocs/op 是整组回调，另列 ns/callback；不含排队、定时器、WAL 编码/写入、fsync 或 FUSE，不据此声称端到端收益。

`BenchmarkNativePrepareCreateCallbacks` 另外捕获实际创建的3Put/4Put回调，保留 allocator Get 与高水位写入分支，分别测1/2/4/16回调，另有同步、随机、空回调和Range冻结控制。结果与旧根全键、frame操作顺序/值核对在时钟外，仍只测准备阶段。[多回调提前复用对照](metadata-native-early-owner-validation-20261113.md)完成12项微筛及18组36个真实FUSE/XFS窗口：多回调CREATE准备时间下降约7%–34%，但真实CREATE P1/P16仅+0.71%/+0.80%，UNLINK P16一对回退6.91%，未达到预设采用门槛。该运行时候选未合入，前四次functional COW策略保持；保留基准及小批次冻结/重试契约测试。

[准备暂存复用实测](metadata-native-prepare-validation-20261113.md)保存十组微基准的六进程对照及18例同盘真实删除。多回调准备分配减少，但同步单Put时间配对中位回退1.51%；FUSE P1/P16变化仅+0.67%/+0.32%且各轮符号混合，不能确认端到端提速。同轮XFS仍快约2.70/2.32倍，当前目标尚未达到。

[同一ELF的MemoryEngine对照](metadata-fuse-memory-engine-diagnostic-20261113.md)以实际CLI/core/FUSE完成12个独立新卷、360万次删除。现有同步map引擎相对native的P1/P16配对中位为−5.55%/−4.10%，六个配对均负，不能通过该替换提高此负载吞吐。该诊断保留完整Namespace RAM和FUSE路径，Memory不提供持久性，不能作为纯磁盘/WAL成本分解或FUSE性能上限；默认引擎与主线实现未变。
