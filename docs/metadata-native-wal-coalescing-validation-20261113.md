# 原帧内 WAL 合并：2026-11-13 验证

本轮不采用运行时候选。六组多回调 CREATE 的编码 WAL 字节减少约14%–39%，但整组内存提交耗时中位均增加，未达到预先固定的至少3%提速门槛。按计划止于RAM筛选，没有候选产品构建或新的真实FUSE/XFS测量；整体XFS目标仍未达到。主线只增加共同提交基准，详细72行、36配对、门槛及证据SHA见[机器报告](metadata-native-wal-coalescing-validation-20261113.json)。

## 候选与正确性

两树基于 `e22bedaec6429b3f879b43c2bf78031244bffa04`。运行时只改 `native_format.go`、`native_queue.go`：每个原prepared frame先完整验证原始操作、数量和128MiB预算，再按完整native key仅编码最后一次操作，保持这些最后操作的原相对顺序。最多64条用栈数组及有界向前查重，更多用局部map/slice；64阈值在首个Go执行及测量前固定，没有看数据后追参。普通 `nativeEncodeFrame` 仍编码全部操作，检查点路径不变。

回调读取与执行、原frame分组/预算/序号、finalRoot、首append前取消、poison和sync边界均保留。不跨frame合并，净空状态仍写最终Delete帧；不修改原ops/key/value，输出frame拥有复制后的字节，局部暂存不建池。FUSE/Afero/blk共用的生产引擎均未改变，无新配置或依赖。

候选独有5组10叶测试覆盖：混合Put/Delete/非UTF8及最后操作顺序、普通编码精确一致；被覆盖的非法原操作/原始超额数量或payload仍拒绝；真实callback读取和前缀迭代、净空Delete帧；原frame边界、部分写失败/尾部截断与重开；实际Scoped复制marker。大于64条分支仅有功能验证，本轮没有性能结果。资格普通基线100叶、候选110叶、候选race110叶全部PASS，0skip/fail；首次执行通过，无重跑。

## RAM 提交筛选

共同 `BenchmarkNativeCommitEncodeCallbacks` 捕获十万空文件基集上的实际Create3Put/4Put回调，调用生产 `commitUpdates`。计时含root/pending/seq/sink重置、准备、锁、编码/CRC、假Write及根发布；不含入队/批次定时器、真实磁盘/fsync、Namespace发布或FUSE。显式SyncNever，假Sync/Close会panic；sync-single-put只是回调形状，不能理解为测到了同步持久化。

fixture/捕获/输入编码及完整旧根、结果根、原回调、NTX1长度/序号/双CRC、实际解码帧、最终键值/顺序、字节及pending检查在时钟外。两树同一基准接受原操作流或严格的最后操作流，同时校验原逻辑结果；不会按候选预设操作数。假Write只保留最后一帧引用，既无后台确认goroutine，也不累积N帧。

六进程顺序B C C B B C；配对为(0,1)、(3,2)、(4,5)，各350ms/cell、count1、CPU0–7/GMAX8、默认GC，纯Go/GOWORKoff/Go1.26。六个多回调CREATE目标要求每格配对中位ns/op≤0.97倍、B/op中位差≤0、每对WAL字节≤0.90倍；其余六控制要求耗时/B/op中位≤1.05倍。alloc计数报告但无独立门槛。全部输入、顺序和门槛在首测前冻结。

| 形状 | 回调数 | 配对耗时变化中位 | B/op差中位 | WAL字节B→C | 物理操作B→C | 门槛 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| create-three-puts | 1 | +0.18282% | +0 | 227→227 | 3→3 | 通过 |
| create-four-puts | 1 | +0.18002% | +0 | 265→265 | 4→4 | 通过 |
| create-three-puts | 2 | +0.31000% | -64 | 418→360 | 6→5 | 失败 |
| create-four-puts | 2 | +0.25176% | -96 | 494→398 | 8→6 | 失败 |
| create-three-puts | 4 | +1.42531% | -256 | 800→626 | 12→9 | 失败 |
| create-four-puts | 4 | +2.18282% | -320 | 952→664 | 16→10 | 失败 |
| create-three-puts | 16 | +6.99929% | -896 | 3092→2222 | 48→33 | 失败 |
| create-four-puts | 16 | +8.23790% | -1792 | 3700→2260 | 64→34 | 失败 |
| sync-single-put | 1 | -1.71278% | +0 | 101→101 | 1→1 | 通过 |
| random-single-put | 16 | +4.28944% | +0 | 1072→1072 | 16→16 | 通过 |
| empty-callback | 16 | -0.99594% | +0 | 0→0 | 0→0 | 通过 |
| range-freeze-then-put | 4 | -0.04299% | +0 | 296→296 | 4→4 | 通过 |

所有allocs/op配对差均为0。六目标的B/op与WAL门槛通过，但耗时均失败；六控制全部通过。ns/op是整组提交的经过时间，未单独测CPU或分函数归因；B/op受分配器档位影响，不等同WAL字节。编码字节减少也不代表实际磁盘写量或端到端提速。全部负对保留，三轮中位不作统计显著性证明。独立解析复算72行/36配对/12格与根解析全部一致，没有补样或追参。

## 集成与证据边界

主线只新增共同基准，候选编码器和独有测试均留在外部实验树。主线普通/race各100叶PASS、0skip/fail，meta vet和产品build通过；763个Go/module输入与外部基线一致且前后不变，385个运行时输入保持。原跨回调prefix策略测试仍是HEAD原文。构建使用 `-trimpath -buildvcs=false`，实际ELF精确匹配基线 `c92251ef94040cbfc6164a782b808f9e82cf222b0b5d58ad8c1095387666e7f3`，未带入运行时优化。

1534项冻结输入、两测试ELF、资格/微筛/主线QA日志和独立复算分别绑定。生产二进制/config SHA及 `/cpfs`、`/mnt/model` 原始mountinfo均保持，自有进程/session清空。本轮无实际内核回归、完整仓库候选QA、冷盘/数据IO/跨机/断电或完整xfstests，不改写先前XFS基线或现有挂载。

原始数据在 `/data1/compactfs-wal-coalesce-kmwggloz`；机器报告保存路径、SHA和全部配对，不提交运行数据、二进制或候选补丁为当前实现。
