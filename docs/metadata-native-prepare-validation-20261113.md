# native 事务准备暂存复用：2026-11-13 验证

多回调组的准备分配和耗时减少，真实 FUSE 删除吞吐没有确认一致收益。P1/P16 三轮配对中位变化为 +0.67%/+0.32%，两组均有反向轮次；同轮 XFS 仍快约 2.70/2.32 倍，尚未达到目标。精确数字、逐轮比值、18 个样本及原始证据 SHA 见[机器报告](metadata-native-prepare-validation-20261113.json)。

## 修改与版本

[native 提交器](../fs/meta/native_queue.go)在一次 prepare attempt 内复用一个 callback-scoped Tx。每个成功回调先复制操作描述符到独立 batch backing；下一回调清除暂存引用，容量不超过 64 时复用，超过则丢弃。各回调重新设置 root/context/bytes，owner 的只读遍历冻结状态继续保留；失败重试使用全新 attempt，不跨引擎或 attempt 建池，不清除不可变 value 字节。

基线是干净 `25beaa94c04aa8ec448bf92e4862c67cbf9f0ce6`；候选是该基线加冻结补丁 `47526b8d808d599eae4ff59a68ef7be907259976193d38c0832871f8f941b6a5`，测量时尚未提交，不称干净 release。两版都已有[启动回放优化](metadata-native-replay-validation-20261113.md)。本步不改 WAL/schema、队列 512、批次最多 256、100µs 收集窗口或同步确认，不新增配置；共享引擎供三种导出使用。

## 仅准备阶段的微基准

六个独立进程，AB/BA/AB 三对，每进程完整运行十组，`-benchtime=1s -count=1 -benchmem`。CGO=0、GOWORK=off、GOMAXPROCS=8、CPU 0–7，GOGC/GOMEMLIMIT 未设置。同一十万空文件、200001 个 inode/dentry/父目录键的不可变根；fixture、预编码和完整旧根/最终键值核对在计时外。

计时只含 `prepareUpdates`，不含队列准入/唤醒、收集定时器、WAL 编码/追加、fsync、Namespace 或 FUSE。表中 ns、B、alloc 都是**整个回调组**；时间变化为逐轮候选/基线比值的中位数，负值表示更短。两列组中位数之比不代替配对结果。

| 回调数 / 形状 | ns/组中位数，旧 → 新 | 配对时间变化 | B/组，旧 → 新 | alloc/组，旧 → 新 |
| --- | ---: | ---: | ---: | ---: |
| 1 / 异步 Put | 1,352 → 1,366 | +0.81% | 1,440 → 1,440 | 26 → 26 |
| 1 / 异步 unlink 三操作 | 3,604 → 3,612 | +0.22% | 4,120 → 4,120 | 67 → 67 |
| 4 / 异步 Put | 5,024 → 4,873 | -3.16% | 5,616 → 5,280 | 97 → 91 |
| 4 / 异步 unlink 三操作 | 11,242 → 10,694 | -4.70% | 10,864 → 9,664 | 170 → 158 |
| 16 / 异步 Put | 13,357 → 12,283 | -8.12% | 11,056 → 9,376 | 197 → 167 |
| 16 / 异步 unlink 三操作 | 32,391 → 29,482 | -8.77% | 22,480 → 16,480 | 332 → 272 |
| 256 / 异步 Put | 172,349 → 152,662 | -11.37% | 106,928 → 78,368 | 1,883 → 1,373 |
| 256 / 异步 unlink 三操作 | 434,248 → 382,773 | -11.79% | 249,744 → 147,744 | 3,463 → 2,443 |
| 1 / 同步 Put | 1,324 → 1,344 | +1.51% | 1,424 → 1,424 | 25 → 25 |
| 1 / 同步 unlink 三操作 | 3,570 → 3,578 | +0.25% | 4,104 → 4,104 | 66 → 66 |

单回调分配未变，不能称所有小事务无回退：同步单 Put 三轮时间变化为 +1.13%、+2.05%、+1.51%，配对中位回退 1.51%。各组完整三轮比值保留在 JSON；三对、顺序 2:1，不作统计显著性声明。

## 同盘真实 FUSE 删除

基线/候选/XFS × P1/P16 × 三轮，共 18 个固定样本。每例新建 300000 个空文件并只调用一次 `syscall.Unlink`/名字，不重试修改；另有始终校验的十万文件基集。总计 540 万次成功、0 错误，最短 API 窗口 3.260 秒，全部超过 2 秒。没有失败替换、续测、短窗补跑或附加 profile。

所有 CPFS 例使用同一新 native 卷，XFS 位于同一 `/data1` 文件系统，路径等深等字节长、同一热点父目录。CPU 0–7/GOMAXPROCS=8；raw、4MiB chunk、本地 worker、无 history/staging/writeback、backend 模式、独占内核元数据缓存、cached I/O、默认 PLUS。helper 三条件统一 `GODEBUG=asyncpreemptoff=1`，daemon 环境不变。P1 的版本顺序 AB/BA/AB，P16 为 BA/AB/BA，三条件轮换位置；并发先后顺序为 1→16、16→1、1→16。

| 并发 | 基线 ops/s 中位数 | 候选 ops/s 中位数 | XFS ops/s 中位数 | 配对候选变化 | 配对 XFS/候选 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 33,873 | 33,933 | 91,392 | +0.67% | 2.70× |
| 16 | 27,678 | 27,771 | 64,554 | +0.32% | 2.32× |

P1 各轮变化为 −3.72%、+0.67%、+3.64%；P16 为 +0.32%、+4.97%、−5.70%。混合符号和近零配对中位数不足以证明 FUSE 提速。daemon+helper 的观察 CPU 中位数分别为 39.64→38.94µs/删除、56.37→56.19µs/删除，各轮也有反向变化；保留 `/proc` tick 精度和诊断边界，不作函数成本或稳定 CPU 收益归因。

API 计时排除准备/预检、目录 fsync、后验、启动和关闭。`prepare_seconds` 含完整数据集验证，不是纯创建速度。CPFS 目录 fsync 经 Fsyncdir→SyncMetadata→Engine.Sync；XFS 对自身目录 fsync，不能称相同 journal 策略或逐文件持久确认。CPFS 每次正常换代重开核对全部删除缺席及基集不变；XFS 是重开目录，不是重挂宿主文件系统。

## 完整性与证据边界

候选 756 个 Go/mod 输入在六项检查中保持不变：全仓 test/vet/build、七包 race，以及八组真实 FUSE 普通/race 均通过；普通/race 挂载各 70 个通过事件含父组，不是 70 个独立叶子或完整 xfstests。两项新增准备边界测试和已有 owner/取消/帧失败/恢复测试保留；独立源码审查 38 项通过、0 阻断。

正式 13 代 daemon 全部普通卸载且观察到 wait=0；全部目录 fsync、后验和重开校验通过。780 个源码/ELF/生产文件绑定及终值 PID/socket/mount 守卫通过，生产挂载和配置保持原状。六项 FUSE 计数没有 UNLINK、内部 Lookup 或 NodeID；成功 API 数不冒充服务端 UNLINK 回调计数。

外部原始目录：

- 微基准：`/data1/compactfs-native-prepare-micro-5bkuwvmp`，raw SHA `52d9cae3a26e0fac5d9c6a76ff14200af52891819396eb12cb817ce0661302e4`。
- 正式 FUSE：`/data1/compactfs-native-prepare-formal-z4l6mjgy`，raw SHA `dbcd397a46617e942854dc3a167eba8157c9ce8726e93108e55ec550c0488bef`。
- 六项验证 SHA `f440f963b9efc2e97e1dd031936eba9e87aeb716addde6cb26760f75ebf40bc3`；独立审查 SHA `00f5c8b6b9d7d72b5a17b3c14703aa0a3c89bb219af6b80c97c5bed7fa5e5372`。JSON 另存 runner/plan/ELF/每份 API 日志及外部最终 receipt 的完整引用。

同一 CPFS 卷的 WAL/allocator 会随样本增长，并非每例恢复相同数据库快照；CPU affinity 不等于独占 CPU。这里是空文件、热点目录、三对有限样本，不推导其他数据集、所有 metadata 修改或数学上限。较早 typed-unlink 的启动失败/续测另存原报告，不混入本轮一次完成的结果；尚未达到 XFS 的差距继续保留。
