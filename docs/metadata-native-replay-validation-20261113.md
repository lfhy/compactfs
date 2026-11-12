# native 启动回放私有节点复用：2026-11-13

同一份 1,578,344,322 字节 WAL，三轮暖页缓存对照中，`meta.OpenNative` 中位耗时从 **32.714 秒降到 13.810 秒**，配对中位约 **2.370 倍**。六次完整 KV 摘要相同，正常 Close 后 WAL 大小和 SHA256 均未改变。[逐例数据、版本及验证摘要](metadata-native-replay-validation-20261113.json)保留精确数值和外部证据摘要。

这项改变只减少尚未发布的回放 AVL 路径复制。它没有测量日常 FUSE 修改吞吐，不能据此缩小或抹去[删除操作与 XFS 的差距](metadata-typed-unlink-performance-20261113.md)。

## 实现与恢复边界

旧实现对回放中的每条修改做完整路径复制。现在 `nativeReplay` 从空根开始，以一个局部 `nativeTreeOwner` 贯穿检查点和后续完整帧；没有外部读者或回调，允许连续复用这棵私有树。owner 不交给之后的 writer，进程唯一代数及耗尽回退机制继续防止后续事务改动已发布旧根。

每帧仍先完成长度、版本、CRC、连续序号和全部操作解码，再应用修改。完整坏记录或损坏检查点仍拒绝打开，不截掉错误；只有检查点之后的物理不完整尾部可截到上一完整帧。Open 仍在文件和目录同步成功后才构造 Engine、启动后台任务。WAL/schema、512 队列、256 回调批次及所有确认边界不变。

这是共享 native 引擎的打开路径，FUSE、Afero、blk 不新增开关；其他引擎不受此变更影响。普通 Update 的异步接受与显式 Sync/Close 的持久化仍按[原有契约](metadata-native.md)区分。

## 对照方法

基线是干净 `a79141d1d0f852c3f1f00c18f38dbffcb6483f44`，Go 运行时代码与 `8fdd3b8` 相同。候选在隔离 worktree 上修改一个运行时文件并增加两份测试/基准文件，构建时如实记录为 modified。原始 patch SHA256 为 `a2cabe0f79e601cb75212426909a4c9e70f1d754c54f71c19711bd41a4c0c2c2`；报告文档随后加入，Go 源码保持与测试、计时版本一致。

同一份外部 helper 源码分别在两棵树中构建，两个 ELF 和 752/754 个 Go/mod/sum 输入的摘要保存在 `build-binding.json`。主机为 Xeon Gold 6336Y、96 逻辑 CPU，Go 1.26.0、CGO=0；`/data1` 是 `/dev/nvme3n1` 上的 XFS。每个进程限定 CPU0–7、GOMAXPROCS=8，这不是独占 CPU 预留。GOGC/GODEBUG 沿用未设置的环境，不强制 GC 或修改异步抢占。

数据来自已经正常关闭的原正式删除测试卷。原 WAL 只读复制一次到新建的隔离目录，副本先完成文件 fsync、空 owner.lock 的创建和 fsync、目录同步；所有计时前均已完成这些准备。每例使用同一个副本目录，启动新的 helper 进程，并先完整 SHA256 预读暖页；不清宿主全局缓存。

三轮顺序为 AB、BA、AB，共六个独立进程。wall 只包住 `OpenNative(existingDir, NativeOptions{})`，包括其原有 replay、fsync 和 Engine 初始化；进程启动、预读、全 KV 校验和 Close 不在 wall 内。CPU 使用 RUSAGE_SELF 的 user+system 差值，分配/GC 使用 MemStats 差值，两者外夹少量测量开销。所有 fsync 边界保持默认。

## 实测

| 轮次/顺序 | 旧版 Open，秒 | 新版 Open，秒 | 旧版 CPU，秒 | 新版 CPU，秒 |
| --- | ---: | ---: | ---: | ---: |
| 1 / AB | 32.713535 | 13.809860 | 87.376690 | 17.051345 |
| 2 / BA | 32.772490 | 13.825581 | 87.626900 | 17.105474 |
| 3 / AB | 32.683715 | 13.793292 | 87.449474 | 17.047428 |
| 中位数 | 32.713535 | 13.809860 | 87.449474 | 17.051345 |

| Open 外夹指标中位数 | 旧版 | 新版 |
| --- | ---: | ---: |
| 累计分配，字节 | 34,262,244,488 | 4,973,476,216 |
| 分配次数 | 513,333,189 | 55,696,227 |
| GC 次数 | 743 | 100 |
| Open 后进程生命周期 RSS 高水位，KiB | 235,544 | 229,496 |

配对的新版/旧版耗时比中位数为 0.422023383，即耗时降低 57.798%；CPU 比为 0.195147527，分配字节比为 0.145159090。RSS 是 Linux 进程生命周期高水位，含启动和预读，不能称为单独 Open 的精确峰值。不能把累计分配当作驻留内存。

六例全部 exit0、正常 Close，没有失败或重跑。计时外使用 public View/BucketReadTx/ForEach 遍历全部五个 bucket、200,039 条记录，以长度分隔的原始 bucket/key/value 计算摘要；每例均为 `ce2af0f14199d326e1988adff9fb544761c0d88f0fcf34a781180480a662b0d6`。原 WAL 与所有样本前后的副本 SHA256 均为 `f73d7961fe26e8c5c55043cd4d051120d83ae91456cc3289576112afdc3d58cc`。

这是一个 WAL 的三轮暖态对照，AB/BA/AB 也不是完全顺序平衡；没有冷盘、CLI 挂载就绪、FUSE API 或 XFS 吞吐样本，不作统计显著性和跨工作负载推论。新增 `BenchmarkNativeReplay` 提供三种可复现构树形状，但本轮没有运行该微基准，不用它补充实机样本。

## 正确性与来源

新增 13 个测试叶子覆盖多帧检查点、六类迟发损坏、四种尾截断、真实 Open/View/Update/重开旧根隔离和局部 owner 耗尽回退。独立只读审查 32 项通过，没有增加全局 allocator 注入接口。

同一份 754 输入源码通过全仓纯 Go test、vet、trimpath build，七个相关包 race，以及八组真实挂载的普通/race 回归。全仓有 2,372 个通过事件、26 个可选跳过；相关 race 有 1,449 个通过事件、24 个可选跳过；两次挂载回归各 70 个通过事件、59 个叶子、零跳过。通过事件包含父组，不是独立用例数。本轮未重跑完整上游 xfstests。

外部原始资料均保留，摘要和完整 SHA256 在随附 JSON：

- `/data1/compactfs-native-open-dmo_4q_l/`：helper、runner、计划、六份原始样本、构建清单、summary/report/receipt。
- `/data1/compactfs-native-replay-wmown1m3/`：原始候选 patch/source seal、目标测试及 `root-checks/validation.json`。
- `/data1/compactfs-native-replay-independent-i6kz2ead/review.json`：独立审查。

计时前后原 WAL、Go 源码、helper ELF、生产二进制/配置及 `/cpfs` 挂载身份均保持一致。所有打开操作只针对本轮副本；没有安装候选、改生产卷或修改宿主缓存策略。
