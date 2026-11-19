# 性能指标总览

## 近期可复核基准（更新于2026-11-19）

这里按测量路径汇总最近一次完整结果，各组保留自己的测试日期与版本。本次整理没有运行新硬件基准，也没有将历史结果改标为当前 HEAD。DataVolume 合入后的真实 FUSE 已验证去重与重启功能，尚未测量新版本吞吐；单次功能操作计时不能代替基准。

### 本地五盘数据读写：2026-11-11

来源：[完整报告](xfs-spdk-final-comparison-20261111.md)、[原始 JSON](xfs-spdk-final-comparison-20261111.json)。测量版本 `3a2ee13`，产品 SHA256 `66b9a7c29e776e8b8c0b59b04ae3af7f361c56771ed2ac4283d11d605da2eaf4`；后续去除 SPDK 的验证/部署版本不能替代这个测量身份。当前保留的路径是 Local/XFS 加项目 `backend.Array` RAID0，按对象 key 分布到五个独立文件系统，无冗余。

| 层次 | 持久写 MiB/s | 完整校验读 MiB/s |
| --- | ---: | ---: |
| 真实 FUSE | **6,697.63** | **7,460.49**，CRC32C |
| 不可变对象 API | **9,428.62** | **11,095.40**，长度与 XXH3-128 |

均为完整 wall 吞吐的三轮中位数，不使用较高的 fio 内部速率。Xeon Gold 6336Y、Go1.26、`GOMAXPROCS=96`，每阶段64GiB；FUSE 为32×2GiB、raw/固定4MiB、32并发、fio 1MiB/libaio/QD4/direct=1，每文件 `end_fsync=1`。关闭 raw 写回、编码缓存和自动元数据备份，解码缓存512MiB、ahead=0；FUSE 对象 spool 在 tmpfs，与最终生产持久 spool 不同。读在正常卸载重挂后逐文件 FADV_DONTNEED，再完整 CRC32C 校验，三轮均 verified。没有全局清页缓存或断电验证，不外推为单盘、RF3、Afero 或当前安装配置的吞吐。

### 本地热元数据与 XFS：2026-11-16

来源：[完整报告](metadata-warm-matched-xfs-validation-20261116.md)、[原始 JSON](metadata-warm-matched-xfs-validation-20261116.json)。冻结产品版本 `b1f4ede`，Go1.26/CGO=0；两边同 `/data1` NVMe/XFS，CPU8–15、`GOMAXPROCS=8`。FUSE 为 bbolt、raw/4MiB、本地独占内核缓存，关闭 writeback/编码缓存/history/backup；每次计时前完整预热，进入 fixture 后用相对路径，六轮配对。表中为吞吐中位数及其中位数之比，P 表示调用并发数。

| 100k 文件/目录项负载 | 并发 | compactfs | 同轮 XFS | compactfs/XFS |
| --- | ---: | ---: | ---: | ---: |
| 热 stat，次/s | 1 | **951,562** | 957,450 | **99.39%** |
| 热 stat，次/s | 16 | **5,905,202** | 5,958,442 | **99.11%** |
| 热 readdir，项/s | 1 | **6,999,335** | 6,018,863 | **116.29%** |
| 热 readdir+Info，项/s | 1 | **846,525** | 764,456 | **110.74%** |

计时窗口逐项 LOOKUP/GETATTR/READDIR/READDIRPLUS/GETXATTR 增量均为0，目录仍有 OPENDIR；这是内核缓存命中体验，不是远端或用户态 Meta 的服务吞吐。小热集也有差距：1,024文件的独立新 fixture [复现](metadata-hot1024-fresh-validation-20261116.md)中，P1/P16 为同轮 XFS 的92.69%/93.48%。不把热读比值套用到冷查询或命名修改。

### 命名修改长窗：2026-11-17

来源：[UNLINK 报告](metadata-unlink-publication-validation-20261117.md)与[JSON](metadata-unlink-publication-validation-20261117.json)、[RENAME 报告](metadata-rename-getattr-scope-validation-20261117.md)与[JSON](metadata-rename-getattr-scope-validation-20261117.json)。UNLINK 基点 `324514c`、候选 ELF `4d4d39fe…`；RENAME 归档基点 `9df24dc`、候选 ELF `a0fc48f7…`，完整哈希与逐字重建绑定保存在各报告。下表为已采用候选的吞吐中位数，提升为六轮 A/B **配对比值中位数**，不使用两组中位数之比代替。

| 操作 | 引擎/空文件数/目录数 | 并发 | 次/s | 相对同组基线的配对提升 |
| --- | --- | ---: | ---: | ---: |
| UNLINK | native / 100k / 16 | 1 | **37,060** | +0.73% |
| UNLINK | native / 100k / 16 | 16 | **53,374** | +6.62% |
| UNLINK | bbolt / 20k / 16 | 16 | **55,695** | +6.37% |
| RENAME | native / 100k / 16 | 16 | **32,767** | +37.53% |
| RENAME | bbolt / 20k / 16 | 16 | **33,260** | +33.87% |

标准 `/dev/fuse`、raw/4MiB、独占缓存、无 writeback/编码缓存/backup，CPU8–15、`GOMAXPROCS=8`、Go1.26。API 返回计时与后续目录 fsync 分开，完整预遍历、六轮 AB/BA、普通关闭/fresh 重挂校验。不是逐文件 fsync 吞吐，也不是崩溃恢复验证。

这些长窗/默认 bbolt guard 没有同批 XFS。RENAME 初轮20k/16目录/P16 的另一组同批对照为33,580 vs XFS595,449次/s，中位数之比5.64%；该组仍有明显差距，不能将其 XFS 数据拼接到100k长窗。热 stat 的99%也不能代表命名修改性能。

### Eventual 元数据提交与复制：2026-11-18

来源：[完整报告](eventual-meta-performance-20261118.md)、[原始 JSON](eventual-meta-performance-20261118.json)。干净测试源码 `268ebfb`，运行时实现 `da20597`，测试 ELF SHA256 `e887948099cd0c89989cfc4d014ab2b9c57e64506967e7f2f4745ec32258e30b`。Xeon Gold6336Y、Go1.26/CGO=0、CPU8–15/`GOMAXPROCS=8`，Home 与一个复制副本同机、同 `/data1` NVMe/XFS，保留默认50ms SyncInterval、产品显式 Sync 和真实 HMAC。

| 测量，native | 数据集 | 结果 |
| --- | --- | ---: |
| Home 本地持久提交，P1 | 热点单键256B / 4KiB，各2,000次，三轮 | **13,332 / 5,461 次/s** |
| 单副本后台追平 | 预存100个256B / 4KiB事件，三轮 | **2,444 / 1,047 事件/s** |
| 经单 Gateway 完整复制往返 | 256B / 4KiB，五轮 | **1,801 / 832 事件/s** |
| 完整 RPC 快照重建 | 50k KV、每值128B、镜像8,750,089字节，三轮、每轮3次 | **712.9ms，11.7MiB/s** |

Home 组只生成持久 outbox，没有发送器；后台追平另测逐事件投递、目标 Sync、源 ACK Sync，两组不能合成同时运行的积压增长率。Gateway 是单个本机代理，没有 peers/TLS/物理跨机链路。快照使用磁盘 spool，完整 RPC 重建与只捕获到 discard 的速度分开，表中取各轮平均耗时和吞吐的中位数。这些都是元数据 KV 基准，不包含 chunk/codec、RF3 Data 或压缩卡，不能转换成文件系统/Afero 吞吐。快照使用正式独立重跑，首轮 snapshot/profile 重叠仍在原报告排除记录中。

### DataVolume 验证与旧基准

[DataVolume 功能报告](data-volume-validation-20261118.md)及[JSON](data-volume-validation-20261118.json)验证同一1MiB文件从第二个 FUSE 写入后，三台 Data 的 payload 数量和字节不增长，新增 payload 为0字节；删除首文件后幸存者仍完整可读。它是去重/服务重启功能证据，不是压缩比例、理想 RF3 总占用或新吞吐成绩。

较早的百万文件、NBD、CPU/FPGA 压缩与解码数据保留在下方对应章节；每项以原始报告的日期、版本、缓存和确认边界为准，没有为本次汇总改写历史 JSON。

## 历次优化与验证

[标准 FUSE 通知验证](metadata-fuse-standard-entry-validation-20261117.md)完成普通/race 各6叶18次降权操作，通知后精确拒绝、无通知负控陈旧成功、权限恢复及正常清理均通过；同时修复真实 SDK strict 挂载的 noatime 参数 EINVAL。它是验证夹具和挂载修复，没有新增吞吐样本，也不替代未运行的私有内核候选资格。

[普通 EntryNotify 权限回归编译](metadata-fuse-parent-entry-dac-compile-20261117.md)补齐三引擎的独立通知/无通知负控源码与唯一隔离编译。未来6叶18子进程，内容 oracle 不经挂载路径；控制文件读取可能刷新权限，负控必须仍观察旧权限允许创建。尚未运行，无新增权限或性能结论。

[普通目录项通知修正](metadata-fuse-parent-mask-entry-notify-20261117.md)修复父属性 mask 离线候选误伤普通 INVAL_ENTRY/DELETE 的共享 helper：普通通知恢复完整父属性失效，仅六处已知命名修改使用窄 helper。独立源码核对、一次模块编译及 26 项 ELF 检查通过；未加载、未测性能，不能将候选构建成功当作吞吐改善或权限资格。

[命名修改预热与路径核对](metadata-mutation-timing-audit-20261117.md)确认 GOGC 正式对照在 measure 重挂后、计时前两边都完成全量 scandir+lstat；两轮 mutation 正式 helper 已使用相同 CWD 相对名字。修正“重挂后计时仍冷”的过强解释，保留物理缓存状态及逐请求归因限制；未新增性能样本或改变原筛选结果。

[GOGC100/200 元数据对照](metadata-gogc-screen-20261117.md)完成同一普通FUSE baseline的108样本：GOGC200的CREATE P1/P16配对吞吐−3.56%/−3.08%，p95约+5%，观察内存增加10%–42%，整体拒绝。保持默认100与Green Tea；正式完整性通过，XFS缓存边界及独立复算另列，不将少做GC等同端到端提速。

[父目录权限缓存回归编译](metadata-fuse-parent-mask-dac-compile-20261116.md)补齐实际SDK挂载、MODE/UID/GID与父目录search/write的真实降权探针源码，并完成一次纯Go编译。三引擎51个child阶段和12次ACL拒绝检查均未运行；没有新吞吐或权限资格结论。

[父目录属性通知候选离线准备](metadata-fuse-parent-mask-offline-20261116.md)尝试保留 CREATE 不会修改的父目录权限缓存，同时保留属性版本围栏与其他字段失效。私有内核构建及 26 项 ELF 检查、限定 Go normal/race/vet/build 通过，汇总器原失败和显式复用另列。未来挂载测试仅编译，尚未加载或实际挂载，没有新吞吐样本，不能据源码链路推断 XFS 收益。

[FUSE 固定通知帧正式筛选](metadata-fuse-notify-frame-screen-20261116.md)完成108个同盘FUSE/XFS样本。CREATE P1配对−0.2413%（3/6胜），P16 +4.4939%（6/6）；其余四格改善保留，整体未过采前门，候选未合入。432份完整清单和普通重开通过，API与后续目录fsync分开；采样期间新增外部用户挂载，保留非独占环境与波动限制。candidate/XFS仍18.68%–49.21%，组件零分配不等于XFS达标。

[独立 FUSE 基础模块离线构建](metadata-fuse-coexist-module-build-20261116.md)为冷创建往返优化准备了准确 vendor 的独立命名副本；一次编译/链接及静态 ELF 检查通过。未加载、挂接或加入优化，没有新性能样本；缺 BTF/签名及实际生命周期仍未验证。

[FUSE 固定通知帧资格检查](metadata-fuse-notify-frame-qualification-20261116.md)记录真实 socket 组件 176B/5alloc→0B/0alloc，但首次挂载回归有 1 个父目录计数断言失败，候选未合入；FUSE/XFS 性能对照尚未执行。完整样本、失败和资源终态保留，组件时间及分配收益不换算为 GC 或端到端提速。

[冷创建往返与父权限属性失效核验](metadata-create-roundtrip-source-20261116.md)使用准确 AlmaLinux vendor 源码解释冷 EXCL 的 LOOKUP→CREATE 和父权限失效后的 GETATTR；交叉核对已有 24 个相邻计数窗口，未新增性能测量或采用内核候选。省 LOOKUP 还受 dentry 完成、ENOSYS 和已有名错误优先约束；选择性保留权限租约需要双端新能力。源码链路不等于 CPU/wall 占比或可追回的 XFS 差距。

[FUSE EAGAIN 冷回调筛选](metadata-fuse-eagain-screen-20261116.md)记录组件read的48→24B/3→1alloc、write2/3的56/88→0B及2→0alloc；正式108样本CREATE P1/P16配对仅 **+0.916%/+0.418%**（6/6、4/6胜），未过采前采用门，候选未合入。P16 ROM为−0.835%，与配对中位分开保留；同轮candidate/XFS为19.03%–48.71%，整体目标未达。rates/CV/p95、目录fsync与普通重开独立记录，不作Green Tea/GC因果。

[base-padded FUSE/XFS 布局筛选](metadata-fuse-layout-screen-20261116.md)及[JSON](metadata-fuse-layout-screen-20261116.json)记录 CREATE P1/P16 `padded/base` 中位比 1.0522/1.0439（配对中位 1.0596/1.0405），但 UNLINK/RENAME 只有混合方向，XFS 比率仍为 0.185–0.460（base）和 0.189–0.447（padded）；padding 未采用，统一 inode component 未进 FUSE。API 与目录同步分开，普通 close/reopen 不等于 crash durability，未作 Green Tea/GC 归因。

[Namespace 统一 inode 与锁布局筛选](metadata-inode-record-screen-20261116.md)记录外部 V1/V2/V3 及 base/base-padded 四方 RAM 对照：retained 约降 24.7% 没有消除读回退，运行时未采用、统一 inode 未进 FUSE。四组 448 个 API 窗和 64 个内存诊断中，base-pad 并行 LookupAttr 中位数之比为 144.87%/135.14%，但十万文件 P1 cycle 的中位数之比 92.45% 与配对中位数 98.69% 差异明显；V3 相对 padding 控制仍有 hot attr/lookup 回退。完整配对、CV 和真实地址模见报告，不能推为 GC CPU 或 FUSE/XFS 收益；单独 padding 的真实导出筛选另行记录，不属于本轮 component 证据。

[独立 fixture 的小热集 stat 复现](metadata-hot1024-fresh-validation-20261116.md)在每对新建的树/卷上保持相同相对路径、完整预热和原权限/TTL：P1/P16 各六对，FUSE 吞吐中位为 XFS 的 **92.69%/93.48%**，均0/6胜。正式窗口逐项FUSE请求全零，差距仍存在；另行软件CPU-clock采样看到内核校验hook，但profile外围1次LOOKUP且不能据单窗归因全部约7%。两种证据分开，未修改产品或完成整体XFS目标。

[完整预热的本地 FUSE/XFS 对照](metadata-warm-matched-xfs-validation-20261116.md)保存同盘、相同相对路径、固定8CPU、每次同动作完整预热的120个样本：10万文件热stat约为XFS的99%，1,024文件热stat仍低约7%，热目录遍历快约16%。计时逐项RPC为零且daemon无新完成GC周期，不是用户态Meta服务吞吐或Green Tea归因。绝对路径组单列保留，不能把消除祖先路径差异当产品提速；冷态/远端/命名修改仍待测。

[Go 1.26 Green Tea GC 对照](metadata-greentea-validation-20261116.md)撤回旧 dirty 基线的归因，重新从同一冻结源码构建两份 ELF，完成 48 次独立进程和卷、先后顺序平衡的实测：相对关闭 Green Tea，bbolt 20k CREATE 的 P1/P16 吞吐中位为 **+3.36%/+16.40%**，native 100k 为 **+17.11%/+10.94%**。目录 fsync 单独确认，未改持久化或运行时默认值；结果只覆盖这两类创建负载，不外推为 XFS 达标，旧 GOGC 筛选不作部署建议。

[直接 FUSE I/O 验证](metadata-fuse-direct-io-validation-20261116.md)记录 go-fuse 请求热路径绕过每次 `RawConn.Read/Write` 回调，改用阻塞 `read`/`writev`，并以原子引用保护关闭；6 对、20k CREATE 的 P1/P16 吞吐中位 +4.08%/+0.92%，p95 中位 −8.46%/−2.43%。FUSE 调度仍是主要成本，不能据此宣称达到 XFS。

[Native 合批窗口验证](metadata-native-batch-window-validation-20261116.md)记录 Native 异步更新由 100 µs 调整为 1 ms 的 6 对交错 fresh FUSE CREATE 对照；P1/P16 吞吐中位 +3.22%/+1.51%，p95 中位均下降。它只延长异步收集，不能把有限收益解释为 XFS parity。

[native 不可变 value header 筛选](metadata-native-value-header-screen-20261116.md)在固定组件对照中失败：16回调 CREATE 准备慢4.69%–6.12%，Range分页慢7.45%；单根结构从64N增至72N。候选未采用、未进真实FUSE/XFS筛选，不能把路径复制字节下降当吞吐收益。

[回复校验的首次填充对照](metadata-fuse-reply-validation-firstfill-20261116.md)用冻结源码和统一构建重测 24 个 fresh 首遍样本；每格实际执行 PLUS，`readdir`/`readdir-stat` 配对中位 −0.24%/+0.34%，均 3/6 胜，候选不采用。保留原始汇总断言失败及独立只读审计，不将其称为完整兼容性或 XFS 达标。

[READDIRPLUS 回复级属性租约校验筛选](metadata-fuse-reply-validation-screen-20261116.md)保留一次无效筛选及更正：初批基线误用候选 ELF；正确构建的交错热测又没有 READDIRPLUS 请求，不能据此判断候选收益。原始结果保留；独立重建的首次填充结果另列。

[FUSE 元数据引擎对照](metadata-fuse-engine-ab-validation-20261116.md)在同一 `/data1`、100k 空文件目录、raw/local、关闭 kernel metadata cache 条件下比较 bbolt/native/Pebble：`readdir` 中位为 400,480/403,341/398,633 项/s，`readdir-stat` 为 395,501/394,379/395,115。差异没有稳定优势，当前瓶颈仍在 FUSE/VFS 属性路径和调度，未改变引擎默认或确认边界。

[FUSE 较低后台窗口筛选](metadata-fuse-background-lower-screen-20261116.md)把默认 `MaxBackground` 128 降到 64；6 轮真实 raw/local 对照中 `readdir` 中位 **+0.23%**（4/6 胜），`readdir-stat` **−0.28%**（1/6 胜），候选已撤回并保持 128。

[FUSE `ExternalNodeID` 筛选](metadata-fuse-external-nodeid-screen-20261116.md)尝试让稳定 inode 直接作为 FUSE NodeID；6 轮真实 raw/local 对照中 `readdir`/`readdir-stat` 中位 **−0.01%/−0.46%**，宽集 `stat` P1/P16 为 **−1.02%/−0.92%**，`lookup` P1/P16 为 **+1.41%/−1.62%**，候选已撤回。

[批量 inode 锁组反向解锁筛选](metadata-fuse-batch-unlock-screen-20261116.md)尝试让 `RegisterLookupExistingBatch` 对同一父子锁组只排序一次并反向解锁；独立 raw/local 100k 卷、禁用 kernel metadata cache 的 6 轮中，`readdir`/`readdir-stat` 中位分别 **−0.46%/−0.04%**，胜出 2/6、3/6，候选已撤回。

[FUSE 后台请求窗口筛选](metadata-fuse-background-window-screen-20261116.md)尝试把 `MaxBackground` 从 128 提高到 1024；同一 raw/local 四轮中并发16 `stat` 中位 **−3.64%**、P1 `readdir-stat` **+2.74%**，候选撤回并保持默认窗口。

[core `Attr` 分派筛选](metadata-core-attr-dispatch-screen-20261116.md)尝试在闭 regular inode 上跳过 `currentAttr` 分派；同一 raw/local 真实 FUSE P1/P16 六轮中位为 **−0.46%/+2.22%**，各 3/6 胜，候选已撤回并保留统一属性路径。

[FUSE `PARALLEL_DIROPS` capability筛选](metadata-fuse-parallel-dirops-screen-20261116.md)记录只对独占长租约挂载声明并行目录操作的真实回归；八轮独占热 `readdir-stat` 中位 **+4.49%**，但并发 16 的随机 `stat` 中位 **−3.78%**，候选撤回，普通共享挂载保持原协商能力。

[目录页取消探针筛选](metadata-directory-context-probe-screen-20261116.md)尝试缓存目录页的 `Done` 通道来减少逐项 `Context.Err` 接口调用；同时覆盖名字页时 `readdir` 中位 **−0.79%**，只保留属性页时 `readdir`/`readdir-stat` 中位 **−0.30%/+0.50%**，均未形成稳定双工作负载收益，源码已撤回并保留逐项取消检查。

[FUSE 目录句柄表无锁读取筛选](metadata-fuse-directory-table-screen-20261116.md)尝试用 Open/Release 时复制的不可变原子快照替代每次 READDIR 的句柄表互斥；同一 100k raw/local fresh 挂载六轮中 `readdir`/`readdir-stat` 中位分别 **−1.93%/−0.96%**，均仅 2/6 胜，候选已撤回。该负结果不改变 NodeID、lookup/FORGET 或一致性边界。

[FUSE 回复传输候选筛选](metadata-fuse-reply-transport-screen-20261116.md)记录请求 iovec scratch 和固定 arity `writev` 的长窗口负结果：回复 scratch 的 `readdir`/`readdir-stat` 中位为 **−4.18%/+3.57%**，固定 writev 为 **−0.09%/−3.09%**；两者均未进入主线，协议和一致性边界不变。

[当前独占 FUSE 缓存热路径复测](metadata-fuse-exclusive-current-validation-20261116.md)按完整预热和 1.25 秒等待重新测量当前主线：热 `readdir` 中位 5.57M 项/s，为同轮 XFS 的 108.7%；热 `readdir-stat` 中位 0.623M 项/s，为 XFS 的 88.6%。热测期间 READDIRPLUS、LOOKUP、GETATTR 均无增量，每遍仍有一次 OPENDIR；计数不足以将全部差距归因于 FUSE VFS，首次填充、共享挂载和独占缓存不能混用口径。

[READDIRPLUS 批量 miss 回退优化](metadata-fuse-batch-nobyname-validation-20261116.md)在批量登记成功后跳过重复的按名称 miss 探测，未登记项继续走同一 `newChildState`/普通注册回退；6 轮 fresh 100k FUSE 中 `readdir`/`readdir-stat` 配对中位分别 **+4.31%/+2.27%**，引用、FORGET 和竞态门禁不变。

[空一致性缓存 wrapper 快路径筛选](metadata-fuse-coherence-nil-fastpath-screen-20261116.md)记录将 `metadataCache == nil` 的 mutation wrapper 直通 bridge 的受控负结果；create/unlink/rename 跨 P1/P16 没有稳定通用收益，主线保留 begin/end 封装。

[SetAttr 回复属性视图原地变换验证](metadata-setattr-reply-copy-validation-20261116.md)在成功 `SETATTR` 回复中复用 `Access.SetAttr` 返回的局部 `meta.Entry`，避免权限视图的完整值拷贝。三轮真实 FUSE chmod 的配对中位提升 **1.57%**，配置权限、错误顺序、缓存 fence 和卸载回归通过；这是局部回复成本改善，整体 chmod 仍未达到 XFS。

[FUSE fixed two-inode lock path](metadata-fuse-locknode2-validation-20261116.md)记录 `addNewNode` 使用固定 arity 锁的微基准下降约 9%，但六轮真实挂载端到端为 `readdir` 中位 **+0.00%**、`readdir-stat` **−1.07%**，保留为低风险 bridge 维护优化，不作为 XFS 达标结论。

[READDIRPLUS 按名称锁路径验证](metadata-fuse-byname-lock-validation-20261116.md)在父 inode 排序靠前的常见路径保持父锁并直接取得子锁，减少一次解锁/重锁。六轮 fresh FUSE 中名字遍历中位数改善 10.88%，带 stat 的窗口回退 3.36%；结果仅作为热路径筛选，不代表整体 XFS parity。

[目录属性页原地填充验证](metadata-directory-page-fill-validation-20261116.md)让 `ReadDirPageInto` 直接写入复用的 `Entry` backing，避免局部完整值和结果页的二次复制。六轮 fresh FUSE 的 `readdir`/`readdir-stat` 中位数分别改善 2.39%/0.61%，RAM 页基准约改善 12–14%；这只是页复制成本，不能代表达到 XFS。

[FUSE 回复重放记录筛选](metadata-fuse-response-replay-screen-20261116.md)尝试把部分 READDIR 回复保留项压缩为名称和 cookie；六轮端到端中位数分别回退 2.00%/0.81%，候选已撤回。

[identity lookup 原子计数筛选](metadata-fuse-identity-atomic-screen-20261116.md)尝试移除已有 child 登记的全局 identity mutex；复测 `readdir` 改善 3.41%，但 `readdir-stat` 六轮全部回退、中位数 3.26%，候选已撤回。

[目录页指针筛选](metadata-fuse-directory-page-pointer-screen-20261116.md)尝试让 READDIRPLUS 直接引用当前属性页，六轮端到端中位数为 `readdir` +0.38%、`readdir-stat` −0.36%，候选已撤回。

[READDIRPLUS 已有 dentry 批处理验证](metadata-fuse-existing-batch-validation-20261116.md)以最多 24 项为窗口，一次锁住父子节点并合并 identity lookup 引用登记。六轮 fresh FUSE 中 `readdir`/`readdir-stat` 均为 5/6 胜，中位数分别改善 2.75%/2.75%；该收益只覆盖用户态登记成本。

[READDIRPLUS 批处理 scratch 验证](metadata-fuse-batch-scratch-validation-20261116.md)为 24 项窗口使用栈上指针数组，focused bridge benchmark 为 0 B/op、0 allocs/op；六轮挂载对照中 `readdir` 中位改善 1.03%、`readdir-stat` 改善 0.20%，只说明分配成本下降，仍未达到 XFS。

[READDIRPLUS 批窗口筛选](metadata-fuse-batch-window-screen-20261116.md)记录 48 项窗口的负结果：六轮中 `readdir` 中位回退 5.05%、`readdir-stat` 回退 4.27%，因此保留 24 项窗口。

[READDIRPLUS 批页指针筛选](metadata-fuse-batch-page-pointer-screen-20261116.md)尝试在批登记记录中保存属性页指针；六轮中位仅改善 `readdir` 2.46%、`readdir-stat` 0.80%，未达到采用门槛，已撤回并保留值副本。

[批处理后 FUSE profile](metadata-fuse-batch-profile-20261116.md)显示当前热点为批量 bridge、目录页访问、FUSE 读写 syscall 与 Go 调度；reader=2/4 无稳定收益，single-reader 六轮全部回退约20%，默认并发和一致性缓存策略保持不变。

[批处理父锁筛选](metadata-fuse-batch-parent-lock-screen-20261116.md)尝试在父指针排序靠前时保留父锁并省掉二次 child-map 查找；六轮结果混合，`readdir` 中位回退 1.56%、`readdir-stat` 仅改善 0.36%，候选已撤回。

[批处理重复去重清理](metadata-fuse-batch-dedup-screen-20261116.md)移除 bridge 中已经由 `lockNodes` 覆盖的第二次 O(n²) pointer 去重；六轮 `readdir`/`readdir-stat` 中位改善 1.68%/0.94%，保留为低风险清理，仍未达到 XFS。

[批处理全 miss 快返](metadata-fuse-batch-allmiss-validation-20261116.md)在没有任何已有 child 候选时跳过 identity 锁；首遍六轮 `readdir` 中位改善 2.54%，重复两遍的中位改善 0.15%/1.47%，保留原逐项登记和回退语义。

[FUSE known-unique registration order筛选](metadata-fuse-knownunique-order-screen-20261116.md)记录把 regular `Nlink==1` 条目的 by-name 探测改为 child-index 先行选择的六轮回归：`readdir` 中位 **+0.22%**、`readdir-stat` **−1.78%**（仅 1/6 胜），属性遍历回退，已撤回。

[FUSE known-unique child probe筛选](metadata-fuse-knownunique-probe-screen-20261116.md)记录首次 READDIRPLUS 页跳过 regular `Nlink==1` child-map 探测的六轮 fresh 回归：`readdir` 中位 **+1.92%**（3/6）、`readdir-stat` **+1.55%**（4/6），方向不足以采用；完整错误与队列字段见报告。

[元数据修改后续候选筛选](metadata-mutation-followup-screen-20261116.md)记录 2026-11-16 的真实回归：bbolt `InitialMmapSize=256MiB` 三轮没有稳定收益；CREATE 首句柄合并候选在高并发出现 EIO并引入全局拓扑锁；独占 `EntryTimeout`、reader 和 LOOKUP 缓存也未通过采用门槛。主线保持现有异步合批、RAM 索引和一致性缓存，整体 XFS 目标仍未达成。

[Create 合并 RAM 发布筛选](metadata-create-publish-validation-20261116.md)尝试把新 inode、父目录和 dentry 合并为一次发布；RAM 微基准约改善 6.6%，但三轮真实 FUSE create 的 P1/P16 配对中位为 **−0.61%/0.00%**，候选未采用。

[bbolt 已有 bucket Put 快路径筛选](metadata-bbolt-put-bucket-validation-20261116.md)记录先查已有 bucket、缺失时才创建的候选：100k 空文件三轮真实 FUSE 中 P1/P16 配对中位分别回退 14.66%/6.18%，虽微基准少 8 B/1 alloc，未进入主线。

[Node 非目录回复属性拷贝筛选](metadata-node-reply-copy-validation-20261116.md)将多个 Node 回复改为原地权限视图填充；create/unlink/rename 的 P1/P16 均无稳定端到端收益，候选未采用。

[bbolt collector 存储复用筛选](metadata-bbolt-collector-validation-20261116.md)记录固定 256 项收集存储及异步 timer 延迟创建：`BenchmarkBoltUpdateAsync` 少 1 alloc/op，但三轮 fresh FUSE 中 create P1/P16、rename P16 回退，未采用；不改变事务、同步或可见性边界。

[FUSE inode 生命周期筛选](metadata-fuse-inode-lifetime-screen-20261116.md)记录 `RememberInodes` 三轮 100k fresh 目录回归：`readdir` 中位 −0.90%、`readdir-stat` −0.16%，没有稳定收益，继续使用默认 inode 回收策略。

[FUSE identity entry 指针缓存](metadata-fuse-identity-entry-cache-validation-20261116.md)记录已有 child 的 identity table 指针缓存：六轮 fresh 目录对照中 `readdir` 配对中位 **+4.48%**、`readdir-stat` **+2.55%**，所有样本错误和队列/raw pending 为零；生命周期和 FORGET 门禁不变，整体仍未达到 XFS。

[FUSE parent generation 筛选](metadata-fuse-parent-generation-screen-20261116.md)记录用父 `changeCounter` 替换第二次 child map 查找的三轮负结果：`readdir` 中位 **−9.89%**、`readdir-stat` **−2.90%**，未采用。

[FUSE 已有 child 登记顺序筛选](metadata-fuse-existing-child-order-screen-20261116.md)记录先 `newChildState` 再登记已有 child 的两组六轮复测；`readdir-stat` 配对中位 **+3.26% → +0.53%**，稳定性不足，未采用。

[FUSE raw bridge 类型断言提升](metadata-fuse-raw-assert-hoist-validation-20261116.md)记录四个接口断言移出 READDIRPLUS 项循环的两组六轮复测：第二组 `readdir`/`readdir-stat` 中位 **+4.48%/+4.24%**，均 6/6 胜，已采用；协议登记和 FORGET 边界不变。

[FUSE 元数据后续候选筛选](metadata-fuse-followup-screen-20261115.md)记录直接 child 登记、预格式化 `EntryOut` 和独占父属性 snapshot 的 fresh A/B；它们分别在首遍、属性遍历或 create profile 上未形成稳定收益，均未进入主线。

[bbolt 元数据合批窗口验证](metadata-batch-window-validation-20261115.md)记录将异步更新 collector 的默认窗口由 100 µs 调整为 1 ms 的 6 轮、6 对/格真实 FUSE 回归；create、unlink、rename 的 P1/P16 吞吐中位分别为 +3.19%/+4.28%、+3.11%/+2.79%、+2.05%/+3.68%，各格 p95 中位均下降。同步更新、RAM 发布和 `compactfs sync` 边界不变；这是有限的 bbolt 改善，FUSE 仍未达到 XFS。

[命名空间修改路径对照](metadata-namespace-mutation-validation-20261115.md)绑定同盘 fresh FUSE/XFS 的 create、unlink、rename 和 O_PATH lookup 测量；当前 FUSE 仍比 XFS 慢约 2.0–5.8 倍。pprof 指向 FUSE 请求/回复与 bbolt 串行事务/page spill；bucket cache、FillPercent 和此前较短的 batch-window 候选未形成稳定收益，后续 1 ms 窗口的独立验证见上文，不能把本轮诊断写成 XFS 达标。

[OpenDir bridge inode 复用](metadata-opendir-bridge-reuse-validation-20261115.md)删除标准 bridge 路径中第二次 `Access.GetAttr`，改用已验证的 `StableAttr`；无解析器的自定义 raw bridge 保留回退。30,000 次 fresh open/close 的默认 kernel metadata cache 交错中位仅 **+0.42%**，显式关闭缓存时 **+4.89%**；这是局部查询削减，不代表目录遍历或整体 XFS parity。

[READDIRPLUS 属性页复用](metadata-readdirplus-attribute-page-validation-20261115.md)记录当前主线让 PLUS 直接消费完整 `ReadDirectory` 属性页，普通 READDIR 仍消费紧凑名字页；同一 100k 卷 6 对 fresh FUSE 回归中 `readdir` **+3.94%**、`readdir-stat` **+4.98%**，逐项 `Lookup` 为零且错误为零。child/lookup 引用和 FORGET 仍由 bridge 管理，同机 XFS 差距尚未消除。

[FUSE 目录项复用验证](metadata-direntry-reuse-validation-20261115.md)及[JSON](metadata-direntry-reuse-validation-20261115.json)记录目录句柄复用 `DirEntry` 的局部优化：每项约少一次 48 B 堆分配，局部 43.1→19.5 ns；同卷真实 FUSE 吞吐未形成稳定变化，不能把它写成 XFS 达标，逐项 bridge identity/lookup 仍是主热点。

[Link 闭文件属性快路径](metadata-link-fastpath-validation-20261115.md)及[JSON](metadata-link-fastpath-validation-20261115.json)记录 `FileSystem.Link` 在无 staging/打开句柄时复用 `Namespace.Link` 返回值：core 微基准约 **−6.1%**，真实 FUSE hardlink AB 方向混合且无稳定收益；有 pending 状态仍走 `Attr`，不能外推为 FUSE/XFS 提速。

[ReadDirectory 闭文件属性快路径](metadata-readdir-closed-fastpath-validation-20261115.md)及[JSON](metadata-readdir-closed-fastpath-validation-20261115.json)记录 `FileSystem.ReadDirectory` 在无 staging/打开句柄时直接返回 Namespace 已有的完整属性页；10,000 项本地 RAM 目录页微基准约 **−31%**，活动句柄仍逐项合并 pending 大小/时间。该变化没有改变 FUSE 的逐项 identity 登记路径，不能写成 FUSE/XFS 吞吐达标。

[FUSE 元数据候选筛选](metadata-fuse-candidate-screen-20261115.md)及[JSON](metadata-fuse-candidate-screen-20261115.json)汇总了同卷的 exclusive lookup/属性页、NodeID 分配、批量 identity 和页大小筛选。`READDIRPLUS_AUTO` 纯目录扫描约 2.43M 项/s，但逐项 stat 约 55.9k 项/s；默认 PLUS 约 293k 项/s，说明这是工作负载取舍，不调整默认值。

[当前 FUSE 元数据瓶颈校准](metadata-fuse-bottleneck-validation-20261115.md)及[JSON](metadata-fuse-bottleneck-validation-20261115.json)绑定 `36f34e1`：同一 `/data1`、100k 文件、同一 raw/4MiB/local 条件下，native XFS 为 `readdir`/`readdir-stat` **5,032,386 / 652,553 ops/s**，当前 FUSE 为 **359,594 / 297,285 ops/s**。profile 仍显示逐项 `Node` 构造、identity 注册和 lookup 引用为主成本；meta RAM 查询已为0分配。bridge 重复 wire 赋值候选三轮仅 `+0.14%/-0.38%`，轻量 regular-file inode 候选为 `+0.48%/-2.82%` 且有 operations 类型风险，均未合入；这组校准不宣称达到 XFS。

[Lookup 关闭文件内联快路径](metadata-lookup-closed-fastpath-validation-20261115.md)在 `namespace.LookupAttr` 已返回完整属性、没有 staging 且没有打开句柄时，直接返回该快照，避免为每个 `READDIRPLUS` 项调用通用 `currentAttr` 合并器。RAM closed-file 查询中位数由 137.9 ns 降至 108.6 ns、保持 0 分配；同一 100k 文件卷的 24 次 fresh FUSE 交错回归中 `readdir` 中位数变化 +0.17%，`readdir-stat` +1.09%，属于端到端噪声范围。带有待写属性或打开句柄的路径仍使用原合并逻辑，未改变一致性、TTL、权限或确认边界，不能据此宣称达到 XFS。

[已有 child 引用登记快路径](metadata-existing-child-registration-validation-20261115.md)在重复 `LOOKUP/READDIRPLUS` 发现同一父 inode 下已有 stable child 时，只增加 bridge lookup 引用，避免再次执行 identity/parent-link 登记；后续把 READDIRPLUS 已有 child 从 known-unique 选择切换到 existing-dentry 引用路径，在 7 个 fresh 配对窗口中 `readdir` 单遍中位 **+7.14%**、`readdir-stat` 单遍 **+16.38%**，重复遍历中位分别 **+10.85%**、**+4.28%**。新 child、identity 变化和 FORGET 仍走完整安全路径；XFS 对照仍显示整体差距未消除，完整条件见[验证报告](metadata-readdir-existing-child-registration-fastpath-validation-20261115.md)。

[READDIRPLUS 已解析父节点快路径](metadata-known-parent-lookup-validation-20261115.md)让 raw 目录句柄复用 bridge 已解析的父 inode，再由 bridge 完成 child/lookup 引用登记；同盘 100k fresh 交错中位 `readdir` +2.49%、`readdir-stat` +3.05%，语义和 FORGET 边界不变。它仍低于 XFS，页级属性批量化因实测回退未采用。

[关闭文件属性句柄计数快路径](metadata-open-handle-count-validation-20261115.md)在 core 属性查询微基准中减少约 11%–12% 的锁/map 查询成本，并覆盖共享与并发句柄生命周期。相同 100k 卷的 fresh FUSE ABBA 中 `readdir` 与 `readdir-stat` 仍在噪声范围内，不能把这项 core 优化写成 FUSE/XFS 达标；逐项 go-fuse child 注册和协议往返仍是目录热点。

[READDIRPLUS identity registration 优化](metadata-gofuse-registration-validation-20261115.md)在 go-fuse v2.12.1 快照中跳过同一 inode 与同一父子关系的重复 map/parent 链写入；真实 FUSE 100k 目录、同卷交错回归中，`readdir` 中位吞吐从 376,336 到 470,306 项/s（+24.96%），`readdir-stat` 从 267,826 到 306,724 项/s（+14.53%）。同机 XFS 资格运行仍为 4,774,397 / 681,588 项/s（`readdir` / `readdir-stat`），所以整体 XFS 目标尚未达到；完整条件、哈希和回退门槛见报告。

[FUSE目录 max_write 粒度诊断](metadata-readdir-maxwrite-diagnostic-20261115.md)及[JSON](metadata-readdir-maxwrite-diagnostic-20261115.json)排除将 `max_write` 提高到4MiB扩大首次 READDIRPLUS 请求：挂载仍为 `max_read=1048576`，100k目录仍4168个4096B请求；资格样本0.514789298s→0.539186446s，未采用运行时改动。

[FUSE目录页大小与 pprof 诊断](metadata-readdir-page-size-diagnostic-20261115.md)及[JSON](metadata-readdir-page-size-diagnostic-20261115.json)记录默认256与4096页的资格对照：4168个4096B PLUS请求不变，4096页样本约慢3.70%；5秒pprof显示主要栈在逐项bridge Lookup及addNewChild身份/引用登记，未采用页放大。

[首次目录请求阶段诊断](metadata-readdir-stages-diagnostic-20261115.md)及[JSON](metadata-readdir-stages-diagnostic-20261115.json)记录客户端getdents与daemon回调/write覆盖：正式两例总耗时531.363/533.098ms，回调241–248ms，write包装约9.9ms，未覆盖区间仍混合内核/调度/拷贝，不能称纯CPU或内核等待。完整100k/fresh/资源守卫和173675项复核通过；无匹配XFS、新候选或部署，历史QA失败与前置拒绝保留。

[目录请求粒度诊断](metadata-readdir-granularity-diagnostic-20261115.md)及[JSON](metadata-readdir-granularity-diagnostic-20261115.json)保留四种直接getdents缓冲：4KiB至1MiB均4168次4096B PLUS，扩大用户缓冲不能减少本机首次填充往返。与旧4169的差异是一次空EOF，十万文件和回复体完整；新工具、暖存储/fresh VFS及采后checker边界明确。普通/race、完整字段/8普通代及58569项复核通过，无新XFS、运行时采用或部署。

[Node身份快照筛选](metadata-node-identity-validation-20261115.md)及[JSON](metadata-node-identity-validation-20261115.json)保留24个fresh样本/12配对：Node逻辑体368→224B、每100k少约18MB累计分配，但Names/Info耗时中位仅改善2.067%/2.606%，均未过5%门，运行时及公开API变更未采用。普通/race、选定真实挂载、完整字段/48普通代和1627项复算通过；未测新XFS或部署，短窗与分配范围明确。

[首次大目录填充诊断](metadata-first-directory-fill-diagnostic-20261114.md)及[JSON](metadata-first-directory-fill-diagnostic-20261114.json)分列六基线、两回复和两CPU样本：100k条目每次4169个PLUS、独立GETATTR为0；保留逐回复直方图、普通重开与采集前失败。分配/注册仅作下一候选线索，无运行时采用、新XFS对照或部署；首次VFS填充与native预加载/暖存储、profile采样边界明确。

[Native批次context复用筛选](metadata-native-context-validation-20261114.md)及[JSON](metadata-native-context-validation-20261114.json)保留AB/BA全部32行、6400万正式API及128普通代；native四格约少16B/1alloc，但耗时改善1.2%–2.8%均未过3%组件门，bbolt hotP1控制也失败，候选未采用。共同context语义回归单独提交，普通/race、完整100k/fresh、3657项复算及资源守卫通过；不把小正值或分配下降当FUSE/XFS收益，无新产品或部署。

[当前Native属性准入分片筛选](metadata-native-attribute-stripe-validation-20261114.md)及[JSON](metadata-native-attribute-stripe-validation-20261114.json)完成固定八窗、5120万次chmod与16普通代。连续同步耗时变化hotP1 +3.754%、hotP16 +7.702%、wideP1 −0.446%、wideP16 +10.388%；三轴失败，未采用。每轴单pair，保留旧bbolt负结果，不把此前mutex累计等待归属当提速或整体XFS达标；无新XFS、部署或确认边界变化。

[当前 native chmod 诊断](metadata-native-chmod-profile-20261114.md)及[JSON](metadata-native-chmod-profile-20261114.json)完成同一de692cf运行时的off/cpu/alloc×P1/P16六窗、3840万次确认成功。保留原raw EINTR失败及独立cohort、采样/同步/重开边界和全部CPU分量；行级profile支持下一步验证可选字段取址变量的分配位置，尚无该候选或新XFS性能结论。

[GETATTR 统一时钟验证](metadata-getattr-clock-validation-20261114.md)及[JSON](metadata-getattr-clock-validation-20261114.json)记录已采用的 R5：GETATTR 开始只取统一 clock，具体 core CREATE 按 parent stripe 校验，必要通知及 Lookup/PLUS 全局规则不变。同轮 baseline/candidate/XFS 三轮 shared/split CREATE 通过既定门槛及完整同步重开；split 三个配对吞吐约+9.14%/+12.30%/+9.62%、GETATTR约减半，shared 各对约−2.09%至+2.47%，全部保留。它不改变默认参数或持久化边界，整体 XFS 目标仍未达；较早 R4 失败筛选另列。

[CREATE属性租约范围筛选](metadata-getattr-scope-validation-20261114.md)固定八窗，split两对吞吐+14.57%/+15.45%、GETATTR约减少49.95%；shared−4.83%/−1.25%，首对越过预设3%回退门槛，未采用候选。4194304次创建、16普通代及完整同步重开通过；本轮无XFS，不补采同一筛选，整体目标未达。

[父目录布局对照](metadata-parent-geometry-diagnostic-20261114.md)固定八窗、同helper/16worker，native split/shared吞吐比1.521/1.669倍；shared仍比XFS慢3.644/3.989倍。四XFS窗均不足5秒、split两次相差6.665倍，全部保留，不取稳定中位或单因果。2097152次创建、8普通native代及全量同步重开通过；未改运行时，整体目标未达。

[CREATE客户端内核等待诊断](metadata-create-client-wait-diagnostic-20261114.md)在未改运行时的四窗中完成524288次创建，实际采到P16父目录rwsem慢路径及P1/P16的FUSE回复等待。8普通代同步重开通过；线程累计不当API占比，on/off耗时变化8.84%/22.66%含采样与交错。保留全部质量、独立复算与解析更正，没有新XFS或运行时采用，整体目标未达。

[原帧内WAL合并筛选](metadata-native-wal-coalescing-validation-20261113.md)以实际commitUpdates加RAM假Write比较12项：多回调CREATE的编码字节下降14%–39%，整组耗时中位却增加0.25%–8.24%，未通过预设提速门槛，运行时候选未采用。当前只保留共同基准与完整负结果，没有新FUSE/XFS数据，整体XFS目标仍未达到。

[同一ELF的内存引擎对照](metadata-fuse-memory-engine-diagnostic-20261113.md)完成12例360万次删除，Memory/native配对中位P1 −5.55%、P16 −4.10%，全部配对负向；请求数量基本不变。保留内存无持久保证、完整引擎路径合变、12显式ServeDone/6native重开及首个pre-API路径失败，不作为纯磁盘成本或XFS达标证据。

本页汇总仓库已有的实机测试，覆盖元数据、文件/块设备读写、CPU/FPGA 压缩与解码。整理日期为 **2026-11-14**；每组保留实际测试日期、版本与原始报告，**不是在当前 HEAD 上把所有场景重跑后的统一榜单**。

SPDK 相关条目保留当时的实现、条件与测量值，源码和旧命令入口见[历史归档](spdk-archive.md)。当前产品已收敛到 Local/XFS；以下保留各次历史结果，不能将不同实现与条件合并成同一次比较。

追加型应用的[瓶颈定位工具](storage-bottleneck-diagnosis.md)已支持 native/core/FUSE 与 Local/Array 的同数据对照、错位/同步敏感性、完整校验及独立 profile；目前仅做小规模功能验证，正式业务吞吐和主要瓶颈尚未确定。

[元数据读进展修复](metadata-reader-progress-20261111.md)消除三条增量更新在队列反压时持全局 RAM 锁的问题；注入真实 bbolt writer 停顿后，无关文件查询可在提交等待期间完成。该结果验证锁隔离，不代表已测得业务吞吐收益。

[拓扑修改读进展](metadata-topology-progress-20261112.md)补齐 Link/Unlink/Rename/Exchange、回收/恢复及 Update/ClearChunks 的等待期 RAM 锁释放。真实 512 满队列和两引擎回滚/取消验证查询进展；短 RAM 争用中查询更快，写者完成率下降约 22%–28%，不推导磁盘或 FUSE 吞吐收益。

[SDK OpenFile 元数据优化](openfile-metadata-performance-20261111.md)去掉打开文件时的 manifest 复制；纯 RAM、65,536 引用微基准中每次分配从约 5 MiB 降为 336B。FUSE OpenData 原本不走该路径，不将这个结果当作 FUSE 或业务吞吐提升。

[2026-11-12 FUSE Lookup](fuse-lookup-performance-20261112.md)在共享 Lookup 内返回 pending 属性，成功查询从两次远端控制 RPC 减为一次；真实签名 WS 和旧源码反例验证请求数及属性完整性，没有测量端到端吞吐。

[本地Lookup RAM查询复用](lookup-ram-performance-20261112.md)进一步消除无loaded写状态时的重复属性查询；三轮交错微基准单CPU的closed file/directory/65536-hole查询ns/op下降33%/40%/34%，仍为0分配。仅为内存路径CPU成本，FUSE及磁盘吞吐未在这组测量中比较。

[最终 FUSE 元数据兼容回归](xfstests-metadata-validation-20261112.md)绑定 `46d241ec`：两引擎选定的 27 项均通过，另有两项默认 nodev 控制通过。它验证优化后的行为，没有测量业务吞吐，也不代表完整 xfstests 通过。

2026-11-09 新增[两物理机副本维护与页对齐 FUSE 对照](cluster-maintenance-validation-20261109.md)和[CDC 读取批量签票对照](read-grants-validation-20261109.md)。前者包含真实跨机数据和故障恢复，后者使用人工 1 ms 签票延迟测控制计划；两者不能合并为一项文件吞吐提升。

2026-11-11 [最终五盘同 Array 对照](xfs-spdk-final-comparison-20261111.md)及[JSON](xfs-spdk-final-comparison-20261111.json)：64 GiB、32 并发、各三轮，XFS/SPDK 的 FUSE 持久写中位数为 **6,697.63 / 4,666.70 MiB/s**，校验读为 **7,460.49 / 7,374.20 MiB/s**；读区间重叠。XFS 对象写高约 41%，SPDK 对象读仍快约 6%。当前产品据此保留 Local/XFS，删除 SPDK 运行入口；固定顺序、CPU/hugepage、完整校验与最终部署条件见报告。

2026-11-10 新增[原生 SPDK 多盘后端与 FUSE 三轮对照](native-spdk-performance-20261110.md)及[JSON](native-spdk-performance-20261110.json)：64 GiB、32 并发、相同缓存/读并发下，五盘原生 FUSE 持久写/完整校验读中位数为 **6,077.77 / 9,313.68 MiB/s**，`/data1` Local 单盘为 **1,537.23 / 6,373.44 MiB/s**。报告另列对象API和裸盘结果，并把raw读取代码优化与并发调参分开；这组存储条件与以下历史单盘表不同。

2026-11-11 新增[FUSE 单块借用回复 A/B](fuse-borrow-validation-20261111.md)及[JSON](fuse-borrow-validation-20261111.json)：同一五盘 SPDK 服务，64 GiB、32 并发、各三轮交错执行，完整校验读中位数 **10,110.13 → 11,747.76 MiB/s（+16.2%）**，FUSE 进程 CPU/GiB 下降 35.0%，fio 读完成 p99 下降 16.4%。这是与当批基线的比较，设备读取量相同；独立 CPU profile 和持久写对照另列。

2026-11-11 的[五盘 XFS + Array RAID0 历史对照](xfs-array-raid0-performance-20261111.md)及[JSON](xfs-array-raid0-performance-20261111.json)记录 Local Array 持久写/完整校验读中位数 **6,838.38 / 8,879.65 MiB/s**。其中旧 SPDK 列使用原生服务自身的多盘散列，与 Local 的 Array 实现不同；不能据此判定只替换叶 backend 的收益。同一 Array 实现的后续比较见[SPDK 叶成员实测](spdk-array-raid0-performance-20261111.md)。

后续[相同 Array RAID0 对照](spdk-array-raid0-performance-20261111.md)及[JSON](spdk-array-raid0-performance-20261111.json)使用五个独立单盘 SPDK store 作为叶成员。64 GiB、32 jobs、相同 Array 算法和 FUSE spool 下，SPDK 写/校验读中位数 **4,162.80 / 7,252.90 MiB/s**，相对 Local/XFS 为 **−39.1% / −18.3%**。SPDK 合计 FUSE 与五 sidecar CPU 为 **5.168 / 5.212 秒/GiB**，其中包含五个轮询核的开销，另用 5 GiB hugepage；进程外内核 CPU 未计入。对象 API 同 `/data1` spool 三轮也另列；没有把不同聚合实现或不同 spool 混为后端收益。

同日[原生服务优化 A/B](spdk-array-optimization-20261111.md)及[JSON](spdk-array-optimization-20261111.json)固定 Go/Array 和五个 store UUID，按 A/B、B/A、A/B 各三轮执行，仅替换原生二进制。FUSE 持久写 **4,084.48 → 5,311.67 MiB/s（+30.0%）**，完整校验读 **7,173.36 → 7,373.44 MiB/s（+2.8%）**；对象持久写 **5,568.37 → 7,470.66 MiB/s（+34.2%）**。完整校验、故障排空和 COMMIT/anchor 确认保留，报告分开逐步探索、独立 profile、进程 CPU/hugetlb 与历史 Local 参照；本轮未重测 Local。

## 测量范围与环境

以下为通用计量口径与早期单盘组的环境。上方五盘阵列及各近期元数据组使用各自列明的条件，不能全部视作同一台单盘、同一配置或同一版本。

- 主机：双路 Xeon Gold 6336Y，96 逻辑 CPU；历史报告使用 Go 1.26.0、`CGO_ENABLED=0`。
- 存储：`/data1`，NVMe `/dev/nvme3n1` 上的 XFS。backend、metadata 和 SSD cache 共用这一块盘；没有覆盖原始 NVMe 设备。
- 数据吞吐为 **MiB/s**（1 MiB = 1,048,576 字节）；压缩组件为十进制 **GB/s**（1 GB = 1,000,000,000 字节）。压缩吞吐按原文字节数计算。
- “存储比例”是编码后字节 / 原文字节，越小越省空间；与包含去重收益的卷占用不同。
- “前台写入”包括该轮 fio 配置的末尾 local fsync；“完整写入”从 fio 进程启动计到 backend 排空，包含启动/统计/同步开销。两者时间边界不同。
- raw 热读通常命中 SSD raw 缓存及宿主页缓存，不执行解码。空 compactfs cache 读取会访问 backend 并解码，但主机 page cache 未全局清空，不能称为物理盘冷读。
- 四核 FPGA 结果使用报告指定的扩展 SDK、驱动和固件。正式 `go.mod` 仍为 `fpga-gzip v0.0.2`，仅安装该版本不等于具备相同多核性能。

## 元数据

[READDIRPLUS 单链接 inode 登记快路径](metadata-readdirplus-single-link-validation-20261115.md)在权威 `Nlink==1` 的普通文件首登记中跳过一次 stable-attribute map 查找/写入，同时保留父子 dentry、NodeID、lookup 引用和 FORGET 语义；同一 100k 卷 8 对 fresh 交错中 `readdir` **+6.28%**、`readdir-stat` **−0.24%**，后者为中性。该优化不覆盖硬链接、目录、特殊文件或未知 Nlink，XFS 差距仍在。

[CREATE前台等待诊断](metadata-create-wall-trace-diagnostic-20261114.md)在现有Linux6.12上固定四个32768次创建短窗；两份trace中同父目录CREATE最大在途1，daemon父锁和队列准入Waiting均0。trace使单窗耗时增加49%–63%，不能据此换算未插桩成本；保留131072成功操作、8普通代、独立逐region/请求复算及首次全量测试失败。下一步测内核等待/请求往返，没有新XFS或运行时采用，整体目标未达。

[CREATE 可见 WAL 帧诊断](metadata-create-visible-wal-diagnostic-20261114.md)只读六份既有日志，共观察到CREATE和DELETE各5376000次，无新增API测量。六例目标帧的CREATE中位均为4，singleton占目标帧不足0.3%、所含CREATE占比不足0.063%；这只降低“主要缺少合批”的排查优先级，原帧不等于完整prepare批次，也没有新吞吐或墙钟归因。无产品改动，整体XFS目标未达。

[Handle 延迟清单负结果](metadata-handle-lazy-validation-20261114.md)及[JSON](metadata-handle-lazy-validation-20261114.json)保留 RAM 分配下降与18组36窗真实对照：CREATE P1/P16 配对中位−4.63295%/−1.16241%，UNLINK −0.30284%/+4.92960%，未过采用门槛，运行时未合入。同轮 XFS/候选配对比中位依次为4.66441/3.81269/3.11835/2.07611倍；全部配对、CPU 范围及同步重开见报告，整体 XFS 目标仍未达到。

[多回调提前复用负结果](metadata-native-early-owner-validation-20261113.md)完成12项RAM筛选及18组36个真实FUSE/XFS窗口，共32,808,960次操作成功。CREATE P1/P16配对中位+0.71%/+0.80%，UNLINK −1.79%/−1.28%，P16删除一对−6.91%，未过预设门槛、不合入运行时。候选创建仍比同轮XFS慢约4.42/3.57倍；保留全部配对、CPU及同步重开检查，RAM准备时间下降约7%–34%不换算端到端收益。

[当前热读36窗对照](metadata-warm-read-validation-20261113.md)使用同盘同100k基集和新helper，hot stat为XFS的92.6%/93.4%，宽集89.6%/91.8%，Names116.6%，Info95.7%。零stat协议请求表示内核缓存命中，不是Meta QPS；校准短窗、全部配对及重开/字段验证单列，完整性能目标仍未达成。

[Unlink准备与真实挂载](metadata-unlink-preparation-validation-20261113.md)记录18例540万次删除及全部配对，准备分配下降未转成满足门槛的稳定吞吐，未合入候选。同轮XFS/候选配对比中位P1为2.68176倍、P16为2.12050倍；204内核叶、短资格和CPU/内存读数范围分开。

[Go1.26 collector/runtime对照](metadata-collector-runtime-diagnostic-20261113.md)完成同源12例360万次删除，nogreen相对默认的配对中位变化P1+3.21%、P16+1.68%，但逐轮门槛失败，未改默认。306个实际内核叶与32代CLI普通关闭全部通过；CPU/内存读数范围及四短资格单列，无同轮XFS或整体达标结论。

[当前版本 unlink profile](metadata-current-unlink-profile-20261113.md)记录 60 万次成功删除的两份 CPU/cycles 诊断，区分前台与 native 异步 worker、Go CPU 与两进程内核 cycles 分母；保留无启动握手、非纯 API 窗及清理边界，不作为性能对照或精确等待归因。

[目录 GETATTR 有界重读资格](metadata-fuse-getattr-reread-diagnostic-20261113.md)完成 131,072 次成功删除及同步/重开；两配对 GETATTR 减少率 −0.00153%/−0.02443%，未达门槛，不进入正式性能或产品。受控内核租约命中与自然负载的用户态 TTL 分开，不据此宣称 XFS 达标。

[TryGetattr自然触发诊断](metadata-fuse-trygetattr-diagnostic-20261113.md)中，P1/P16共2600次forced目录stat全部成功，但热窗Try attempts/hits/misses均为0；每代窗口前的一次hit单列。停止候选、不做正式性能或XFS推断，不改产品、reader预算或追参数；资格与真实busy-INTR未执行边界分列。

[真实卷GMAX4/8负结果](metadata-fuse-gmax-real-validation-20261113.md)使用同一干净ELF完成18例540万次删除：P1/P16六个配对全负，中位−5.09686%/−8.66547%，不改默认或追参；159次自有daemon runtime核验与源码maxReaders联动分别记录，不混用旧污染RAM数据。

[Native lastPut负结果](metadata-native-lastput-validation-20261113.md)分开保留V1准备微筛与V2同盘18例真实删除：V2配对中位P1−0.08520%、P16+0.86552%，未通过每轮≥3%的采用门槛，不合入候选；同轮XFS仍快约2.65798/2.17303倍。

[Inline reader RAM诊断](metadata-fuse-inline-reader-validation-20261113.md)保留12例600万次成功属性修改：P1配对中位+7.10%、P16−29.24%，未达门槛不引入产品。备用reader移除同时改变处理并行和缓冲预留，不是单纯goroutine创建成本；阻塞handler取消/NotifyReply风险独立阻止采用，无同轮XFS。

[固定树directRaw控制](metadata-fuse-direct-raw-validation-20261113.md)保留12例670万次RAM修改、CPU及全部配对：P1/P16中位+0.09%/+2.28%，未达门槛，不改写产品bridge。布局/派发合变不作单锁归因，无同轮XFS或动态回收证明。

[runtime-netpoll负向验证](metadata-fuse-netpoll-validation-20261113.md)记录同GMAX8的12例RAM FUSE对照：P1/P16六个配对均回退，中位−13.31%/−11.31%，不采用外部fork。保留CPU窗口区别及实际NB/epoll证据，不把读串行源码事实归因为已证瓶颈，不与受污染GMAX或历史XFS混算。

[GOMAXPROCS探索](metadata-fuse-gmax-exploration-20261113.md)保留24个RAM FUSE样本和CPU/配对数字；因外部枚举进入活跃挂载整组降级为受污染探索，不用于判断稳定收益、调整默认值或改变XFS差距结论。

[native准备暂存复用对照](metadata-native-prepare-validation-20261113.md)区分十组RAM准备微基准与18例同盘FUSE删除：多回调分配下降，单同步Put微回退1.51%；真实P1/P16配对变化+0.67%/+0.32%且轮次符号混合，没有确认FUSE提速，XFS仍快约2.70/2.32倍。

2026-11-13 的[native启动回放实测](metadata-native-replay-validation-20261113.md)保留同一1.58GB WAL、三轮AB/BA/AB暖态public OpenNative对照：中位32.71→13.81秒，累计分配34.26→4.97GB。六次完整KV、正常Close及WAL字节验证通过；Open含原fsync/init，不是FUSE/XFS吞吐或冷盘恢复速度。

2026-11-13 的[原子删除门禁实测](metadata-typed-unlink-performance-20261113.md)绑定干净 `929cc610` / `8fdd3b8`，同盘18例共540万次成功删除。新版单并发配对中位回退3.47%、16并发提升6.47%；XFS仍快约2.76倍/2.21倍（配对中位）。原正式run末例启动超时后只续尚未执行的一例，原失败及全部短验证保留；额外parent GETATTR由独立协议日志确认，不能据此声称CPU占比或整体达到XFS。

2026-11-11 的[增量更新报告](metadata-update-performance-20261111.md)和[原始 JSON](metadata-update-performance-20261111.json)记录非 raw 写回接入单 chunk 更新、属性专用事务的三轮微基准。65,536 槽位时，单块更新分配由约 38.8 MB 降至 1.7 KB，纯属性由约 44.0 MB 降至 0.7 KB；计时包含批量 KV 提交而非逐次 fsync，不能作为业务吞吐倍数。

### 百万文件生命周期：生产 bbolt + FUSE

2026-11-04，mdtest 4.0.0，单进程、深度 4、分支 10、百万个零字节叶文件。固定 4 MiB、codec=raw、16 GiB cache、16 workers、队列 512。bbolt 修改采用有界异步合并，后台每 50 ms 同步；create/unlink 返回不代表逐操作 fsync。

| 操作 | 原 append-only 基线，ops/s | bbolt，ops/s |
| --- | ---: | ---: |
| 目录创建 | 24,381 | 29,220 |
| 文件创建 | 16,036 | 17,653 |
| 目录 stat | 53,040 | 57,327 |
| 文件 stat | 54,048 | 53,920 |
| 文件 open/close | 17,322 | 18,161 |
| 文件删除 | 9,701 | 24,316 |

bbolt 文件删除提高 2.51 倍；stat 基本持平。冷进程重挂同一百万文件树后，另一次删除为 26,896 文件/s。活跃百万文件的冷进程 FUSE 挂载就绪为 5.226 s，元数据库大小为 285,294,592 字节；删除后页可复用，文件不会自动缩小。

该完整生命周期只测一轮，重挂删除是额外单轮，不是多轮中位数。测试二进制 SHA-256、队列与 fsync 边界见 [bbolt 百万文件报告](benchmark-bbolt-metadata-20261104.md)及[原始 JSON](benchmark-bbolt-metadata-20261104.json)。

### 大目录、随机查询与 XFS 对照

2026-11-04，真实 FUSE，零字节文件；数据集分别为 10 万平目录、百万平目录、1000×1000 分层目录。以下 compactfs 数值来自目录分页和 xattr 优化后的复测，XFS 为同机基线；stat/ReadDir 的 XFS 列来自较早基线，`ls -ln` 为后续复测，不据此计算同轮优化倍率。

| 场景 | XFS | compactfs |
| --- | ---: | ---: |
| 10 万集合随机 stat，单并发 | 509,731 ops/s | 79,693 ops/s |
| 百万集合随机 stat，单并发 | 502,996 ops/s | 50,913 ops/s |
| 百万单目录完整 ReadDir(256) | 5,496,491 项/s | 169,940 项/s |
| 百万单目录首批返回 | 0.082 ms | 1.935 ms |
| 百万单目录 `ls -ln` | 4.381 s | 20.905 s |
| 1000×1000 完整 ReadDir(256) | 5,343,867 项/s | 170,969 项/s |

首批返回从初始的 726.93 ms 降到约 2 ms；百万目录 `ls -ln` 的同卷前后对照为 35.368 → 20.905 s。完整目录吞吐和随机 stat 没有随之提高。后者大部分请求仍触发 FUSE Lookup；当前 RAM 索引已经命中，增加另一层数据库缓存不能消除内核与 daemon 的往返。

以下为优化后同一百万集合、每案例 20 万次随机请求，延迟单位为 **µs**：

| 操作 | 并发 | ops/s | P50 | P95 | P99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| stat | 1 | 50,913 | 18.589 | 23.063 | 28.235 |
| stat | 32 | 265,656 | 23.213 | 639.322 | 1,332.887 |
| stat | 64 | 463,608 | 2.385 | 444.139 | 1,448.661 |
| stat | 128 | 364,755 | 19.479 | 1,633.494 | 3,897.590 |
| lookup / openat(O_PATH)+close | 1 | 52,798 | 18.781 | 22.531 | 24.518 |
| lookup / openat(O_PATH)+close | 32 | 239,196 | 21.244 | 780.813 | 1,612.585 |
| lookup / openat(O_PATH)+close | 64 | 457,351 | 20.503 | 499.413 | 1,305.980 |
| lookup / openat(O_PATH)+close | 128 | 319,548 | 19.464 | 2,171.260 | 4,436.942 |

这些是 syscall 负载，含 VFS 缓存与排队，不是独立元数据库 API。并发案例复用挂载，内核命中情况会变化，不能把列间差值全归为数据库并行扩展。READDIRPLUS 已携带属性，百万目录 `ls` 只有一次独立 Getattr；并非再次逐文件查询属性。

条件、源码分析及复现见[元数据性能调查](metadata-performance.md)，数据见[优化后 JSON](benchmark-metadata-xattr-after-20261104.json)与 [XFS/初始基线 JSON](benchmark-metadata-baseline-20261104.json)。这轮未执行 drop_caches；没有原生 ext4 测试卷。

### 独立 Pebble 原型：速度、内存与 L1

**这里测试的是 `fs/meta/pebble` 的按需 I/D 原型，不是 CLI 的生产 PebbleEngine，也不是 FUSE 性能。** 生产 bbolt/Pebble 共用 Namespace 的 RAM 索引，目前选择引擎不会自动获得以下内存表现。

2026-11-04，百万平目录候选集，每个随机案例 20 万请求，以下为第二轮；宿主页缓存保留：

| 独立 API / 进程指标 | RAM Namespace | Pebble only，64 MiB block cache |
| --- | ---: | ---: |
| GetAttr，单并发 | 1,892,544 ops/s | 221,602 ops/s |
| GetAttr P50 / P99 | 0.307 / 0.743 µs | 2.840 / 9.601 µs |
| Lookup，单并发 | 1,405,011 ops/s | 96,590 ops/s |
| Lookup P50 / P99 | 0.495 / 1.012 µs | 11.253 / 18.812 µs |
| GetAttr，32 并发 | 8,625,902 ops/s | 519,491 ops/s |
| ReadDir(256)，单并发 | 3,149,430 项/s | 446,832 项/s |
| GetAttr 案例数据库打开 | 1.168 s | 0.004 s |
| 同案例 GC 后保留堆 | 312.5 MiB | 78.7 MiB |
| 同案例 HeapObjects | 1,014,020 | 54,905 |
| 同案例 RSS | 579.6 MiB | 192.5 MiB |

另一组只读 GetAttr 实验，百万条目、32 并发、第三轮结果：

| 方案 | ops/s | RSS | L1 命中率 |
| --- | ---: | ---: | ---: |
| Pebble 64 MiB | 543,691 | 213.0 MiB | — |
| Pebble 64 + FreeCache 64 MiB | 1,295,482 | 408.2 MiB | 64.6% |
| Pebble 64 + Ristretto 64 MiB cost | 937,814 | 576.6 MiB | 49.4% |
| Pebble 128 MiB | 3,608,597 | 188.9 MiB | — |

本工作集下扩大 Pebble block cache 比加入独立 L1 更合适，尚未引入生产 L1。GC 次数、暂停、每轮内存和物理读取计数见[原型 JSON](benchmark-metastore-20261104.json)与[缓存 JSON](benchmark-metacache-20261104.json)，不能将不同进程的 RSS 直接作为每条 inode 成本。完整分析见 [Pebble 实验](metadata-pebble.md)。

## FUSE 数据读写

以下均为实际完成 **10 GiB** 的 fio 顺序写入与读回；约 50% 可压缩输入，固定 4 MiB、NVMe raw 写回与本地 backend。顺序请求为单 job、1 MiB、iodepth=32、direct=1。不同日期/版本分行标注，不能视为同一窗口的算法排名。

| 模式 | 测试版本 / 日期 | 前台写 MiB/s | 完整写入至 backend MiB/s | raw 热读 MiB/s |
| --- | --- | ---: | ---: | ---: |
| 不压缩 + SSD | c671e27 / 10-31，单轮 | 1,656 | 1,557 | 5,648 |
| CPU gzip level 1 + SSD | bd52df0 / 10-31，三轮中位数 | 1,695 | 1,594 | — |
| 四核 FPGA gzip + SSD | e94b312 / 11-01，三轮中位数 | 1,652 | 1,557 | 6,619 |

CPU 最终版空 compactfs cache 的 backend 完整 CRC 读为 2,629 MiB/s。11-01 FPGA 组相同边界的 backend 解压读为 647 MiB/s；该行在后续固定 Huffman 解码优化之前，更新后的真实 NBD/ext4 结果见下文。`—` 表示本摘要不填入其他窗口的热读值。

FPGA 组每轮编码及新 backend 对象数均为 2,560，CPU 编码回退、预测跳过和错误均为 0；每轮结束 dirty/pending 归零，raw 热读与空缓存 backend 读均完整校验。这组的存储比例约 53.64%。

原始报告：[CPU/none 优化与最终选择](benchmark-optimization-20261031.md)、[JSON](benchmark-optimization-20261031.json)；[四核 FPGA 持续压缩与 FUSE](benchmark-fpga-capacity-20261101.md)、[JSON](benchmark-fpga-capacity-20261101.json)。前台覆盖写曾测到 3,041 MiB/s，但含 backend 排空只有 1,619 MiB/s，不能作为新文件持续持久化速度。

## 块设备数据读写

2026-11-02，daemon `160ea24`；实际 10 GiB、单轮、50% 可压缩、关闭预测，四条 NBD 连接；其他 fio 参数同上。每 4 KiB 有独立偏移与 CRC32C，压缩组完整编码 10 GiB，无重复块/CPU 回退，最终排空归零。

原始 NBD 设备上的吞吐如下；对照是在 `/data1` XFS 上创建的 direct I/O 文件，未写原始 NVMe：

| 模式 | chunk | 前台写 MiB/s | 完整写入 MiB/s | 热顺序读 MiB/s | backend 读 MiB/s | 4 KiB 热随机读 IOPS |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| XFS direct 文件 | — | 3,144.96 | — | 5,919.08 | — | 358,904 |
| NBD none | 64 KiB | 904.51 | 874.67 | 4,229.66 | 3,234.37 | 98,867 |
| NBD CPU gzip | 64 KiB | 739.24 | 533.57 | 4,137.37 | 1,167.35 | 96,282 |
| NBD FPGA gzip ×4 | 64 KiB | 758.46 | 403.68 | 4,351.89 | 1,222.54 | 97,371 |
| NBD none | 4 MiB | 1,680.34 | 1,580.41 | 4,419.51 | 4,452.17 | 127,370 |
| NBD CPU gzip | 4 MiB | 1,486.86 | 1,409.24 | 4,243.68 | 2,886.95 | 126,440 |
| NBD FPGA gzip ×4 | 4 MiB | 1,507.43 | 1,424.04 | 4,391.08 | 837.83 | 125,891 |

backend 读前重启进程并禁用 SSD cache，宿主页缓存保留，解压由 CPU 执行。4 MiB 的对象数为 2,560，64 KiB 为 163,840；对象与调度成本对小块尤其明显。该表早于 11-02 的解码优化。

在 NBD 上创建 ext4 后，4 MiB 组完整写入分别为 none 1,597.93、CPU gzip 1,376.08、FPGA gzip 1,396.05 MiB/s。FPGA 编码 worker CPU 时间为 13.27 秒/10 GiB，CPU gzip 为 22.90 秒，下降约 42.1%；存储比例分别为 53.52% / 50.00%。这些单轮速度接近，不能据此认定 FPGA 一定提高文件系统吞吐。

同一份报告的 mdtest（1000 个空文件、3 轮均值）中，原生 XFS 文件创建 100,855/s，ext4/NBD 三种算法约 75,706–77,737/s。这里测的是 Linux ext4 的元数据路径，每秒近百万的热 stat 不能代表大工作集查询，也不能用 NBD/ext4 数值代替 compactfs FUSE 元数据性能。

全部 ext4、64 KiB/4 MiB、CPU/空间数据见[块存储报告](benchmark-block-performance-20261102.md)与 [JSON](benchmark-block-performance-20261102.json)。

## 压缩组件

### CPU 与 FPGA 编码对照

2026-11-01，RAM 输入/输出、约 50% 可压缩数据、64 MiB chunk。CPU 为预热复用的独立纯 Go 编码器，8 路合计；FPGA 为整卡 SDK 调用，三轮中位数。gzip 来自同轮原始对照，LZ4/Zstd FPGA 列采用后续优化固件，其 CPU 对照沿用原始记录。

| 算法 | CPU 1 路 GB/s | CPU 8 路 GB/s | FPGA SDK GB/s | FPGA 核数 | 存储比例：FPGA / CPU |
| --- | ---: | ---: | ---: | ---: | ---: |
| gzip level 1 | 0.597 | 4.702 | 6.869 | 4 | 53.629% / 50.123% |
| LZ4 | 2.311 | 17.096 | 3.714 | 4 | 51.245% / 50.219% |
| Zstd SpeedFastest | 2.712 | 13.140 | 0.605 | 2 | 50.568% / 50.012% |

CPU 与 FPGA 采用的窗口、块结构和编码策略不同，格式相同不代表压缩比相同。gzip SDK 使用头部/trailer 快速检查；LZ4/Zstd SDK 调用包含完整 CPU 解码校验，所以该列包含校验成本。所有组均在发布结果前完整解压并比较原文，不使用 compactfs 的预测跳过、去重或 CPU 回退。

较接近默认 4 MiB 分块的组件数据为：gzip FPGA 5.631 / CPU 8 路 4.842 GB/s；优化后 LZ4 FPGA 2.143 / CPU 18.153 GB/s；优化后 Zstd FPGA 0.459 / CPU 17.812 GB/s。更大 chunk 的成绩不能直接代入默认文件系统。

条件与三轮范围见[算法对照](benchmark-algorithms-20261101.md)、[原始 JSON](algorithm-performance-20261101.json)、[LZ4/Zstd 优化](algorithm-optimization-20261101.md)与[优化 JSON](algorithm-optimization-20261101.json)。当前 LZ4/Zstd FPGA 仍慢于本机 8 路 CPU；MinLZ 的单独测试见 [MinLZ FPGA 报告](benchmark-minlz-fpga-20261101.md)。

### 四核 gzip 持续容量

同日后续测试，NUMA 0 绑核、8 Go P、四个 FPGA 核、64 MiB chunk，每轮真正编码 **96 GiB**。计时包含 CRC、设备打开关闭、DMA、寄存器访问和结束检查；输入生成、预分配及解码校验在计时外，输出全部保留 RAM。

| 输入 | 轮数 | 压缩速度 GB/s | 存储比例 |
| --- | ---: | ---: | ---: |
| 约 50% 可压缩 | 3 | 7.289 / 7.288 / 7.291 | 约 53.64% |
| 确定性随机 | 1 | 6.985 | 约 105.53% |
| 重复文本 | 1 | 7.394 | 约 2.778% |

四核各一个 10 GiB member，合计 40 GiB，另测到 7.423 GB/s。所有输出完整标准 gzip 解压并逐字节比较通过；随机组也实际经过 FPGA，没有把 raw 替代当作编码成绩。compactfs 实际遇到压缩后变大时会存 raw。

来源：[持续容量报告](benchmark-fpga-capacity-20261101.md)与 [JSON](benchmark-fpga-capacity-20261101.json)。这是压缩组件吞吐，不代表 FUSE/NBD 或 SSD 已达到 7 GB/s；也没有实测出整条文件系统链路的 8 GB/s。

## 解码速度

2026-11-02，纯 Go 固定 Huffman 快速路径。同一真实 gzip 输入、4 MiB 原文、三轮中位数，吞吐按解压后字节计算：

| 输入 / 并发 | 旧 MiB/s | 优化后 MiB/s |
| --- | ---: | ---: |
| FPGA 编码的 gzip，CPU 单路 / 1 P | 260.46 | 405.81 |
| FPGA 编码的 gzip，CPU 四路 / 4 P | 1,036.75 | 1,616.57 |
| CPU 编码的 gzip，CPU 单路 / 1 P | 1,068.57 | 1,068.79 |

这张表的 FPGA 指**数据由 FPGA 编码**，解码运行在 CPU 上。预热后每次 FPGA 样本解码的分配从 41,112 B / 13 次降至 80 B / 2 次，首次完整输出缓冲分配另计。

同一份 ext4/NBD 10 GiB 数据，旧→新、新→旧、旧→新交替读回，关闭 raw SSD cache、每轮重启、4 P/4 并发、128 MiB 解码缓存，宿主页缓存保留：

| 指标 | 旧版 7bf36e0 | 优化后 42f6a2e |
| --- | ---: | ---: |
| backend 解压完整读，中位数 | 833.94 MiB/s | 1,164.17 MiB/s |
| worker CPU 时间 / 10 GiB | 44.48 s | 30.62 s |

六次读取均完整 CRC32C 校验，吞吐提高约 39.6%，worker CPU 时间下降约 31.1%。完整方法、分配及原始轮次见[解码优化报告](gzip-decode-20261102.md)与 [JSON](gzip-decode-20261102.json)。

## 复现入口

先构建当前二进制。FUSE 测试需要 Linux FUSE；块测试还需要 root/NBD、fio 与 mkfs.ext4，`--mdtest /path/to/mdtest` 可追加 mdtest。以下脚本会在 `/data1` 创建自己的测试目录，需预留数据与缓存空间；不同版本结果须记录实际 SHA-256，不能把日期报告中的旧成绩标作新 HEAD 的结果。

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
CGO_ENABLED=0 GOWORK=off go build -o bin/metadata-bench scripts/benchmark-metadata.go

# 实际 FUSE + XFS，默认包含百万级数据集。
python3 scripts/benchmark-metadata.py \
  --binary "$PWD/bin/compactfs" --bench "$PWD/bin/metadata-bench" --label current

# 独立按需 Pebble 原型，不是 FUSE。
CGO_ENABLED=0 GOWORK=off go run scripts/benchmark-metastore.go --help

# NBD CPU/不压缩，10 GiB；脚本只格式化自己创建的测试卷。
sudo python3 scripts/benchmark-block.py --codecs none,gzip --chunks 64KiB,4MiB \
  --binary "$PWD/bin/compactfs" --size-mib 10240
```

四核 FPGA、纯算法容量及旧/新解码交替测试需要报告匹配的 SDK/worker/固件与输入，按对应报告复现。不要为了复测文档更新重刷用户现用设备或修改现有数据卷。

元数据 helper 的 stat/lookup 支持 `-query-pattern random|sequential`，默认
random 保留原有固定种子、有放回的查询序列。需要完整预热时，对已 seed 的
自有 fixture 单独运行同动作、`-query-pattern sequential -operations N -files N`；
并发 worker 按全局操作序号分担路径，恰好覆盖一次全部 N 个目标。操作数小于
N 只覆盖前缀，大于 N 则绕回；JSON 的 `query_pattern` 记录本次模式。
正式样本应另存，stat 和 lookup 采用独立目标，避免前一个动作预热后一个动作。
该参数不清缓存，也不使 FUSE 重挂首遍与 XFS seed 后热缓存成为相同冷态。

Python runner 可显式加 `--relative-paths`，让非 seed 的 Go helper 动作以各自
fixture 为工作目录、传 `-root .`，双方使用相同的相对查询路径；chdir 在 helper
API 计时外。默认仍测 absolute 路径。整体报告的 `path_mode` 记录所选模式，
每行另存绝对 `fixture_directory` 及实际 `path_mode`；seed 和独立的 ls-ln
保持 absolute。两种模式分开比较；该选项不增加完整预热、动作隔离或公平冷态。

## 已知缺口

- 当前可切换生产 PebbleEngine 已通过跨引擎读写、备份、真实 FUSE 和 SIGKILL 恢复验证，但还没有与生产 bbolt 同窗口的完整性能对照。独立原型数据不能替代它。
- Afero 的功能、重开及同步有验证，尚无与 FUSE/NBD 同数据集的独立吞吐表；共用 core 不等于协议开销相同。
- 目前没有清空整机 page cache 的物理冷 SSD 数据；metadata cache miss、进程重启和空 compactfs cache 都不等同于物理盘读取。
- NBD 上的 ext4 有测，原生 ext4 与 XFS 的百万文件同条件对照未测。早期小规模 mdtest 的百万级热 stat 主要受内核缓存影响。
- 4 KiB 长期随机写、持续写放大、千万文件长时间 RSS/GC 稳定性仍待测，现有大块顺序吞吐不能代替这些指标。
- 当前元数据热路径仍有全量 Namespace 索引，FUSE 百万文件随机查询与大目录扫描离原生 XFS 有明显差距。

## RAID / EC 验证状态

新增阵列已完成 single、RAID0/1/5/6/10/50/60 与 EC 的真实 FUSE 完整性、成员丢失、离线修复和 metadata 备份重建验证，见[结果与复现](storage-arrays-validation-20261104.md)。成员目录共用一块 NVMe，本轮没有测量 RAID/EC 的持续吞吐；以上单后端性能数字不适用于估算新阵列速度。

2026-11-11 五块独立 NVMe 的 Local Array 三轮结果为：5×XFS direct fio 写/读 17,250.59/27,108.82 MiB/s，Array 对象 API 9,291.50/13,107.15 MiB/s，FUSE 6,838.38/8,879.65 MiB/s。RAID0 按对象散列，无冗余；Array 保留整 part 的 spool、SHA-256 和临时文件返回。旧报告的 SPDK 列采用另一套原生聚合，历史数字与条件见[原报告](xfs-array-raid0-performance-20261111.md)及[JSON](xfs-array-raid0-performance-20261111.json)；同 Array 的 Local/SPDK 比较见[后续报告](spdk-array-raid0-performance-20261111.md)。

[CREATE 首句柄与新 inode 登记快路径](metadata-create-open-fastpath-validation-20261116.md)记录本地 CREATE 的 Entry 复用和 `O_EXCL` KnownUnique bridge 登记；三轮 fresh FUSE 中 create P1/P16 中位分别提升 3.17%/1.63%，不代表整体命名修改或 XFS parity。

## SPDK 与 Local backend 对照（2026-11-05）

2026-11-05，`/data1` XFS、16 GiB 独立 regular file、单 CPU、三轮中位数。1 MiB/QD32 直接顺序写：fio libaio 3,869.90 MiB/s，SPDK AIO 3,837.95 MiB/s；读为 7,042.18/6,957.87 MiB/s。SPDK 文件 AIO 仍走内核 NVMe；该次实验未测量原生 NVMe 直通。旧对象服务与工具见[SPDK 归档](spdk-archive.md)，以下保留原实验结果。

4 KiB/QD128 随机读为 359,384/439,767 IOPS；fio 改用完成队列轮询后为 421,105 IOPS。随机写 SPDK 吞吐提高约 10%；尾延迟另用 fio 总延迟补测，避免把 CLAT 与 SPDK bdev 延迟混用。不能据此承诺 compactfs 提升同样倍率。

独立测当时的 Local.PutImmutable，每例 4 GiB、4 MiB 唯一对象，包含文件/目录同步；8 CPU、32 并发中位数为 **3,193.81 MiB/s**，累计 60 GiB 对象读回校验通过。它没有计入压缩、去重、元数据或 FUSE。条件、单核/多核、尾延迟和原始 JSON 见 [SPDK 报告](spdk-20261105.md)。

## 可选逐操作历史的写入成本

2026-11-04，真实 FUSE，CPU gzip，4 MiB raw 窗口，每轮 16 MiB 可压缩数据，单流 256 KiB pwrite、三轮。后两轮命中去重，中位数不代表纯编码速度。bbolt/Local 默认关闭历史时 Write 2106.91 MiB/s、backend 完成 880.09 MiB/s；开启历史时分别 75.36/71.18 MiB/s，确认边界变为每次写都完成 backend。首次实际编码时，开启历史为 32.83/32.15 MiB/s。清除重复同步前开启仅 24.33/23.87 MiB/s；没有通过减少版本或弱化同步提升速度。

这些是小数据集历史策略微基准，不能替换上文 fio 或大文件指标。新建测试卷仍共享 `/data1` 的 NVMe 和宿主页缓存。备份、误删回滚、强杀恢复及 raw 历史校验均通过，详见[文件历史实测](history-validation-20261104.md)与[原始 JSON](history-validation-20261104.json)。

2026-11-05 的显式 journal 模式保留异步窗口聚合，local fsync 确认日志/raw/metadata、backend sync 再确认远端；严格 backend 仍是开启历史的默认值。`c5a6c12`，512 MiB 可压缩数据、两名 worker、CPU gzip level 1、三轮真实 FUSE：

| 存储 / 历史 | 首轮 Write MiB/s | 首轮 backend 完成 MiB/s | 三轮 Write 中位数 | 三轮 backend 中位数 |
| --- | ---: | ---: | ---: | ---: |
| bbolt/Local，关闭 | 2515.82 | 1609.90 | 2558.60 | 2375.45 |
| bbolt/Local，严格 backend | 45.23 | 45.19 | 77.99 | 77.89 |
| bbolt/Local，journal | 940.82 | 911.53 | 1157.48 | 1113.69 |
| Pebble/EC(2+1)，严格 backend | 40.16 | 40.13 | 73.09 | 72.99 |
| Pebble/EC(2+1)，journal | 768.35 | 746.29 | 1162.83 | 1114.78 |

后两轮复用数据，编码次数为 0，中位数不代表首次压缩速度。旧版同规格 bbolt 严格模式首轮 32.07/32.05 MiB/s，新 journal 为约 29.34/28.44 倍；确认边界不同，未达到所有场景稳定 30 倍。保持严格确认时只改善约 1.41 倍。不可压缩 512 MiB 单轮、两名 worker，journal bbolt/Local 为 426.75/414.69 MiB/s，Pebble/EC 为 221.08/215.24 MiB/s。祖先索引、随机数据、内存/GC、逐步提交和恢复证据见[完整报告](history-performance-20261105.md)与[原始 JSON](history-performance-20261105.json)。本轮未使用 FPGA，也未重测 fio/mdtest，不覆盖上文相应历史测量。

分布式开发拓扑的同机多进程FUSE/RF3故障回归、接收缓冲和持久导入A/B见[2026-11-09报告](distributed-validation-20261109.md)。数据不代表跨机网络或Meta主从性能。

分布式后续实现的真实主备切换、RF3直连/代理、压缩节点回退、协调备份恢复与三轮同边界性能见[v1报告](distributed-v1-validation-20261109.md)及[原始JSON](distributed-v1-validation-20261109.json)。其单Meta A/B与双Meta功能样本分别记录，未测物理跨机或FPGA吞吐。

2026-11-12 自研 native 元数据引擎的两轮实现、批量提交及 Range 分配优化见[实测报告](metadata-native-validation-20261112.md)与[JSON](metadata-native-validation-20261112.json)。同盘四轮对照中，native 的单线程 create 为 15,771 次/s、rename 为 19,433 次/s，bbolt 分别为 16,153 和 18,501；多数操作未整体超过 bbolt，与原生 XFS 仍有明显差距。这些是空文件元数据 API 返回吞吐，不能替代上文数据 I/O、逐文件持久写或分布式测量。

2026-11-12 的挂载进程元数据缓存、RAM目录、默认PLUS与显式AUTO对照及验证范围见[集成实测](metadata-cache-validation-20261112.md)和[摘要JSON](metadata-cache-validation-20261112.json)。旧报告保留原版本与结果。

2026-11-13 整理的[独占本地缓存与 XFS 对照](metadata-kernel-cache-validation-20261113.md)记录干净 b14a15e 的 132 个三轮样本：10 万项完整预热后 stat 达到本轮 XFS 的约 90%–92%，遍历加 Info 约 95%，名字遍历的独立长窗口控制高约 16.6%。修改操作仍明显落后，部分项目回退；cache-off 控制卷工作集不同，不能据此归因一致性开销。84 个轻量 xfstests PASS 不代表全量兼容性认证，后续实现不能沿用这些数字作为新源码实测。

同日[SetAttr 长窗口验证](metadata-setattr-validation-20261113.md)将新旧版及开关控制置于同一十万文件卷：干净 c4e7e5f 的 chmod 单线程/16并发为 69,831/173,370 次/s，比同轮 b14a15e 高 14.7%/10.0%，仍仅为 XFS 的约 16.3%/6.5%。30 个至少两秒的正式窗口共 2560 万次 API 操作，确认边界和旧工具 EINTR 失败另列；不覆盖旧表或外推其他修改。

随后[修改区间分配验证](metadata-interval-validation-20261113.md)将启用路径每次的 16B/1 次闭包分配降为零；禁用区间在单 CPU 微基准中约慢 2.7ns。这里只测 RAM/mock 包装层，未重跑端到端 FUSE 吞吐，不能用约42%的包装层耗时下降推算整体收益。

同日[关闭文件 SetAttr 实机对照](metadata-fastgate-validation-20261113.md)验证干净6c1ecaa：同一十万文件卷30个长窗口、2600万次chmod，单线程/16并发为73,276/211,088次/s，比本轮741基线高4.82%/20.30%，仍比本轮XFS慢5.86倍/12.66倍。Open约十余ns额外固定成本、4次只读statx重试和API/持久化边界均保留；四份CPUprofile独立采集，不将嵌套百分比或core微基准推算为整体收益。

随后[属性锁与 FUSE 成本验证](metadata-fuse-cost-validation-20261113.md)拒绝了共享属性锁候选：同卷三轮 P16 回退8.99%，候选未合入。独立最小 RAM FUSE 参照的 P1/P16 为93,149/434,861次/s，同轮 XFS 为429,949/2,635,460次/s；移除数据库后仍有请求路径差距。RAM不提供持久化，不能作为同语义性能或数学上限；产品API吞吐、独立参照与待测传输方案分开记录。

[官方Go-FUSE候选验证](metadata-gofuse-validation-20261113.md)另以24个RAM样本评估精确cddb592：Err-only约提高2%，显式访问Done后P16三轮均回退，中位−2.18%。因此保留现有v2.12.1，未迁移产品API；两组参照不提供新版产品吞吐或精确分配因果结论。

[短窗口轮询验证](metadata-fuse-poll-validation-20261113.md)另测24个同100k文件的RAM样本及CPU：20µs轮询P1中位提高10.05%但逐轮不稳定，CPU-s/百万次增加153.9%，P16吞吐下降4.10%。该外部原型不进入产品，官方阻塞读取保持；空闲唤醒、诊断计量边界和默认禁用smoke另列。

[Native私有节点复用验证](metadata-native-ownership-validation-20261113.md)以同十万文件四轮32样本测得：P1基本持平，P16从215,862到225,124次/s（组中位+4.29%，配对中位+3.96%）。同轮bbolt为208,911，XFS为2,520,193次/s；目标仍未达成。保留小事务微回退、批次大小、API/Sync确认和CPU观察边界，默认引擎及生产未变。

[Setattr 可选字段筛选](metadata-setattr-fields-validation-20261114.md)完成共同分配基准、1280万次原生 screen 与3840万次同轮 XFS 正式对照。mode-only 从60B/5次降到4B/1次分配，但正式P1两对吞吐均回退、配对中位−1.27445%，P16为+0.93432%，候选未采用。XFS四窗仍快约6.23–12.15倍；API、全量验证后的fsync调用和普通重开分列，不能把API+sync之和称持久吞吐。主线仅新增共同测试/基准，整体XFS目标未达。

[SetAttr 分支分配验证](metadata-setattr-branch-allocation-validation-20261116.md)将同一优化扩展到所有可选字段：缺省请求从5次分配降到0次，mode-only从60B/5次降到4B/1次；显式时间仍保留字段所需分配。20,000空文件、3轮真实 FUSE chmod 中位数约提升1.3%，但XFS仍约快2.9倍。属性语义、权限拒绝顺序、NOW共用取时和持久化重挂验证保持通过；这不是整体XFS达标结论。

[Native 属性值所有权筛选](metadata-native-owned-value-validation-20261114.md)用12格/72行区分捕获回调准备、完整属性编码/发布/准备与普通事务控制。紧凑候选降低分配且保留容量不增，但普通Put的256回调耗时中位增加6.43529%，完整native流水线同批仅下降0.16254%，未过预设门槛；候选未采用，也未构建R7产品或进行新FUSE/XFS测量。主线仅新增共同测试/基准，既有XFS差距仍有效。

2026-11-15 的[目录索引迭代遍历验证](metadata-directory-index-iterative-validation-20261115.md)将有序 AVL 分页从递归调用改为固定栈中序遍历。100k 条目、256 项页的三组 RAM 名称页中位耗时从 4904/5219/5353ns 降至 4395/4876/4876ns，分配数均为1次、9472B；真实 FUSE 目录 cookie/完整性回归通过。该结果只覆盖 Namespace RAM 页，仍需与 FUSE 往返和同条件 XFS 分开评估，整体 XFS 目标未因此宣称达成。

随后[名称页直接收集验证](metadata-directory-names-direct-validation-20261115.md)在同一固定栈遍历上移除 `ReadDirNames` 的每项闭包回调，仍逐项检查 context。三组中位耗时进一步为 3746/4112/4052ns，分配保持9472B/1次；取消、EOF零分配和真实FUSE目录回归通过。该 RAM 层结果不代表 FUSE 往返或 XFS 端到端已达标。

[属性页直接收集验证](metadata-directory-entries-direct-validation-20261115.md)将 `ReadDirPageSnapshot` 的有序索引回调改为同语义的直接收集。100k 条目、256 项页三组中位耗时从固定栈版本的 24019/26122/26728ns 降至 22967/23944/25212ns，分配保持49152B/1次；索引分歧、取消和完整目录回归通过。该路径用于 RAM 完整属性页，不能代替 FUSE/XFS 端到端对照。
2026-11-15 的[目录属性页 child 查询验证](metadata-directory-index-child-lookup-validation-20261115.md)利用 AVL 节点已携带的 inode，移除属性页每项对 `children[parent][name]` 的重复哈希校验；两份索引仍在同一 Namespace 读锁下成对发布，snapshot 缺失 inode 仍报分歧。6 对 fresh FUSE/XFS 交错窗口中 compactfs `readdir` 配对中位 +3.01%、`readdir-stat` +2.49%，队列与错误均清零；XFS 差距仍存在。

同日[bbolt 分组分配器状态验证](metadata-bbolt-allocator-batch-validation-20261115.md)在批量事务内缓存 `next_inode` 并尾部一次写回；p1/p16 真实 FUSE 对照的 create 小幅改善，unlink/rename 接近噪声且部分回退，严格 p16 三轮约为 create +1.0%、unlink +1.1%、rename +0.4%。读己写、回滚、队列/raw/dirty 清理和确认边界通过；该局部收益不代表命名修改达到 XFS。

[FUSE 登记候选筛选](metadata-fuse-registration-candidate-rejection-20261115.md)记录整页 child 锁批处理和单锁 KnownUnique 两项方案的 fresh 36 样本负结果；两者均通过错误/队列清理检查但分别回退 `readdir`/`readdir-stat`，未进入产品。

[默认属性视图快路径](metadata-permissions-fastpath-validation-20261115.md)在 FUSE 默认无 mask/固定 UID/GID 时绕过每项 `permissions.attr` 的无效分支。同一 100k 卷 12 次交错 fresh 挂载中 `readdir` 中位 +3.39%、`readdir-stat` +3.24%，配置权限视图、race 和真实目录回归通过；FUSE 请求粒度、TTL、FORGET 与持久化边界未改，整体仍未达到 XFS。

[同 inode rename no-op](metadata-rename-noop-validation-20261115.md)在命名空间确认目标已指向源 inode 后跳过无意义的 `WriteStamp`；单线程 RAM 基准约降低16%，hardlink/rename 回归通过。该收益只属于 no-op 分支，普通命名修改与 XFS 对照仍未达标。

[关闭句柄命名修改路径](metadata-mutation-openmap-validation-20261115.md)在 `mutateDentry` 已证明无 metadata 引用和打开句柄时跳过 `openMu` map 查找；同一 100k 卷 6 次交错 fresh 挂载中普通 rename 中位 −4.77%，unlink+create −0.08%。非零句柄仍排空并重试，整体命名修改与 XFS parity 仍未完成。

随后[目录属性页复用验证](metadata-directory-page-reuse-validation-20261115.md)在 FUSE 句柄内复用连续 READDIRPLUS 页的 `[]meta.Entry` backing。相对上一版属性缓存的 6 轮增量 A/B 中，`readdir` 配对中位数 +7.68%（6/6），`readdir-stat` +4.67%（4/6）；较早基线的 3 轮数字另列，不能相加。该优化只减少页分配，compactfs 仍明显慢于 XFS。

2026-11-15 的[目录属性指针缓存验证](metadata-directory-attr-pointer-validation-20261115.md)让 AVL dentry 直接携带共享的有界 inode 属性视图，生产发布路径同步维护该视图；RAM 页基准从约 20 µs 降至约 14 µs。6 轮 fresh FUSE/XFS 交错中，`readdir` 配对中位数提升 10.29%，`readdir-stat` 提升 5.01%，错误与后台队列均清零。该缓存增加每 inode 一份不含 chunks/xattrs 的属性副本及 dentry 指针；本轮 compactfs 仍明显慢于 XFS，不能宣称 parity。

随后[READDIRPLUS 已有 child 按名称登记](metadata-existing-child-byname-validation-20261115.md)把稳定 dentry 的名称探测和 bridge lookup 引用登记合并到一个回退安全的 API。严格 6 轮 fresh 100k FUSE 对照中 `readdir` 中位 +0.323%、`readdir-stat` +2.184%；全部目录完整性、队列/raw 清理及 race 回归通过。该增量仍远低于 XFS，不能作为整体 parity 结论。

同轮[FUSE reader 与 LOOKUP 缓存候选筛选](metadata-fuse-reader-cache-screen-20261115.md)显示把 reader 限为 1 的严格 6 轮仅改善 `readdir` 1.845%、`readdir-stat` 0.251%，epoch LOOKUP 缓存初测回退；没有改变默认并发或缓存确认边界。FUSE 逐请求和 4 KiB READDIRPLUS 粒度仍是数量级差距来源。

[当前 generic xfstests 验证](xfstests-current-validation-20261116.md)记录当前 FUSE 在 bbolt、native、Pebble 三种元数据引擎上的维护范围各 27 项、均 27 PASS；generic/423 的首次失败是 AF_UNIX 路径超过 108 字节，generic/002 的首次阻断是残留测试 FUSE 挂载，短路径并清理环境后均通过。

[FUSE 元数据计数索引筛选](metadata-fuse-counter-index-screen-20261116.md)将请求计数的字符串分派改为候选 `uint8` 索引；同一 100k 目录六轮真实 A/B 的 `readdir` 配对中位 −0.38%、`readdir-stat` +0.29%，方向不一致，候选撤回，未改变诊断接口或默认挂载。

[独占缓存回复 epoch 筛选](metadata-fuse-reply-epoch-screen-20261116.md)把每项 `validReply` 的 mutex 检查改为原子镜像候选；短窗 `readdir-stat` 配对中位 +0.71%，百万项长窗仅 +0.42%，低于采用门槛，候选撤回。

[READDIRPLUS 首页空 child 探测筛选](metadata-fuse-first-child-screen-20261116.md)尝试在空 child 目录跳过已有 child 探测；六轮真实 A/B 的 `readdir` −0.20%、`readdir-stat` +0.04%，无稳定收益，未改变 bridge 登记路径。

[普通文件 kind mode 筛选](metadata-fuse-kindfile-mode-screen-20261116.md)为常见 `KindFile` 增加 mode 直返分支；六轮真实 A/B 的 `readdir` +0.21%、`readdir-stat` +0.45%，未形成稳定收益，候选撤回。

[无 coherence cache 回复检查筛选](metadata-fuse-nil-reply-screen-20261116.md)绕过共享挂载 READDIRPLUS 的 nil `validReply` 调用；六轮真实 A/B 的 `readdir` +2.35%、`readdir-stat` −0.18%，方向不一致，候选撤回。
