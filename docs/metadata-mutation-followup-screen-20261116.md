# 元数据修改后续候选筛选（2026-11-16）

本轮继续用真实 FUSE 挂载和 `/data1` 原生 XFS 对照筛选命名修改路径。候选必须保留 CREATE/UNLINK/RENAME 的原子可见性、句柄生命周期、异步元数据提交和 `compactfs sync` 确认边界；单轮吞吐正值不能替代并发错误和多轮结果。

## 已拒绝的候选

- bbolt `InitialMmapSize=256MiB` 的三轮 fresh FUSE AB 位于 [`/data1/cpfs-bbolt-mmap-ab-r3-20261116/report.json`](/data1/cpfs-bbolt-mmap-ab-r3-20261116/report.json)。CREATE P1/P16 中位变化为 `+0.586%/+0.204%`，UNLINK 为 `-0.892%/-0.864%`，RENAME 为 `+1.335%/-0.181%`；没有跨操作的稳定收益，因此保持默认 mmap 策略。
- 本地 FUSE CREATE 与首句柄注册合并的隔离候选，单轮 20,000 次测试约为 P1 `+2.5%`、P16 `+2.6%`，但三轮高并发调试中两轮各出现一次 EIO。候选还把 CREATE 放进全局 `topologyMu` 写锁，改变了跨目录并发边界；即使局部吞吐上升也不能合入。候选工作树为 `/tmp/compactfs-create-open-candidate`，主线没有该实现。
- 独占缓存的长 `EntryTimeout` 只做了早停的随机 stat/lookup 对照：P1 stat 约回退 `2.5%`，P32 lookup 约回退 `13.3%`，其余窗口方向混合，未进入主线。属性租约仍按现有 coherent invalidation 规则处理。
- reader 数量、epoch LOOKUP 缓存和 seqlock 版本的候选均没有通过完整的 FUSE/XFS 采用门槛。reader=1 的严格六对只让 `readdir` 中位数提升 `1.845%`、`readdir-stat` 提升 `0.251%`；LOOKUP 缓存初测反而回退约 `2%–4%`。详细原始结果见 [reader 与 LOOKUP 筛选](metadata-fuse-reader-cache-screen-20261115.md)。
- bridge 的 `AttrReady` 注册 API 试图跳过 compactfs 已填充 `EntryOut` 后的重复属性归一化，同时保留 identity、lookup 引用和 FORGET。三轮 fresh 对照原始文件为 [`/data1/cpfs-bridge-preserve-ab-r3-20261116.json`](/data1/cpfs-bridge-preserve-ab-r3-20261116.json)：`readdir` 中位数约回退 `0.20%`，`readdir-stat` 仅提升 `0.78%`，因此没有进入 vendored go-fuse 或 compactfs 主线。

## 当前结论

主线继续保留 1 ms bbolt 异步合批、Namespace RAM 目录索引、独占内核属性/目录页缓存，以及 READDIRPLUS 已有 child 按名称登记快路径。最近的修改路径 profile 仍将 CPU 分布在 FUSE 请求/回复、GC 和 bbolt 页提交；因此下一候选需要同时降低协议交互和写者排空成本，不能只优化一个 RAM 小函数。当前同盘 XFS 差距仍未消除，也没有把上述筛选写成性能达标。
