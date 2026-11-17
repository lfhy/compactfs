# RENAME / UNLINK 并发准入筛选

本轮筛选未采用运行时代码。按目录放开命名修改的并发准入，在短窗口里提高了吞吐，但长窗口 UNLINK 没有复现收益，RENAME 的尾延迟也变差。主线继续保留原有拓扑锁、句柄排空与 Namespace 修改串行性；标准 FUSE 与可选 cpfs 传输均未改变。

## 候选及正确性边界

基线是 `3cfad6bff1828d819261b01a580a5c6ff3ca6ea6`。外部候选仅对同父目录、单链接普通文件且目标不存在的 RENAME，以及无 staging/history/打开句柄/metadata owner 的最终普通文件 UNLINK，复用 CREATE 的 `mutationMu.RLock → parent dirLock → mu` 准入。其他情况回退原路径。

UNLINK 在 inode open gate 与 core topology 读锁内排除 owner，并在最终 Namespace 锁内比较预期 inode，防止旧的无 owner 判断删除后来替换的名字。RENAME 不删除源 inode。事务回调仍拥有预编码字节，队列等待时释放 RAM 索引锁，接收后才在同一锁内发布完整名字与属性；没有提前确认持久化。

外部候选通过三引擎的回滚、取消、延迟回调所有权、目录/多链接回退、Open/Retain/Link/Rename 争用及普通 Sync/关闭重开回归，meta/core 普通与 race、三个导出包的普通测试通过。组合回归还覆盖 rename 与旧名 unlink 交错、unlink 后同名 create、延迟 unlink/create/rename 重放。最早 RENAME V1 缺少等待锁后的取消检查，仅作筛选；组合测量使用补齐检查的 V2。这些通过不能替代性能门槛，也不代表完整 xfstests。

## 真实 FUSE 对照

全部使用 Go 1.26.0、纯 Go ELF、标准 `/dev/fuse`，在 `/data1` 的独占新目录运行。每格总计 20,000 个空文件，分布到 16 个目录；P16 每个 worker 负责一个目录，P1 依次处理这些目录。六轮遍历 baseline/candidate/XFS 的六种顺序。daemon/helper 固定 CPU 8–15、`GOMAXPROCS=8`，控制器 CPU 0，构建/其他组件验证 CPU 0–3；整机并非独占。

两边 CPFS 使用 native 元数据、raw codec、4 MiB chunk、无编码缓存、`writeback=false`、`metadata-backup=false`、独占 kernel metadata cache 开启。FUSE seed 经普通关闭、同配置重挂再完整预遍历；计时从 helper 放行至所有 API 返回，包含路径格式化、计时和 worker 启动。随后对各目录 fsync，独立计时，再普通关闭和 fresh 重挂逐字段核对路径、inode/别名、mode、size、Nlink、UID/GID、rdev 和三个时间。XFS 不卸载、不丢全局缓存，故不是冷缓存等价测试。

108 个样本全部通过校验。吞吐使用六轮中位数，配对列是逐轮 candidate/base 比值的中位数：

| 操作 | worker | 基线 ops/s | 候选 ops/s | 中位数之比 | 配对变化 / 胜轮 | P95 基线 → 候选，µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| CREATE 控制 | 1 | 18,421 | 18,374 | −0.25% | −0.13% / 3/6 | 59.26 → 59.50 |
| CREATE 控制 | 16 | 40,602 | 39,591 | −2.49% | −1.80% / 2/6 | 1,634 → 1,639 |
| UNLINK | 1 | 37,566 | 37,480 | −0.23% | +1.33% / 3/6 | 28.83 → 28.96 |
| UNLINK | 16 | 50,293 | 54,001 | +7.37% | +6.46% / 4/6 | 1,193 → 1,141 |
| RENAME | 1 | 19,333 | 19,856 | +2.71% | +2.64% / 6/6 | 56.69 → 54.76 |
| RENAME | 16 | 24,322 | 25,684 | +5.60% | +4.56% / 5/6 | 1,761 → 2,262 |

P16 RENAME 的 P95 增加约 28.4%，不能只报告吞吐改善。XFS P16 CREATE/UNLINK 的 CV 分别约 58%/79%，很不稳定；RENAME P16 CV 约 3.0%。这批候选相对 XFS 的吞吐为 UNLINK P1/P16 约 34.8%/21.1%、RENAME 约 20.4%/4.6%，不能宣称接近 XFS。完整 CV、逐轮比值与来源见[结构化记录](metadata-topology-admission-screen-20261117.json)。

## UNLINK 加长确认及决定

再用相同配置、16 目录、P16、总计 100,000 文件做六轮 AB/BA，移除 XFS 以集中确认候选自身。12 个样本全部通过完整校验。基线/候选中位吞吐 `50,049 / 49,768 ops/s`，中位数之比 −0.56%，配对 −0.70%，仅 1/6 胜；两边 CV 约 0.94%/1.27%。P95 为 `1,219.79 → 1,288.22 µs`，增加约 5.6%。短窗口收益未复现，故拒绝组合候选，不继续把它作为当前实现。

另保留单目录 RENAME V1 的 72 样本筛选：P1/P16 中位数之比分别约 +1.34%/+1.53%，UNLINK 控制接近持平。它没有证明足够的端到端收益，也不能用修后 V2 的正确性回填 V1。

旧 CPU profile 中，FUSE 请求读取、回复写出和 syscall 的权重仍较高，core/Native commit 也有成本；累计调用栈时间不能相加或当作 wall time。此次结果表明仅放宽准入锁不足以解决差距。后续继续独立筛选减少重复 RAM 发布、目录节点分配，以及协议请求成本，不删除属性版本 fence、owner 门禁或 fsync。

原始材料均保留在 `/data1/cpfs-rename-unlink-20261117-tu7pn4ma`；结构化记录保存 runner/helper/ELF/补丁/原始 report 的 SHA。测量没有更新 `/usr/bin`、重挂 `/cpfs` 或加载内核模块。
