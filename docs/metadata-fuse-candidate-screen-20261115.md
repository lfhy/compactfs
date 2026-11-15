# FUSE 元数据候选筛选记录

本记录保存 `4916bf4` 之后针对 FUSE 元数据瓶颈的真实筛选结果。测试均使用
`/data1/cpfs-known-parent-bench-20261115/baseline-volume`，100,000 个文件，
fresh remount，操作错误为 0；生产 `/cpfs` 未触碰。没有通过稳定性门槛的候选均已
清理，没有进入运行时。

## 已拒绝的候选

- exclusive 模式的 parent-last 和 per-child LOOKUP 快照在随机 stat/lookup 中没有
  命中优势；LOOKUP 请求数保持约 63,476，三轮结果都在噪声内。epoch 失效和
  hardlink alias focused 回归通过，但额外的原子快照分配没有端到端收益。
- exclusive 模式用完整 `ReadDirectory` 属性页替代逐项 `Lookup`，仍保留每项
  identity/FORGET 登记。结合闭文件属性页快路径后，readdir 中位约下降 3.5%，
  readdir-stat 约提升 0.6%，不足以抵消页复制和内存成本；普通模式没有改变。
- 把 go-fuse NodeID 单调分配器改为 `atomic.Uint64` 的初始 4+4 窗有约 4% 的
  lookup 正向，但追加 fresh P32 窗反转为 stat −1.2%、lookup 仅 +2.2%。race、
  identity 和 FORGET 回归通过，候选已撤回。
- 真正的批量 identity 登记候选在 8 个交错目录窗口中 readdir 约 −3.2%、
  readdir-stat 约 −5.7%，比逐项路径更慢，已清理。
- 256 与 4096 目录页的十组交错结果中，readdir 中位约 +1%、readdir-stat 约
  +1.4%，没有调整默认 256。FUSE 回复仍约 4,168 个 4 KiB 请求，瓶颈在逐项
  bridge Lookup、Node 构造和身份引用登记。

## READDIRPLUS_AUTO 的取舍

独占缓存的另一组同卷 100k×3 测量中，显式 `readdirplus-auto` 的纯 readdir 约
2,425,114 项/s，而默认 PLUS 约 350k；但 readdir-stat 只有约 55,943 项/s，
默认 PLUS 约 293k。AUTO 让纯目录扫描少做属性和 identity 工作，却把随后每项
stat 变成独立 FUSE 请求，不能作为全局默认，也不能同时替代 XFS 的两类工作负载。

下一步需要协议级的批量目录身份登记或内核侧 FUSE 能力，而不是继续放宽属性租约、
跳过 lookup 引用或把 stale metadata 当作命中。
