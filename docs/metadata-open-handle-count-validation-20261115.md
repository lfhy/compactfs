# 关闭文件属性读取的句柄计数快路径（2026-11-15）

本步给 `FileSystem.currentAttr` 增加一个原子打开句柄计数。没有任何共享句柄时，属性读取直接使用已经取得的 Namespace 快照，跳过 `openMu` 和 `openHandles` map；句柄创建前递增计数，句柄从 map 删除后递减。这样不会把仍在 map 中的句柄误判为关闭状态，已有 loaded 写状态仍走原来的 Handle 锁和 `AttrWithWrite` 合并。

核心 `BenchmarkLookupAttributes` 的闭文件与稀疏 inode 样本约减少 11%–12% 的查询时间；新增测试覆盖单 owner、共享 owner、并发 Open/Attr/Release，以及最终 map/count 清零。普通和 race 核心测试通过。

同一 100,000 文件卷上的 fresh FUSE ABBA 只读对照没有稳定端到端收益：`readdir` 候选两轮为 308,439 / 307,039 项/s，基线为 295,972 / 308,405；`readdir-stat` 候选为 283,881 / 276,355，基线为 295,583 / 296,058。它保留为核心属性路径的低风险优化，不能称作 FUSE 或 XFS 差距已经缩小；当前大头仍在 FUSE/go-fuse 逐项 child 注册、协议往返和内核调度。

本步不改变属性一致性、写回确认、句柄生命周期或 FUSE 缓存租约边界。完整 FUSE/XFS 目标继续由后续真实挂载回归验收。
