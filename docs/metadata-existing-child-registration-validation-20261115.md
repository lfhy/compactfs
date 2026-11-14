# READDIRPLUS 已有 child 引用登记验证（2026-11-15）

本步在 go-fuse v2.12.1 快照中增加已有父子 dentry 的引用登记快路径。`addNewChild` 先检查同名 child 的 stable identity；确认仍由该父 inode 持有且 identity table 仍指向它后，只增加一次 kernel lookup 引用并写回当前 `EntryOut`。首次登记、identity 不一致、并发替换、独占创建和没有父节点的路径仍回到原 `addNewNode`。快路径不改变 NodeID、lookup 计数、父链、FORGET 或属性来源。

真实回归使用同一个已排空的 100,000 文件卷 `/data1/cpfs-known-parent-bench-20261115/baseline-volume`，每个 fresh 挂载执行同一目录的两遍完整遍历并校验 100,000 个唯一名称。条件固定为 raw、4 MiB、local worker、metadata backup 关闭、无全局 drop-caches；8 个样本按 base/candidate 与 candidate/base 交错。基线二进制 SHA-256 为 `9691a039f5f2d260cf7810763118cf7a3c5e57fed632cf1d319197e6b8595185`，候选为 `6bd3e1332a8c109af3c2aafa40ca8a67522b62cec969705e655fc5f760cf7f2c`。

| 操作 | 基线 8 次（项/s） | 候选 8 次（项/s） | 中位变化 |
| --- | --- | --- | ---: |
| `readdir` | 337084 / 280462 / 302735 / 307703 / 334813 / 342931 / 344645 / 311427 | 344071 / 339069 / 335495 / 331544 / 342354 / 344143 / 337556 / 324654 | **+4.70%** |
| `readdir-stat` | 288980 / 230530 / 281547 / 250813 / 290866 / 300003 / 301878 / 281600 | 304228 / 308150 / 306991 / 301410 / 294405 / 309680 / 308130 / 287955 | **+7.12%** |

所有遍历均返回完整且唯一的条目，错误为 0；bridge 单元、普通 FUSE 测试和独立 vendored `go-fuse/fs` 测试通过。此次优化只减少重复登记的锁、map 和 parent-link 工作，未启用长 TTL、目录缓存或弱一致性。它改善了重复遍历的 daemon 回调成本，但首遍仍需完整登记；同机 XFS 资格数据约为 `readdir 4,774,397`、`readdir-stat 681,588` 项/s，距离 XFS 仍有明显差距，整体目标没有完成。
