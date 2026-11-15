# 批量 inode 锁组反向解锁筛选（2026-11-16）

本轮检查 `RegisterLookupExistingBatch` 的锁组成本。候选先对父节点和已有 child 组成的指针组排序一次，按升序加锁，完成 identity table 登记后按降序解锁，从而避免通用 `lockNodes`/`unlockNodes` 对同一小组再次排序。重复指针仍只加锁和解锁一次，父子锁顺序、identity 校验、lookup 引用、NodeID 和 FORGET 语义均未改变。

profile 依据 [`/data1/cpfs-profile-batch-latest-20261116.pprof`](/data1/cpfs-profile-batch-latest-20261116.pprof)：`ReadDirPlus` 累计约 37%，FUSE request read 的 syscall 约 12.9%，reply writev 约 8.0%，Go 调度 `stealWork` 约 26.4%，`RegisterLookupExistingBatch` 累计约 11.7%。这说明该候选只触及 FUSE 用户态批量登记的一部分，不会改变内核和协议开销。

## 真实回归

报告保存在 [`/data1/cpfs-batch-unlock-ab-20261116/report.json`](/data1/cpfs-batch-unlock-ab-20261116/report.json)。base 和 candidate 各使用独立 `/data1` raw/local 卷，100,000 个空文件、单目录、`--kernel-metadata-cache=false`，每次重新挂载后运行 3 遍，6 轮交错，所有项目和错误计数通过。

| 工作负载 | base 中位项/s | candidate 中位项/s | 变化 | candidate 胜出 |
| --- | ---: | ---: | ---: | ---: |
| `readdir` | 503,889 | 501,579 | -0.46% | 2/6 |
| `readdir-stat` | 409,060 | 408,907 | -0.04% | 3/6 |

候选没有稳定收益，已撤回。当前 bridge 继续使用既有 `lockNodes`/`unlockNodes`；profile 显示的剩余差距仍主要在 FUSE syscall、回复传输和 runtime 调度边界。该筛选不改变一致性策略，也不能作为 XFS 达标证据。
