# FUSE `PARALLEL_DIROPS` capability筛选（2026-11-16）

本轮检查 Linux FUSE 的 `CAP_PARALLEL_DIROPS`。候选只在已经具备单写者、长租约和目录页缓存契约的 `ExclusiveMetadataCache` 挂载上声明该 capability；普通共享挂载保持原协商结果。它允许内核并行发出目录 lookup/readdir，请求仍由 go-fuse 和 compactfs 的 inode/目录锁保护，不改变 lookup 引用、FORGET、目录失效或持久化边界。

候选通过 `export/fuse` focused 与 race 测试，并在 Linux 6.12、同一 `/data1` 100,000 项 raw/local 卷上完成真实挂载 A/B。四轮短窗报告为 [`/data1/cpfs-paralleldir-samecore-ab-20261116/report.json`](/data1/cpfs-paralleldir-samecore-ab-20261116/report.json)；为排除短窗噪声，八轮长窗报告为 [`/data1/cpfs-paralleldir-samecore-long-ab-20261116/report.json`](/data1/cpfs-paralleldir-samecore-long-ab-20261116/report.json)。每项均完整返回、错误为零，生产 `/cpfs` 未参与。

| 工作负载 | 八轮候选中位数 | 胜出轮数 |
| --- | ---: | ---: |
| 独占热 `readdir-stat` | **+4.49%** | 5/8 |
| 独占热随机 `stat`，并发 16 | **−3.78%** | 3/8 |

`readdir-stat` 的收益不能覆盖宽集并发 `stat`，且长窗中出现明显负向轮次；普通共享挂载的早期对照也未形成稳定收益。候选已撤回，主线不主动声明 `CAP_PARALLEL_DIROPS`。该 capability 仍可作为未来专门并发调度实验的独立选项，不能把短窗正值写成整体 XFS 达标。
