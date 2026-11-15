# FUSE identity entry 指针缓存验证（2026-11-16）

## 目的

READDIRPLUS 的已有 child 路径已经完成父子 dentry 和 stable identity 校验，随后仍会在 identity table 的 `nodes[nodeID]` map 中做一次哈希查找。本步在 `Inode` 上缓存当前 kernel reference 对应的 `nodeEntry`，`RegisterLookupExisting` 和 `RegisterLookupExistingByName` 仍持 identity mutex，并复核 `entry.inode == child`；`forget` 在 inode 锁内清除指针后才移除表项。lookup 计数、NodeID、替换竞态、FORGET 和回退到完整登记的行为不变。

## 真实回归

在 `/data1` 使用 100,000 个空文件、fresh 独立卷、raw/4 MiB/local worker、bbolt、metadata backup 关闭的条件，基线和候选交错完成六轮 `readdir` 与 `readdir-stat`，每项 100,000 个目录项。每个样本均执行同步和队列/raw pending 检查，错误为零；原始结果为 [`/data1/cpfs-entryptr-ab-r6b-20261116/report.json`](/data1/cpfs-entryptr-ab-r6b-20261116/report.json)。

| 工作负载 | 基线中位（项/s） | 候选中位（项/s） | 配对变化 | 胜出轮数 |
| --- | ---: | ---: | ---: | ---: |
| `readdir` | 573,070.0 | 594,872.2 | **+4.48%** | 5/6 |
| `readdir-stat` | 351,268.9 | 360,421.9 | **+2.55%** | 6/6 |

配对变化按每轮候选/基线计算后取中位；报告中的原始逐轮值保留，避免把同机短窗口的绝对中位数与配对中位数混为一谈。`readdir` 六轮变化为 `+9.08%、+4.77%、+4.18%、+8.63%、+1.37%、−2.19%`；`readdir-stat` 六轮变化为 `+8.91%、+2.62%、+2.49%、+5.44%、+2.05%、+2.48%`。

候选二进制 SHA-256 为 `d4deb500614cc09f6d163279fe01fb2c9aa0afd552741e6cd64d4b06d329fb6e`，基线二进制 SHA-256 为 `ce49cb210cf42b49c8df2ac437d67ffa01cd8ba877f8b8322b9dc4e18a840282`。候选的 go-fuse focused 普通和 race 测试均通过，另有 compactfs `export/fuse`、`fs/core`、`fs/meta` 测试通过。

这项只减少已确认 child 的 identity-table 哈希查找，仍保留每次 lookup 的引用加一和完整生命周期门禁。它改善了 READDIRPLUS 局部路径，但同机 XFS 的目录吞吐差距仍然存在，不能据此宣称整体达到 XFS。
