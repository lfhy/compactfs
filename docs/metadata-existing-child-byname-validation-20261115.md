# READDIRPLUS 已有 child 按名称登记

本步把 raw READDIRPLUS 的“已有 child”路径合并为一次 bridge API：bridge 先按父 inode 和名称采样，随后按既有父子锁顺序重新确认 dentry、稳定 inode/type 和 identity，再增加 lookup 引用。缺失、替换、硬链接或 FORGET 竞态仍回到原来的 `newChildState`/完整登记路径；不会把 child 变成永久缓存，也没有改变 kernel lookup/FORGET 语义。

在同一 `/data1`、100,000 个空文件、raw+bbolt、local worker、metadata backup 关闭、每轮 fresh seed/remount 的严格 6 轮交错 A/B 中，所有 24 个样本都完整返回 100,000 项，错误、队列和 raw pending 均为零，READDIRPLUS 为 4,169–4,171 次。原始报告保留在 [`/data1/cpfs-byname-ab-r6-20261115/report.json`](/data1/cpfs-byname-ab-r6-20261115/report.json)：

| 操作 | 基线中位 | 候选中位 | 候选胜出 | 变化 |
| --- | ---: | ---: | ---: | ---: |
| `readdir` | 274,034.706/s | 274,921.143/s | 2/6 | +0.323% |
| `readdir-stat` | 202,652.729/s | 207,078.076/s | 4/6 | +2.184% |

普通、race 的 `export/fuse`、`fs/core`、`fs/meta` 与 vendored go-fuse 测试通过。该改动只取得小幅稳定方向收益；同机 XFS 仍约为 `readdir` 4.7M/s、`readdir-stat` 0.68M/s，不能据此宣称达到 XFS，也没有改变默认一致性或确认边界。
