# FUSE reader 与 LOOKUP 缓存候选筛选

本轮针对最新 pprof 中的 FUSE reader 调度和随机属性查询做了两个隔离候选，均未进入主线。

将 Linux go-fuse reader 数量限制为 1，并保留请求处理与数据路径的其余并发，在同一 `/data1`、100,000 个文件、raw+bbolt、local worker、metadata backup 关闭、fresh seed/remount 的严格 6 轮交错 A/B 中，所有样本完整且错误、队列、raw pending 均为零。原始数据在 [`/data1/cpfs-readers1-ab-r6-20261115/report.json`](/data1/cpfs-readers1-ab-r6-20261115/report.json)：

| 操作 | 基线中位 | 单 reader 中位 | 变化 |
| --- | ---: | ---: | ---: |
| `readdir` | 259,525.898/s | 264,315.241/s | +1.845% |
| `readdir-stat` | 200,747.763/s | 201,250.743/s | +0.251% |

reader=2 的 3 轮预筛选也只有 `readdir +0.34%`、`readdir-stat −1.12%`。收益不足以证明对数据读写和高并发请求没有回退，所以没有把 reader 数量硬编码进产品；go-fuse 仍保留运行时默认值。

另一个候选在 exclusive local metadata cache 下给 child adapter 增加 epoch 命中路径，试图绕过重复 LOOKUP 的 metadata 查询。真实随机 100k stat/lookup 的首轮结果反而约慢 2–4%，主要新增 reply-stamp/epoch 判断而未形成稳定命中；试验在完整回归前停止，未修改主线。

这轮结果说明调度空转和单次 LOOKUP 的 RAM 访问都不是跨越 FUSE/XFS 数量级差距的路径。当前差距仍主要受 Linux FUSE 的逐请求读写与 READDIRPLUS 4 KiB 请求粒度约束，不能通过弱化一致性或延长不受控缓存租约来掩盖。
