# 稳定 inode 直连 NodeID 筛选

## 目的

CPFS 的 inode 从 1（根）和 2 起单调分配，当前卷不会重用仍存活的 inode。候选是在 `fusefs.Options` 开启 `ExternalNodeID`，让 go-fuse 使用 `StableAttr.Ino` 作为协议 NodeID，省去每个新节点分配一个独立的递增 NodeID。该候选不改变元数据、引用计数、FORGET 或目录缓存语义。

## 语义边界

临时版本在 [mount.go](/root/compactfs/export/fuse/mount.go) 的 `ExternalNodeID: true` 上验证，之后已恢复主线。普通 FUSE 单测、真实内核目录遍历、硬链接、打开后 unlink、目录替换、rename/dots 回归和 race 均通过。CPFS 的单调 allocator 满足 go-fuse 对当前存活 inode 唯一性的要求；本轮没有改变稳定编号或生命周期策略。

## 真实挂载对照

两组都使用同一工作树、同一机器、三种 metadata engine（bbolt、Pebble、native）、100000 个顺序文件、六轮目录遍历和相同的 default PLUS/显式 AUTO 参数。计时包含创建、挂载、遍历和卸载，作为筛选依据只比较同一模式的整体时间。

| 模式 | 基线 | ExternalNodeID | 观察 |
| --- | ---: | ---: | --- |
| 100k default PLUS | 7.26s | 7.17s | 单轮约 1.2%，不足以排除噪声 |
| 100k explicit AUTO | 2.77s | 2.75s | 单轮约 0.7% |
| 10k default PLUS（三轮） | 0.64/0.64/0.64s | 0.62/0.64/0.62s | 交错波动 |
| 10k explicit AUTO（三轮） | 0.27/0.27/0.28s | 0.27/0.27/0.27s | 无稳定变化 |

两组的 READDIRPLUS、LOOKUP、GETATTR 和 xattr 计数一致。宽集冷随机 stat 的独立 profile 仍显示约 46% 在 FUSE syscall、24% 在 `RawConn.Control`，go-fuse lookup 链约 25%，而 core Lookup 约 9%；因此这个候选不触及主瓶颈。

## 当前严格复测与决定

为排除旧版“整体挂载时间”指标掩盖单项波动，又对当前主线做了同盘、独立卷、fresh 挂载、base/candidate 交错的 6 对 100,000 项 default PLUS 测量。基线二进制为 `badf4e7c172588134796cd06341de3c7d9fb7537b7e3ce397916e5f761445`，候选为 `7809c0f760a688820bd85006beb1c253d159e80f77a168c6d7bb1514c4c0b884`；原始报告保存在 `/data1/cpfs-externalid-ab-r6-20261115/report.json`。

| 操作 | 基线中位 | ExternalNodeID 中位 | 配对胜场 | 中位变化 |
| --- | ---: | ---: | ---: | ---: |
| `readdir` | 277,420/s | 278,293/s | 2/6 | **+0.32%** |
| `readdir-stat` | 210,297/s | 210,575/s | 4/6 | **+0.13%** |

所有样本完整返回 100,000 项，`errors=0`，每轮约 4,169 次 READDIRPLUS，队列/raw pending 均清零。另一个独立 4 对复测的中位变化为 `readdir +1.09%`、`readdir-stat +0.86%`，结论一致：自动 NodeID 分配锁不是可见的端到端瓶颈。候选未采用，也没有保留运行时选项；当前依赖仍保持 v2.12.1。以后若 go-fuse 批量协议改动使 NodeID 分配成为可见热点，再用同一回归筛选。

证据摘要见 [metadata-nodeid-external-validation-20261115.json](metadata-nodeid-external-validation-20261115.json)。
