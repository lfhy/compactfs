# READDIRPLUS 已有 child 选择路径验证（2026-11-15）

本步优化 READDIRPLUS 的 child 登记选择。目录属性页已经给出当前 dentry 的
inode/type；`Node.newChildState` 现在同时返回该父目录下是否已经存在相同 stable
child。已有 child 使用 bridge 的 existing-dentry 路径，只增加一次 kernel lookup
引用；只有新建且权威 `Nlink==1` 的普通文件才使用 known-unique 首登记路径。
identity、父子链、NodeID 和 FORGET 仍由 go-fuse bridge 管理，属性回复仍来自当前
目录页。identity 被替换、硬链接、目录、特殊文件和非 compactfs bridge 不走这个
选择路径。

## 真实回归

测试在 `/data1` 同一 XFS 文件系统上进行。每个 FUSE case 都是 fresh 挂载和独立
100,000 空文件目录，raw、4 MiB、local worker、bbolt、metadata backup 关闭，先
seed 后 `compactfs sync`，计时后再次 sync；没有全局 drop caches，所有 case 的
错误为 0，sync 后 queue/raw pending 和 queue errors 均为 0。重复窗口把同一目录
完整遍历 20 次，每次重新打开目录。基线是当前主线二进制
`f12493662e52392ce0f091f41c9b4186f8764fc80d93867c681caf7d5386858d`，候选是加入本步
改动的二进制 `532bd7e78018d195cfa0d21724ff2cf254dafe92f928a35d18e488ee2bcd5a37`。

两组交错实验共 7 个 base/candidate 配对；汇总使用每个配对的候选相对基线变化
中位数：

| 工作负载 | 配对数 | 基线中位（项/s） | 候选中位（项/s） | 配对变化中位 |
| --- | ---: | ---: | ---: | ---: |
| `readdir`, 单遍 | 7 | 338,243 | 376,451 | **+7.14%** |
| `readdir`, 20 遍 | 7 | 404,990 | 458,854 | **+10.85%** |
| `readdir-stat`, 单遍 | 7 | 242,443 | 289,114 | **+16.38%** |
| `readdir-stat`, 20 遍 | 7 | 277,063 | 288,923 | **+4.28%** |

单遍 `readdir` 有两次候选回退到约 −9%，但其余窗口为正；`readdir-stat` 单遍
7/7 为正，重复遍历 6/7 为正。原始记录保留在
`/data1/cpfs-existing-fastpath-ab-20261115/report.json` 和
`/data1/cpfs-existing-fastpath-interleaved-r8-20261115/report.json`。

## 正确性边界

新增 focused 回归执行两次同父目录 READDIRPLUS，确认同一条目返回相同 NodeID，
然后一次性归还两次 lookup 引用；所有 child 都被 FORGET 回收。`export/fuse` 普通
测试和 race、vendored `go-fuse/fs` focused 测试通过。该改动没有增加用户态长驻目录
快照、TTL 或异步一致性边界；它只避免已链接 child 的重复 identity/parent-link
发布。XFS 仍明显更快，整体性能目标尚未完成。
