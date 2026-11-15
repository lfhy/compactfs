# READDIRPLUS 已有 child 的 bridge 直接登记验证（2026-11-15）

本步为 compactfs 的 vendored go-fuse bridge 增加
`RegisterLookupExisting`。`rawFileSystem` 已从当前目录属性页确认同名 child 的
stable inode/type；bridge 随后在一次 `lockNodes(parent, child)` 中重新确认该
dentry 仍指向同一个 child，并调用 identity table 的 `registerExisting`。确认失败
返回 `EAGAIN`，raw 层沿现有普通 `Lookup` 路径重做权威查找和登记。这样并发
unlink、rename、identity FORGET 或替换不会给旧 child 增加 lookup 引用；NodeID、
属性来源、lookup/FORGET 计数和普通登记回退保持不变。

## 验证

候选与基线均从 966740d 构建，raw、local worker、bbolt、metadata backup 关闭，
每轮 fresh 挂载并重新 seed 100,000 个文件；没有 drop caches。两组各 6 轮，
base/candidate/XFS 的执行顺序交错，并另跑一次反向顺序。报告保留在：

- `/data1/cpfs-existing-register-ab-r6-20261115/report.json`
- `/data1/cpfs-existing-register-ab-r6b-20261115/report.json`

基线二进制 SHA-256 为 `e6f5cfc1c9120c1687b7c6c5f2f5c353b7ae68b2a841961c365593db46d7db72`，
候选为 `3f7470a8dde6738cc90a84939bf0b5b7dbf689ddc1fc33d5dca7557b1723e152`。

| 操作 | 基线 12 次中位 | 候选 12 次中位 | 成对中位变化 | 候选胜出 |
| --- | ---: | ---: | ---: | ---: |
| `readdir` | 445181 | 452233 | **+2.49%** | 8/12 |
| `readdir-stat` | 287470 | 297328 | **+2.35%** | 9/12 |

合并样本的平均变化分别为 +1.10% 和 +3.65%。所有 72 个端点均返回完整且唯一
的项目，错误为 0；每轮前后 `queue_pending_jobs`、`raw_pending_jobs` 和
`queue_errors` 都为 0。XFS 同机约为 `readdir 4.8M`、`readdir-stat 0.68M`
项/s，FUSE 仍有明显结构性差距，本步只是重复 READDIRPLUS 登记的小幅优化。

## 语义回归

vendored `go-fuse/fs` 测试新增同名 child 的引用计数和被替换 child 返回 `EAGAIN`
检查；`export/fuse` 普通测试与 race 测试均通过。普通 `RegisterLookup` 仍保留，
非 compactfs raw bridge 或任何安全校验失败都回退原路径。
