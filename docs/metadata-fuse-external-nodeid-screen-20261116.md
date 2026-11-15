# FUSE `ExternalNodeID` 筛选（2026-11-16）

CompactFS 的 inode 分配器从 2 开始单调递增，删除后不复用 inode，因此本轮检查 go-fuse `fs.Options.ExternalNodeID`：让 FUSE NodeID 直接使用稳定 inode，理论上可省去每个新 child 的内部 NodeID 分配。候选仍保留 identity table、父子 dentry 校验、lookup 引用和 FORGET 处理，没有绕过生命周期管理。

## 真实回归

报告为 [`/data1/cpfs-externalid-ab-20261116/report.json`](/data1/cpfs-externalid-ab-20261116/report.json)，宽集查询报告为 [`/data1/cpfs-externalid-lookup-ab-20261116.json`](/data1/cpfs-externalid-lookup-ab-20261116.json)。base 使用当前主线，candidate 只设置 `ExternalNodeID=true`；两侧独立 `/data1` raw/local 卷，100,000 个空文件、单目录、`--kernel-metadata-cache=false`，每次重新挂载，6 轮交错，所有操作和错误计数通过。

| 工作负载 | base 中位项/s | candidate 中位项/s | 变化 | candidate 胜出 |
| --- | ---: | ---: | ---: | ---: |
| `readdir` | 499,938 | 499,892 | -0.01% | 3/6 |
| `readdir-stat` | 408,377 | 406,493 | -0.46% | 2/6 |
| `stat`, P1 | 120,976 | 119,737 | -1.02% | 3/6 |
| `stat`, P16 | 1,555,208 | 1,540,897 | -0.92% | 4/6 |
| `lookup`, P1 | 202,132 | 204,973 | +1.41% | 4/6 |
| `lookup`, P16 | 1,554,524 | 1,529,332 | -1.62% | 3/6 |

候选没有稳定收益，已撤回。NodeID 分配不是当前 FUSE/VFS 和调度热点，主线继续使用 go-fuse 的内部 NodeID 分配；本轮没有改变协议身份、inode 生命周期或一致性边界。
