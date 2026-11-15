# READDIRPLUS known-unique registration order筛选（2026-11-16）

本轮尝试在 regular `Nlink==1` 条目上先查看适配器的 child index，再直接选择 `RegisterLookupExisting` 或 `RegisterLookupKnownUnique`，从而跳过首次 READDIRPLUS 的 bridge 按名称探测。已有 child 仍由 bridge 在 parent/child 锁组内复核 dentry 和 identity；没有同时提供两个登记接口的 bridge 保留原路径。

候选通过 `export/fuse` 和 go-fuse `fs` 测试。真实 A/B 使用 `/data1` 同盘、100,000 个空文件、单目录、raw/local/bbolt、每格 fresh 挂载，基线为 `3fe88b8`，六轮原始结果在 [`/data1/cpfs-uniquefast-ab-r6-20261116/report.json`](/data1/cpfs-uniquefast-ab-r6-20261116/report.json)：

| 工作负载 | 配对变化（candidate 相对 base） | 中位 | 胜出轮数 |
| --- | --- | ---: | ---: |
| `readdir` | `+0.83%、−0.88%、+1.36%、−0.38%、−1.29%、+1.61%` | **+0.22%** | 3/6 |
| `readdir-stat` | `−2.33%、−10.07%、−1.22%、−1.13%、+2.51%、−10.61%` | **−1.78%** | 1/6 |

所有样本均完整返回，错误、queue pending、queue errors 和 raw pending 均为零。属性遍历明显回退，候选已撤回；当前保留 `RegisterLookupExistingByName` 的稳定 parent/child 校验路径。
