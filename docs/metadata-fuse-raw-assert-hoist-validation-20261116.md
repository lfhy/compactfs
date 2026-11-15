# FUSE raw bridge 类型断言提升验证（2026-11-16）

## 目的

READDIRPLUS 的每个非 `.`/`..` 项在 `rawFileSystem.readDirectory` 内重复执行四次 raw bridge 接口类型断言。候选在进入目录项循环前解析 `lookupRegistrar`、`existingLookupByNameRegistrar`、`existingLookupRegistrar` 和 `uniqueLookupRegistrar`，之后直接调用已解析接口；协议格式、父/子身份验证、lookup 引用、属性租约及完整 Lookup 回退保持不变。

## 真实回归

同一 `/data1`、100,000 个空文件、fresh 独立卷、raw/4 MiB/local worker/bbolt、metadata backup 关闭，基线与候选交错执行两组六轮 `readdir` 与 `readdir-stat`。所有样本均完整返回，错误、队列和 raw pending 为零。原始报告为 [`/data1/cpfs-hoist-assert-ab-r6-20261116/report.json`](/data1/cpfs-hoist-assert-ab-r6-20261116/report.json) 和独立复测 [`/data1/cpfs-hoist-ab-r6b-20261116/report.json`](/data1/cpfs-hoist-ab-r6b-20261116/report.json)。

| 工作负载 | 配对变化（六轮） | 中位 | 胜出轮数 |
| --- | --- | ---: | ---: |
| `readdir` | `−15.96%、+22.26%、+7.85%、+5.08%、+4.93%、+11.36%` | **+6.46%** | 5/6 |
| `readdir-stat` | `+12.97%、−3.00%、−3.48%、+16.17%、+3.17%、+5.87%` | **+4.52%** | 4/6 |

`readdir-stat` 经候选分支，四轮胜出、中位 +4.52%；`readdir` 的普通目录路径也在同一 `readDirectory` 循环之外发生方向一致的分散变化，说明该批主机噪声较大，不能把 6.46% 当固定协议收益。前三轮初筛报告为 [`/data1/cpfs-hoist-assert-ab-r3-20261116/report.json`](/data1/cpfs-hoist-assert-ab-r3-20261116/report.json)，`readdir-stat` 中位 +1.60%（2/3）。

第二组六轮的配对变化为：`readdir` `+8.00%、+2.93%、+4.95%、+2.95%、+5.00%、+4.02%`，中位 **+4.48%（6/6 胜）**；`readdir-stat` `+5.74%、+7.89%、+2.23%、+2.44%、+5.83%、+2.74%`，中位 **+4.24%（6/6 胜）**。两组六轮都保持零错误；第一组的回退样本保留为主机短窗噪声边界，第二组复测确认候选方向稳定，达到本地采用门槛。

第一组候选 SHA-256 为 `8cf7df07d1fc4c85bb5e3ab94024e1cf26a9c147f50810680690742a32841360`，第二组候选 SHA-256 为 `2fe3cdd40995fd9939fc59c5cbfdde6cacd50049cbf905ede83210278cbeec66`，基线为 `ce49cb210cf42b49c8df2ac437d67ffa01cd8ba877f8b8322b9dc4e18a840282`。`export/fuse`、`fs/core`、`fs/meta` 普通及 race 测试通过。

该候选避免的是固定、可复现的接口反射，不缓存属性、不跳过登记，也不改身份表语义。它改善了 READDIRPLUS 请求内的 CPU 路径，但结果仍不足以代表整体 XFS 达标。
