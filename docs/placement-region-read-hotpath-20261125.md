# Placement 区域优先读路径

`Store.preferRegion` 只在配置了本地 Region 时运行。记录已经过 RF3 校验，最多包含三个副本；实现现在先按当前 Registry 对每个副本计算 `Region + Healthy + NodeID + StorageIncarnation` 的布尔标记，再做稳定分区，把有效同区副本放在前面。原实现为每次调用创建 map、拼接复合字符串并调用稳定排序。

该路径只改变读取尝试顺序：持久 Record 不被写回，副本必须同时匹配 NodeID 和 storage incarnation，Healthy 检查、Data Client 的单/双 endpoint 行为、完整摘要校验和失败回退均不变。

在当前源码、纯 Go、三个副本和三个 Registry 成员的合成基准 `BenchmarkPreferRegionRF3` 中，三轮结果为：

| 版本 | wall | 分配 |
| --- | ---: | ---: |
| `2699b2c` 前 | 444.3–445.1 ns/op | 203 B/op，5 alloc/op |
| 当前实现 | 149.8–150.4 ns/op | 96 B/op，1 alloc/op |

这是本地区域排序 microbenchmark，不能外推 RF3 网络、Data 读取或跨物理机吞吐资格。placement 普通/race、全仓 test/vet/build 仍须按根指南执行。
