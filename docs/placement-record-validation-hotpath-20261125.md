# Placement Record 校验热路径

`fs/cluster/placement.Store.validateRecord` 只接受空副本或完整 RF3 副本集合。RF3 上限固定为三个副本，因此 NodeID 重复检查改为比较当前项之前的至多两个项，移除了每次校验创建 `map[string]bool` 的路径。空 NodeID、空 storage incarnation、重复 NodeID、descriptor、卷 ID 和 RF3 长度校验均保持不变。

在当前源码、纯 Go、合成合法 Record、`BenchmarkValidateRecordRF3` 三轮基准中：

| 版本 | wall | 分配 |
| --- | ---: | ---: |
| `b78b39a` 前 | 981.6–989.3 ns/op | 337 B/op，3 alloc/op |
| 当前实现 | 896.7–898.8 ns/op | 337 B/op，3 alloc/op |

这是校验函数的 microbenchmark，约 9% CPU 变化但没有减少总分配；它不等于 placement、RF3 网络或文件读吞吐资格。placement 普通测试通过后，提交前仍需执行受影响包 race、全仓 test/vet/build。
