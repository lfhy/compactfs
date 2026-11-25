# Data Client 单入口 GET 直通优化

`fs/cluster/data.Client.Get` 在节点只有一个已批准 endpoint 时不再创建候选 channel、worker goroutine、`WaitGroup` 和取消 fan-out。它直接调用现有 `open`，随后仍执行完整的响应头身份校验、精确长度读取、XXH3 校验、响应关闭和并发 slot 释放。两个 endpoint 的竞速、败方取消以及首个响应损坏后的顺序重试保持原路径。

这一步没有改变 PUT、对象持久化、receipt、RF3 选择或错误确认边界；它只减少单入口读取的控制面分配。`open`、`readVerified` 和 context 取消仍是同一实现，因此截断、摘要错误、HTTP 错误和取消继续返回失败。

在当前源码、`CGO_ENABLED=0 GOWORK=off`、本地 `httptest` + `backend.Local`、32 KiB 重复 payload、单 endpoint、同一 `BenchmarkClientLocalHTTPGet` 参数下，三轮基准为：

| 版本 | wall | 分配 | 说明 |
| --- | ---: | ---: | --- |
| `684decc` 前 | 449.4–450.6 µs/op | 742–745 KiB/op，214–216 alloc/op | 候选 channel + worker 路径 |
| 当前实现 | 440.2–445.3 µs/op | 742–745 KiB/op，206–207 alloc/op | 单入口直通 |

这是本地 HTTP microbenchmark 的约 1–2% 变化和 8–10 次分配减少，不是正式吞吐资格，也不能外推跨物理机网络。受影响包普通测试与 race 测试均通过；完整仓库门禁仍按根指南执行。
