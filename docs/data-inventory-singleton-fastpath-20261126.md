# Data inventory 单条快路径（2026-11-26）

## 变更

`fs/cluster/data/inventory_batch.go` 的 `collect` 在取到第一条 catalog update 后先做一次
非阻塞队列检查：

- 队列里没有第二条：立即进入同一个同步 bbolt `Update`，不再等待 `batchWindow`。
- 已经至少有一条：保留原 1 ms 窗口，继续把并发 update 合并进同一事务。
- stop/cancel、错误传播和 `submit` 等待 `done` 的确认边界不变；receipt 仍在本次 catalog
  提交完成后才产生。

这是固定延迟消除，不是关闭 group commit，也不是把 catalog 提交改成异步确认。

## 验证

单元测试覆盖：

- `batchWindow = 5s` 的单条 update 必须及时提交并只产生一次 bbolt transaction；
- 预先排队的 16 条更新仍合并为一次事务；
- 单条提交后到达的 update 形成下一批。

`CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/data -run InventoryBatcher -count=1`
和 `CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/data -count=1` 通过。

同宿主 3 Meta + 3 RF3 Data、100 次 256 B 小写的同 harness 观测：

| 并发 | 前一版 | 单条快路径 | 变化 |
|---:|---:|---:|---:|
| 1 | 1.616 s，P50 15,428 µs | 1.616 s，P50 15,428 µs | 无可辨识变化 |
| 8 | 1.316 s，P50 88,125 µs | 1.365 s，P50 89,888 µs | 噪声内，不宣称收益 |

报告：`/srv/compactfs-xfs/disk4/cpfs-perf-20261126-inventory-fast.json`。
二进制 SHA-256：`f2b9688ce2574899b63900832a28993a00cd1c966671b3970f4a75dc4c60bda1`。
该测试只证明固定等待被消除；端到端主要成本仍是每个逻辑写串行的多次 Authority/Raft
持久提交，不能把本结果当成吞吐资格。

