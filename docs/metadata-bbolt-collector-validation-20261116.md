# bbolt collector 存储复用筛选（2026-11-16）

**候选拒绝，未进入主线。** 本轮只筛选 bbolt writer 的事务收集开销，不改变
`UpdateAsync` 准入、RAM 发布、批次边界、`Barrier`/`Sync` 或确认语义。

候选把 `updateLoop` 每批临时增长的 `[]*boltUpdate` 改为 goroutine 私有的
`[256]*boltUpdate`，批次结束清空引用；只有异步首请求才创建合并窗口 timer，
同步首请求继续立即排空已有队列。候选没有修改 bbolt value 编码、bucket、spill、
allocator 或事务提交顺序。聚焦 `fs/meta` 测试通过，真实 FUSE 结果仍未达到采用门槛。

## 微基准

同一 Xeon Gold 6336Y、Go 1.26、`CGO_ENABLED=0 GOWORK=off`，
`BenchmarkBoltUpdateAsync`，`-benchmem -benchtime=1000x -count=5`：

| 指标中位 | base | candidate | 变化 |
| --- | ---: | ---: | ---: |
| ns/op | 2030 | 2038 | +0.4% |
| B/op | 612 | 594 | −2.9% |
| allocs/op | 12 | 11 | −8.3% |

收集器的分配确实减少，但单次 bbolt 提交未变快，不能把 B/op 下降外推为 FUSE
吞吐收益。

## fresh FUSE 对照

原始报告：`/data1/cpfs-bbolt-next-collector-ab-r3-20261116/report.json`。
同一 `/data1`、每 case 新 metadata/backend/cache、每格 20,000 次操作、三轮，
create/unlink/rename 各测 P1/P16；操作计时后执行 `compactfs sync`，所有样本
错误和队列/raw 清理检查通过。helper SHA-256 为
`5487812003f669b7c0ab8b17cd76b9d1f290bfd07d4f0dace34ce8d6a978d798`。

| workload | base ops/s | candidate ops/s | candidate-base |
| --- | ---: | ---: | ---: |
| create P1 | 18,155.2 | 17,974.3 | −0.996% |
| create P16 | 22,764.1 | 22,738.0 | −0.115% |
| unlink P1 | 33,941.1 | 34,125.0 | +0.542% |
| unlink P16 | 33,822.1 | 33,873.7 | +0.153% |
| rename P1 | 15,788.0 | 15,977.8 | +1.202% |
| rename P16 | 21,388.5 | 21,288.5 | −0.468% |

方向在 workload 和轮次间混合：create P1/P16 与 rename P16 回退，只有 unlink
及 rename P1 的小幅变化；没有稳定的端到端收益，故不提交运行时代码。bbolt
事务/page spill 与 FUSE bridge 请求成本仍需单独的协议或持久化布局方向，不能
靠 collector slice 复用宣称达到 XFS。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/meta -run 'Test(Bolt|Namespace|Create|Topology|Reader|Change)' -count=1`；
`CGO_ENABLED=0 GOWORK=off go test ./fs/meta -count=1`。
